"""Phase 2 端到端单元测试：
1. 4 大业务剧本（A/B、突变+子群、非零/SPF 占比、指标联动）全链路执行与 Jinja2 报告生成；
2. Mock 早停被确定性 Closure Gate 拦截驳回并自动补齐缺失子群扫描；
3. Mock 综述数字/覆盖率幻觉被 Verifier 拦截并在重试失败后安全降级 FACT_ONLY_NEED_EXPERT；
4. SqliteSaver + LangGraph interrupt() 挂起与断点恢复；
5. OpenAICompatibleClient 原生 tool_calls 与 JSON-mode 自动双路径回退模拟测试。
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx

from srs_agent.agent.graph import DiagnosticEngine
from srs_agent.config import Settings
from srs_agent.data.etl_srs import ingest_srs_csv
from srs_agent.data.workspace import Workspace, make_run_mount
from srs_agent.llm.client import ModelAction, OpenAICompatibleClient
from tests.conftest import write_synthetic_4186_csv


def _seed_comprehensive_runs(tmp_path: Path, ws: Workspace, headers: list[str]) -> None:
    # Run A & Run B (用于 A/B 对比)
    rows_a = [
        {
            "uwTtiCnt1": i + 1,
            "frmNum": i,
            "crnti": 4001 + (i % 2),
            "ueLayerNum": 2 if i % 2 == 0 else 4,
            "usrRsrp": -92.0,
            "preSinr": 11.0,
        }
        for i in range(24)
    ]
    rows_b = [
        {
            "uwTtiCnt1": i + 1,
            "frmNum": i,
            "crnti": 4001 + (i % 2),
            "ueLayerNum": 2 if i % 2 == 0 else 4,
            "usrRsrp": -92.0,
            "preSinr": 11.2 if i % 2 == 0 else 6.5,  # 4流局部劣化
        }
        for i in range(24)
    ]
    ingest_srs_csv(
        write_synthetic_4186_csv(tmp_path / "p2_a.csv", headers, rows_a),
        make_run_mount("p2_run_a", "exp_p2", arm="A"),
        ws,
    )
    ingest_srs_csv(
        write_synthetic_4186_csv(tmp_path / "p2_b.csv", headers, rows_b),
        make_run_mount("p2_run_b", "exp_p2", arm="B"),
        ws,
    )

    # 单轮综合数据（含 srsSpfSwitch 切换、4流底噪突增、SPF 未生效样本及 TA+DS 同步阶跃）
    rows_single: list[dict[int | str, Any]] = []
    for k in range(32):
        after = k >= 16
        rows_single.append(
            {
                "uwTtiCnt1": 200 + k,
                "frmNum": k * 2,
                "crnti": 5100 + (k % 2),
                "ueLayerNum": 4 if (k % 2 == 1) else 2,
                "resourceId": 0,
                "srsPeriod": 40,
                "srsSpfSwitch": 1 if after else 0,
                "codeUsrSpfSw": 1,
                "spfFreqEnFlag": 1,
                "spfPreSinrThd": 10.0,
                "codeUsrSpfFlag": 1 if (after and k % 2 == 0) else 0,
                "usrRsrp": -88.0,
                "srsUeNiDb": (-101.0 if (after and k % 2 == 1) else -112.0),
                "preSinr": (7.0 if (after and k % 2 == 1) else 14.0),
                "taValue": 120.0 + (40.0 if after else 0.0),
                "srsMaxTmDelay": 25.0 + (12.0 if after else 0.0),
            }
        )
    ingest_srs_csv(
        write_synthetic_4186_csv(tmp_path / "p2_single.csv", headers, rows_single),
        make_run_mount("p2_single", "exp_single", arm="SINGLE"),
        ws,
    )


def test_four_playbooks_end_to_end(
    tmp_path: Path,
    temp_workspace: Workspace,
    real_4186_headers: list[str],
) -> None:
    _seed_comprehensive_runs(tmp_path, temp_workspace, real_4186_headers)
    engine = DiagnosticEngine(temp_workspace, offline_mode=True)

    runs_ab = temp_workspace.list_runs(["p2_run_a", "p2_run_b"])
    res_ab = engine.run_diagnosis("对 preSinr 进行 A/B 两组对比分析", runs=runs_ab)
    assert res_ab["status"] == "COMPLETED"
    assert res_ab["final_report"]["output_mode"] == "CONCLUSIVE"
    assert "a2 vs b2" in res_ab["final_report"]["rendered_markdown"]

    runs_s = temp_workspace.list_runs(["p2_single"])
    res_cp = engine.run_diagnosis("分析 srsSpfSwitch 切换前后的突变与局部异常", runs=runs_s)
    assert res_cp["status"] == "COMPLETED"
    assert res_cp["final_report"]["output_mode"] == "CONCLUSIVE"

    res_act = engine.run_diagnosis("统计 SPF 生效比例并拆解未生效原因", runs=runs_s)
    assert res_act["status"] == "COMPLETED"

    res_cpl = engine.run_diagnosis("分析 TA 与 DS 的联动相关性是否符合预期", runs=runs_s)
    assert res_cpl["status"] == "COMPLETED"
    assert res_cpl["final_report"]["output_mode"] == "CONCLUSIVE"


class _PrematureStopThenComplyMockModel:
    """模拟早停的 LLM：做完主突变扫描立刻试图交账，被 Closure Gate 驳回后才补齐 scan_subgroup_divergence。"""

    def __init__(self) -> None:
        self.calls = 0
        self.saw_gate_rejection = False

    @property
    def calls_used(self) -> int:
        return self.calls

    def decide_next_action(
        self,
        system_prompt: str,
        conversation_summary: str,
        tool_schemas: list[dict[str, Any]],
    ) -> ModelAction:
        self.calls += 1
        snap = json.loads(conversation_summary)
        tags = set(snap["present_evidence_tags"])
        feedback = snap.get("recent_feedback", [])
        if any(m.get("role") == "closure_gate" for m in feedback):
            self.saw_gate_rejection = True

        if "schema_overview" not in tags:
            return ModelAction("call_tool", "inspect_datasets_and_schema", {"run_ids": ["p2_single"]})
        if "changepoint_scan" not in tags:
            return ModelAction(
                "call_tool",
                "detect_change_points",
                {"run_id": "p2_single", "metric": "srsSpfSwitch"},
            )
        # 故意在没有做 subgroup_divergence_scan 时提前调用 finish_analysis！
        if not self.saw_gate_rejection:
            aids = [a["artifact_id"] for a in snap["artifacts"]]
            return ModelAction(
                "finish_analysis",
                "finish_analysis",
                {
                    "goal_updates": [
                        {"goal_id": g["goal_id"], "status": "VERIFIED", "supporting_artifact_ids": aids}
                        for g in snap["goals"]
                    ]
                },
            )
        # 收到 Gate 驳回反馈后补做子群扫描
        if "subgroup_divergence_scan" not in tags:
            return ModelAction(
                "call_tool",
                "scan_subgroup_divergence",
                {"run_id": "p2_single", "metric": "srsUeNiDb", "split_slot": 640, "min_samples": 4},
            )
        aids = [a["artifact_id"] for a in snap["artifacts"]]
        return ModelAction(
            "finish_analysis",
            "finish_analysis",
            {
                "goal_updates": [
                    {"goal_id": g["goal_id"], "status": "VERIFIED", "supporting_artifact_ids": aids}
                    for g in snap["goals"]
                ]
            },
        )

    def draft_synthesis(self, system_prompt: str, evidence_bundle_json: str) -> dict[str, Any]:
        self.calls += 1
        # 故意捏造一个在任何 Artifact 中都不存在的幻觉数字 99999.99，测试 Verifier 拦截与降级！
        bundle = json.loads(evidence_bundle_json)
        first_aid = bundle["artifacts"][0]["artifact_id"]
        return {
            "direct_answer": "编造结论",
            "verified_claims": [
                {
                    "claim_id": "bad_1",
                    "evidence_kind": "fact",
                    "artifact_ids": [first_aid],
                    "statement": "底噪抬升了 99999.99 dB",
                    "metrics": {"fake_delta": 99999.99},
                    "units": {"srsUeNiDb": "dBm"},
                }
            ],
        }


def test_closure_gate_rejects_early_stop_and_verifier_blocks_hallucination(
    tmp_path: Path,
    temp_workspace: Workspace,
    real_4186_headers: list[str],
) -> None:
    _seed_comprehensive_runs(tmp_path, temp_workspace, real_4186_headers)
    mock_model = _PrematureStopThenComplyMockModel()
    engine = DiagnosticEngine(temp_workspace, model_client=mock_model)

    runs_s = temp_workspace.list_runs(["p2_single"])
    res = engine.run_diagnosis("分析 srsSpfSwitch 切换前后的局部异常", runs=runs_s)

    # 1. Closure Gate 必须准确拦截过一次早停
    assert mock_model.saw_gate_rejection is True
    assert res["rejected_count"] == 1
    # 2. Verifier 必须拦截捏造数字 99999.99 并自动降级为 FACT_ONLY_NEED_EXPERT（direct_answer=None）
    report = res["final_report"]
    assert report["output_mode"] == "FACT_ONLY_NEED_EXPERT"
    assert report["stop_reason"] == "VERIFIER_DOWNGRADED"
    assert report["direct_answer"] is None
    assert "99999.99" not in report["rendered_markdown"]


class _InterruptOnceMockModel:
    """首次调用请求人工消歧中断，恢复后完成诊断。"""

    def __init__(self) -> None:
        self.calls = 0

    @property
    def calls_used(self) -> int:
        return self.calls

    def decide_next_action(
        self,
        system_prompt: str,
        conversation_summary: str,
        tool_schemas: list[dict[str, Any]],
    ) -> ModelAction:
        self.calls += 1
        snap = json.loads(conversation_summary)
        if not snap.get("human_clarification"):
            return ModelAction(
                action_type="ask_human",
                clarification_question="请确认要分析哪个指标？",
                clarification_options=["usrRsrp", "preSinr"],
            )
        tags = set(snap["present_evidence_tags"])
        if "schema_overview" not in tags:
            return ModelAction("call_tool", "inspect_datasets_and_schema", {"run_ids": ["p2_single"]})
        if "window_series" not in tags:
            return ModelAction(
                "call_tool",
                "query_windows",
                {"run_id": "p2_single", "metric": snap["human_clarification"]},
            )
        aids = [a["artifact_id"] for a in snap["artifacts"]]
        return ModelAction(
            "finish_analysis",
            "finish_analysis",
            {
                "goal_updates": [
                    {"goal_id": g["goal_id"], "status": "VERIFIED", "supporting_artifact_ids": aids}
                    for g in snap["goals"]
                ]
            },
        )

    def draft_synthesis(self, system_prompt: str, evidence_bundle_json: str) -> dict[str, Any]:
        return {}


def test_sqlite_saver_interrupt_and_resume(
    tmp_path: Path,
    temp_workspace: Workspace,
    real_4186_headers: list[str],
) -> None:
    _seed_comprehensive_runs(tmp_path, temp_workspace, real_4186_headers)
    mock_hitl = _InterruptOnceMockModel()
    engine = DiagnosticEngine(temp_workspace, model_client=mock_hitl)

    runs_s = temp_workspace.list_runs(["p2_single"])
    paused = engine.run_diagnosis("帮我看一下这个轮次的趋势", runs=runs_s, analysis_id="ana_hitl_01")
    assert paused["status"] == "INTERRUPTED"
    assert paused["interrupt"]["question"] == "请确认要分析哪个指标？"

    # 新建引擎实例，纯粹依赖 SqliteSaver 落盘检查点恢复执行！
    engine_resumed = DiagnosticEngine(temp_workspace, model_client=mock_hitl)
    done = engine_resumed.resume_diagnosis("ana_hitl_01", human_input="preSinr")
    assert done["status"] == "COMPLETED"
    assert done["final_report"]["analysis_id"] == "ana_hitl_01"


def test_openai_client_native_tools_fallback_to_json_mode() -> None:
    call_idx = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal call_idx
        call_idx += 1
        body = json.loads(request.content.decode("utf-8"))
        # 第一次带 tools 请求返回 400 模拟内网模型不支持原生 function calling
        if "tools" in body:
            return httpx.Response(400, json={"error": "tools parameter not supported"})
        # 自动降级为 JSON-mode 后正常返回 JSON 决策
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": '<think>先查 schema</think>\n```json\n{"action_type": "call_tool", "tool_name": "inspect_datasets_and_schema", "arguments": {"run_ids": ["r1"]}}\n```'
                        }
                    }
                ]
            },
        )

    settings = Settings(
        LLM_BASE_URL="http://internal-llm.local/v1",
        LLM_API_KEY="sk-secret-token-12345",
        LLM_MODEL="glm-internal",
        LLM_MAX_RETRIES=0,
    )
    client = OpenAICompatibleClient(settings=settings, transport=httpx.MockTransport(handler))
    act = client.decide_next_action(
        "sys",
        "{}",
        [{"name": "inspect_datasets_and_schema", "description": "d", "parameters": {}}],
    )
    assert call_idx == 2
    assert act.action_type == "call_tool"
    assert act.tool_name == "inspect_datasets_and_schema"
