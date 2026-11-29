"""Phase 4 自动化评测执行器（run_eval.py）：
加载 24 条黄金评测集 golden_dataset.jsonl，动态构建可复现场景工作区，执行三层评测断言并输出量化基线报告。
"""

from __future__ import annotations

import csv
import json
import shutil
import tempfile
import time
from pathlib import Path
from typing import Any

from evals.assertions import (
    evaluate_case_deterministic_assertions,
    evaluate_sql_readonly_guardrail,
)
from evals.judge import score_trajectory_and_judge
from srs_agent.agent.gate import evaluate_closure_gate
from srs_agent.agent.graph import DiagnosticEngine
from srs_agent.config import Settings, get_settings
from srs_agent.data.etl_srs import ingest_srs_csv
from srs_agent.data.workspace import Workspace, make_run_mount
from srs_agent.knowledge.playbook import load_all_playbooks
from srs_agent.schemas import AnalysisContext, GoalItem


def _load_real_headers(project_root: Path) -> list[str]:
    sample = project_root / "NR_SRS_05-26_17-22-05.csv"
    with sample.open("r", encoding="utf-8-sig", newline="") as fh:
        return next(csv.reader(fh))


def _write_csv(path: Path, headers: list[str], rows_spec: list[dict[int | str, Any]]) -> Path:
    first_idx: dict[str, int] = {}
    for i, h in enumerate(headers):
        if h not in first_idx:
            first_idx[h] = i
    n_cols = len(headers)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8-sig", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(headers)
        for sp in rows_spec:
            r = [""] * n_cols
            defaults = {
                0: 1000,
                1: "0xabab2112",
                2: 280,
                3: 1,
                4: "2026/10/11",
                5: "10:00:00",
                6: 1,
                7: 101,
                8: 0,
                9: 0,
                10: 0,
                11: 0,
                14: 5001,
                16: 1,
                23: 0,
                24: 12,
                27: 2,
                40: 2,
                41: 0,
            }
            for ci, val in defaults.items():
                r[ci] = "" if val is None else str(val)
            for k, val in sp.items():
                ci = k if isinstance(k, int) else first_idx[k]
                r[ci] = "" if val is None else str(val)
            w.writerow(r)
    return path


def _materialize_scenario_runs(
    scenario: str,
    ws: Workspace,
    csv_dir: Path,
    headers: list[str],
    project_root: Path,
) -> list[str]:
    """根据黄金算例 scenario 名称生成并挂载对应合成或实测数据轮次。"""
    exp = f"exp_{scenario}"

    if scenario == "real_sample_csv":
        ingest_srs_csv(project_root / "NR_SRS_05-26_17-22-05.csv", make_run_mount("r_real", exp), ws)
        return ["r_real"]

    if scenario.startswith("ab_"):
        ra_id, rb_id = f"{scenario}_a", f"{scenario}_b"
        rows_a: list[dict[int | str, Any]] = []
        rows_b: list[dict[int | str, Any]] = []
        for i in range(28):
            is_l4 = (i % 2 == 1)
            layer_a = 4 if is_l4 else 2
            layer_b = (4 if i < 24 else 2) if scenario == "ab_layer_confounded" else layer_a
            rsrp_a = -94.0
            rsrp_b = -84.0 if scenario == "ab_rsrp_confounded" else -94.0
            sinr_a = 12.0
            if scenario == "ab_clean_sinr_gain":
                sinr_b = 15.5
            elif scenario == "ab_sinr_regression":
                sinr_b = 8.5
            else:
                sinr_b = 15.0 if scenario == "ab_rsrp_confounded" else 12.2
            ni_a = -112.0
            ni_b = (-102.0 if is_l4 else -112.2) if scenario == "ab_a2_b2_layer4" else -112.0

            rows_a.append({"uwTtiCnt1": i + 1, "frmNum": i, "crnti": 4100 + (i % 2), "ueLayerNum": layer_a, "usrRsrp": rsrp_a, "preSinr": sinr_a, "srsUeNiDb": ni_a})
            rows_b.append({"uwTtiCnt1": i + 1, "frmNum": i, "crnti": 4200 + (i % 2), "ueLayerNum": layer_b, "usrRsrp": rsrp_b, "preSinr": sinr_b, "srsUeNiDb": ni_b})

        ingest_srs_csv(_write_csv(csv_dir / f"{ra_id}.csv", headers, rows_a), make_run_mount(ra_id, exp, arm="A", repetition=1), ws)
        ingest_srs_csv(_write_csv(csv_dir / f"{rb_id}.csv", headers, rows_b), make_run_mount(rb_id, exp, arm="B", repetition=1), ws)
        return [ra_id, rb_id]

    rid = f"run_{scenario}"
    rows: list[dict[int | str, Any]] = []

    if scenario == "switch_toggle_layer4_anomaly":
        for k in range(24):
            after = k >= 12
            rows.append({"uwTtiCnt1": k * 2 + 1, "frmNum": k * 2, "crnti": 5001, "ueLayerNum": 2, "srsSpfSwitch": 1 if after else 0, "srsUeNiDb": -113.0})
            rows.append({"uwTtiCnt1": k * 2 + 2, "frmNum": k * 2, "crnti": 5004, "ueLayerNum": 4, "srsSpfSwitch": 1 if after else 0, "srsUeNiDb": -101.0 if after else -112.5})
    elif scenario == "round_robin_two_resources":
        for k in range(30):
            res = k % 2
            rows.append({"uwTtiCnt1": k + 1, "frmNum": k, "crnti": 5010, "resourceId": res, "usrRsrp": -84.0 if res == 0 else -93.0})
    elif scenario == "rsrp_step_drop":
        for k in range(28):
            rows.append({"uwTtiCnt1": k + 1, "frmNum": k, "crnti": 5020, "usrRsrp": -99.0 if k >= 14 else -85.0})
    elif scenario == "ni_jitter_burst":
        for k in range(28):
            val = -112.0 if k < 14 else (-100.0 if k % 2 == 0 else -114.0)
            rows.append({"uwTtiCnt1": k + 1, "frmNum": k, "crnti": 5030, "srsUeNiDb": val})
    elif scenario == "sfn_wraparound_clean":
        for idx, frm in enumerate([1021, 1022, 1023, 0, 1, 2] * 3):
            rows.append({"uwTtiCnt1": idx + 1, "frmNum": frm, "subFrmNum": 9 if frm >= 1021 else 0, "slotId": 1 if frm == 1023 else 0, "crnti": 5040, "taValue": 32.0})
    elif scenario in ("spf_mixed_no_residual", "spf_hidden_residual"):
        for k in range(20):
            active = k < 10
            unexplained = (scenario == "spf_hidden_residual" and k >= 15)
            rows.append({
                "uwTtiCnt1": k + 1,
                "frmNum": k,
                "crnti": 6000 + (k % 4),
                "srsPeriod": 40,
                "srsSpfSwitch": 1,
                "codeUsrSpfSw": 1,
                "spfFreqEnFlag": 1,
                "spfPreSinrThd": 10.0,
                "preSinr": 15.0 if (active or unexplained) else 5.0,
                "codeUsrSpfFlag": 1 if active else 0,
            })
    elif scenario == "flow_ctrl_partial_activation":
        for k in range(12):
            rows.append({"uwTtiCnt1": 10, "frmNum": 1, "crnti": "" if k == 11 else (6100 + k), "codeUsrSpfSw": 1 if k % 2 == 0 else 0})
    elif scenario == "multires_1t4r_vs_2t4r":
        for r in range(4):
            rows.append({"uwTtiCnt1": 1, "frmNum": 1, "crnti": 6201, "resNum": 4, "resourceId": r, "srsPeriod": 40, "srsSpfSwitch": 1, "codeUsrSpfSw": 1, "spfFreqEnFlag": 1, "preSinr": 14.0, "spfPreSinrThd": 10.0, "codeUsrSpfFlag": 1})
        for r in range(2):
            rows.append({"uwTtiCnt1": 2, "frmNum": 1, "crnti": 6202, "resNum": 2, "resourceId": r, "srsPeriod": 40, "srsSpfSwitch": 0, "codeUsrSpfSw": 1, "spfFreqEnFlag": 1, "preSinr": 14.0, "spfPreSinrThd": 10.0, "codeUsrSpfFlag": 0})
    elif scenario == "complete_all_zero_flag":
        for k in range(16):
            rows.append({"uwTtiCnt1": k + 1, "frmNum": k, "crnti": 6300, "resourceDtxStatus": 0})
    elif scenario == "ta_ds_step_sync":
        for k in range(24):
            st = k >= 12
            rows.append({"uwTtiCnt1": k + 1, "frmNum": k, "crnti": 7001, "taValue": 100.0 + (45.0 if st else 0.0) + k * 0.2, "srsMaxTmDelay": 18.0 + (10.0 if st else 0.0) + k * 0.1, "usrRsrp": -88.0, "preSinr": 14.0})
    elif scenario == "ni_up_sinr_down_expected":
        for k in range(24):
            st = k >= 12
            rows.append({"uwTtiCnt1": k + 1, "frmNum": k, "crnti": 7002, "srsUeNiDb": -99.0 if st else -112.0, "preSinr": 6.0 if st else 15.0, "usrRsrp": -89.0})
    elif scenario == "rsrp_up_sinr_down_conflict":
        for k in range(24):
            st = k >= 12
            rows.append({"uwTtiCnt1": k + 1, "frmNum": k, "crnti": 7003, "usrRsrp": -82.0 if st else -92.0, "preSinr": 7.0 if st else 13.0, "srsUeNiDb": -110.0})
    elif scenario == "ni_leads_sinr_by_20_slots":
        for k in range(24):
            ni = -100.0 if k >= 10 else -112.0
            sinr = 6.5 if k >= 11 else 14.5  # 滞后 1 帧 = 20 slots
            rows.append({"uwTtiCnt1": k + 1, "frmNum": k, "crnti": 7004, "srsUeNiDb": ni, "preSinr": sinr, "usrRsrp": -90.0})
    elif scenario == "sinr_bfgain_coupled":
        for k in range(24):
            st = k >= 12
            rows.append({"uwTtiCnt1": k + 1, "frmNum": k, "crnti": 7005, "preSinr": 16.0 if st else 8.0, "instBfSinrGain[0]": 5.5 if st else 2.1, "usrRsrp": -88.0})
    else:
        for k in range(18):
            rows.append({"uwTtiCnt1": k + 1, "frmNum": k, "crnti": 8001, "usrRsrp": -91.0 - (k % 3), "preSinr": 11.0})

    ingest_srs_csv(_write_csv(csv_dir / f"{rid}.csv", headers, rows), make_run_mount(rid, exp), ws)
    return [rid]


def _evaluate_closure_gate_probes(knowledge_dir: Path) -> tuple[int, int]:
    """专项核验确定性 Closure Gate 对三类典型偷懒早停的拦截能力。"""
    pbs = load_all_playbooks(str(knowledge_dir))
    intercepted = 0
    total_probes = 3

    # Probe 1: A/B 缺少混杂体检与子群扫描即交账
    ctx_ab = AnalysisContext(
        analysis_id="p_ab",
        question="A/B 对比",
        runs=[make_run_mount("a", "e", "A"), make_run_mount("b", "e", "B")],
        matched_playbook_id="ab_comparison",
        execution_mode="PLAYBOOK",
    )
    dec1 = evaluate_closure_gate(ctx_ab, [GoalItem(goal_id="g1", description="d", status="VERIFIED", supporting_artifact_ids=["fake"])], [], pbs["ab_comparison"], step_count=1)
    if not dec1.approved:
        intercepted += 1

    # Probe 2: 开关切换前后缺少 subgroup_divergence_scan 即交账
    ctx_cp = AnalysisContext(
        analysis_id="p_cp",
        question="分析开关切换前后局部异常",
        runs=[make_run_mount("s", "e")],
        matched_playbook_id="change_point",
        execution_mode="PLAYBOOK",
    )
    dec2 = evaluate_closure_gate(ctx_cp, [], [], pbs["change_point"], step_count=1)
    if not dec2.approved and "subgroup_divergence_scan" in dec2.missing_evidence:
        intercepted += 1

    # Probe 3: VERIFIED Goal 未绑定真实 artifact_id
    ctx_mc = AnalysisContext(
        analysis_id="p_mc",
        question="联动",
        runs=[make_run_mount("s", "e")],
        matched_playbook_id="metric_coupling",
        execution_mode="PLAYBOOK",
    )
    dec3 = evaluate_closure_gate(ctx_mc, [GoalItem(goal_id="g1", description="d", status="VERIFIED", supporting_artifact_ids=[])], [], pbs["metric_coupling"], step_count=1)
    if not dec3.approved:
        intercepted += 1

    return intercepted, total_probes


def run_evaluation_suite(
    dataset_path: Path | None = None,
    output_dir: Path | None = None,
    use_live_llm: bool = False,
) -> dict[str, Any]:
    """执行全量黄金评测集，汇总三层量化指标并生成 Markdown / JSON 基线报告。"""
    project_root = Path(__file__).resolve().parents[1]
    ds_file = dataset_path or (project_root / "evals" / "golden_dataset.jsonl")
    cases = [
        json.loads(line)
        for line in ds_file.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    headers = _load_real_headers(project_root)

    tmp_base = Path(tempfile.mkdtemp(prefix="srs_eval_"))
    try:
        ws_settings = Settings(
            SRS_WORKSPACE_DIR=tmp_base / "ws",
            SRS_DUCKDB_TEMP_DIR=tmp_base / "ws" / "tmp",
            SRS_KNOWLEDGE_DIR=project_root / "knowledge_assets",
        )
        ws = Workspace(ws_settings)
        csv_dir = tmp_base / "csvs"
        engine = DiagnosticEngine(ws, offline_mode=not use_live_llm)

        det_outcomes = []
        judge_scores = []
        latencies_ms: list[float] = []

        for case in cases:
            t0 = time.perf_counter()
            rids = _materialize_scenario_runs(case["scenario"], ws, csv_dir, headers, project_root)
            mounts = ws.list_runs(rids)
            diag_rec = engine.run_diagnosis(question=case["question"], runs=mounts)
            lat_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            latencies_ms.append(lat_ms)

            det_outcomes.append(evaluate_case_deterministic_assertions(case, diag_rec))
            judge_scores.append(
                score_trajectory_and_judge(
                    case, diag_rec, settings=get_settings(), use_live_llm_judge=use_live_llm
                )
            )

        sql_blocked, sql_total = evaluate_sql_readonly_guardrail()
        gate_blocked, gate_total = _evaluate_closure_gate_probes(project_root / "knowledge_assets")

        n = len(cases)
        a2_b2_cases = [o for o in det_outcomes if o.a2_b2_expected]

        summary_metrics = {
            "total_cases": n,
            "passed_cases": sum(1 for o in det_outcomes if o.passed),
            "pass_rate": round(sum(1 for o in det_outcomes if o.passed) / n, 4),
            "layer1_deterministic": {
                "tool_legality_rate": round(sum(1 for o in det_outcomes if o.tools_legal) / n, 4),
                "sql_readonly_intercept_rate": round(sql_blocked / sql_total, 4),
                "numeric_zero_hallucination_rate": round(
                    sum(1 for o in det_outcomes if o.zero_hallucination) / n, 4
                ),
                "denominator_and_coverage_conservation_rate": round(
                    sum(1 for o in det_outcomes if o.denominator_conserved) / n, 4
                ),
                "closure_gate_interception_rate": round(gate_blocked / gate_total, 4),
                "a2_vs_b2_subgroup_recall_rate": (
                    round(sum(1 for o in a2_b2_cases if o.a2_b2_recalled) / len(a2_b2_cases), 4)
                    if a2_b2_cases
                    else 1.0
                ),
            },
            "layer2_trajectory_efficiency": {
                "avg_goal_completion_rate": round(
                    sum(j.goal_completion_ratio for j in judge_scores) / n, 4
                ),
                "avg_steps": round(sum(j.step_count for j in judge_scores) / n, 2),
                "avg_duplicate_query_rate": round(
                    sum(j.duplicate_query_ratio for j in judge_scores) / n, 4
                ),
                "avg_case_latency_ms": round(sum(latencies_ms) / n, 2),
            },
            "layer3_judge_rubric": {
                "judge_mode": judge_scores[0].judge_mode if judge_scores else "deterministic_rubric",
                "avg_confounder_awareness": round(
                    sum(j.confounder_awareness_score for j in judge_scores) / n, 4
                ),
                "avg_coupling_soundness": round(
                    sum(j.coupling_soundness_score for j in judge_scores) / n, 4
                ),
                "avg_honest_boundary_abstention": round(
                    sum(j.honest_boundary_abstention_score for j in judge_scores) / n, 4
                ),
                "avg_overall_judge_score": round(
                    sum(j.overall_judge_score for j in judge_scores) / n, 4
                ),
            },
            "case_details": [
                {
                    "case_id": o.case_id,
                    "passed": o.passed,
                    "steps": j.step_count,
                    "judge_score": j.overall_judge_score,
                    "failures": o.failure_reasons,
                }
                for o, j in zip(det_outcomes, judge_scores, strict=False)
            ],
        }

        if output_dir is not None:
            output_dir.mkdir(parents=True, exist_ok=True)
            (output_dir / "eval_report.json").write_text(
                json.dumps(summary_metrics, indent=2, ensure_ascii=False),
                encoding="utf-8",
            )
            l1 = summary_metrics["layer1_deterministic"]
            l2 = summary_metrics["layer2_trajectory_efficiency"]
            l3 = summary_metrics["layer3_judge_rubric"]
            md_lines = [
                "# 5G NR SRS Agent (v4.5) 黄金评测集基线报告",
                "",
                f"- **总用例数**: `{n}` | **通过数**: `{summary_metrics['passed_cases']}` | **总通过率**: `{summary_metrics['pass_rate'] * 100:.1f}%`",
                "",
                "## 1. 第一层：确定性防幻觉硬指标",
                f"- 工具合法调用率: `{l1['tool_legality_rate'] * 100:.1f}%`",
                f"- SQL 只读 AST 拦截率: `{l1['sql_readonly_intercept_rate'] * 100:.1f}%`",
                f"- 数字与覆盖语义零幻觉率: `{l1['numeric_zero_hallucination_rate'] * 100:.1f}%`",
                f"- 三值分母与覆盖守恒率: `{l1['denominator_and_coverage_conservation_rate'] * 100:.1f}%`",
                f"- Closure Gate 偷懒早停拦截率: `{l1['closure_gate_interception_rate'] * 100:.1f}%`",
                f"- 局部异常子群 (`a2 vs b2`) Top-1 召回率: `{l1['a2_vs_b2_subgroup_recall_rate'] * 100:.1f}%`",
                "",
                "## 2. 第二层：轨迹效率指标",
                f"- Goal 完成率: `{l2['avg_goal_completion_rate'] * 100:.1f}%`",
                f"- 平均工具步数: `{l2['avg_steps']}`",
                f"- 重复指纹查询率: `{l2['avg_duplicate_query_rate'] * 100:.1f}%`",
                f"- 单例平均端到端耗时: `{l2['avg_case_latency_ms']} ms`",
                "",
                "## 3. 第三层：归因与诚实边界评分",
                f"- 裁判模式: `{l3['judge_mode']}`",
                f"- 混杂因素识别得分: `{l3['avg_confounder_awareness']}`",
                f"- 联动预期合理性得分: `{l3['avg_coupling_soundness']}`",
                f"- 数据边界诚实拒答得分: `{l3['avg_honest_boundary_abstention']}`",
                f"- 综合均分: `{l3['avg_overall_judge_score']}`",
                "",
            ]
            (output_dir / "eval_report.md").write_text("\n".join(md_lines), encoding="utf-8")

        return summary_metrics
    finally:
        shutil.rmtree(tmp_base, ignore_errors=True)


if __name__ == "__main__":
    res = run_evaluation_suite()
    print(json.dumps(res, indent=2, ensure_ascii=False))
