"""Layer 3 LangGraph 3 节点单向主图编排引擎（plan_and_scope -> analyze_loop -> synthesize_and_render）。

特性：
1. 原生集成 SqliteSaver 持久化断点检查点与 LangGraph interrupt() 人机协同恢复；
2. 支持内部 OpenAI 兼容模型（原生 tool_calls + JSON-mode 自动降级）与离线确定性规则规划器无缝切换；
3. 内置纯 Python Closure Gate 防早停拦截与单向证据冻结 + Verifier 双重防幻觉核验（最多修复 2 次，仍失败自动降级 FACT_ONLY_NEED_EXPERT）。
"""

from __future__ import annotations

import json
import re
import sqlite3
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, TypedDict

from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt

from srs_agent.agent.gate import evaluate_closure_gate
from srs_agent.agent.nl_intent import infer_udt_stitching_intent
from srs_agent.agent.verifier import verify_claims_against_artifacts
from srs_agent.data.workspace import Workspace
from srs_agent.knowledge.catalog import load_field_catalog
from srs_agent.knowledge.playbook import (
    PlaybookSpec,
    build_exploratory_goals,
    collect_available_evidence_tags,
    load_all_playbooks,
    match_playbook_for_question,
)
from srs_agent.llm.client import DiagnosticModelProtocol, ModelAction, OpenAICompatibleClient
from srs_agent.reporting.renderer import (
    build_deterministic_claims_from_artifacts,
    render_final_report,
)
from srs_agent.schemas import (
    AnalysisContext,
    BudgetConfig,
    FinalReport,
    GoalItem,
    OutputMode,
    RunMount,
    ScopeFilter,
    ToolArtifact,
    VerifiedClaim,
    safe_json_dumps,
    sanitize_json_value,
)
from srs_agent.tools import (
    analyze_ab_comparison,
    analyze_metric_coupling,
    analyze_nonzero_activation,
    compare_visual_charts,
    detect_change_points,
    explain_result,
    inspect_datasets_and_schema,
    query_windows,
    run_safe_sql,
    scan_subgroup_divergence,
    search_knowledge_base,
)


class GraphRuntimeState(TypedDict, total=False):
    """可经 SqliteSaver 完整序列化的 LangGraph 状态字典。"""

    context: dict[str, Any]
    goals: list[dict[str, Any]]
    artifacts: list[dict[str, Any]]
    messages: list[dict[str, Any]]
    step_count: int
    rejected_count: int
    duplicate_fp_streak: int
    seen_fingerprints: list[str]
    stop_reason: str | None
    force_fact_only: bool
    is_frozen: bool
    needs_code_handoff: bool
    human_clarification: str | None
    final_report: dict[str, Any] | None


def _load_prompt(filename: str) -> str:
    p = Path(__file__).resolve().parent / "prompts" / filename
    return p.read_text(encoding="utf-8") if p.exists() else ""


def _infer_metrics_from_question(question: str, default_primary: str = "usrRsrp") -> list[str]:
    """从自然语言问句中利用权威字典与别名提取提及的指标列（严格保持问句中从左到右出现的先后顺序）。"""
    cat = load_field_catalog("l1_srs", "v1")
    q_low = question.lower()
    matched_positions: dict[str, int] = {}

    candidates = sorted(cat.alias_map.items(), key=lambda kv: len(kv[0]), reverse=True)
    for alias_low, canonical in candidates:
        pos: int | None = None
        if len(alias_low) <= 2 and alias_low.isascii():
            m = re.search(rf"\b{re.escape(alias_low)}\b", q_low)
            if m:
                pos = m.start()
        else:
            idx = q_low.find(alias_low)
            if idx != -1:
                pos = idx
        if pos is not None and (canonical not in matched_positions or pos < matched_positions[canonical]):
            matched_positions[canonical] = pos

    ordered = [k for k, _ in sorted(matched_positions.items(), key=lambda kv: kv[1])]
    coord_names = {"logicCellId", "crnti", "uwDate", "uwTime", "frmNum", "subFrmNum", "slotId", "resourceId"}
    biz = [c for c in ordered if c not in coord_names]
    return biz if biz else [default_primary]


class RuleGuidedFallbackModel:
    """当内网未配置实时 LLM API 或显式开启离线模式时，基于剧本与数据状态驱动工具调度的确定性策略器。"""

    def __init__(self, context: AnalysisContext) -> None:
        self._context = context
        self._calls = 0

    @property
    def calls_used(self) -> int:
        return self._calls

    def decide_next_action(
        self,
        system_prompt: str,
        conversation_summary: str,
        tool_schemas: list[dict[str, Any]],
    ) -> ModelAction:
        self._calls += 1
        state_snap = json.loads(conversation_summary)
        present_tags = set(state_snap.get("present_evidence_tags", []))
        artifacts_meta = state_snap.get("artifacts", [])
        pb_id = self._context.matched_playbook_id
        mentioned = _infer_metrics_from_question(self._context.question)
        primary_metric = mentioned[0]
        run_ids = [r.run_id for r in self._context.runs]

        # 第一步永远先拿 schema_overview
        if "schema_overview" not in present_tags:
            return ModelAction(
                action_type="call_tool",
                tool_name="inspect_datasets_and_schema",
                arguments={"run_ids": run_ids},
            )

        # 从 schema_overview 获取实际存在的非空列集合，避免请求被裁剪掉的列
        avail_cols: set[str] = set()
        for am in artifacts_meta:
            if am.get("evidence_type") == "schema_overview":
                l1 = am.get("summary_dict", {}).get("sources", {}).get("L1_SRS", {})
                for col_item in l1.get("active_main_columns", []):
                    avail_cols.add(str(col_item["name"]))
        if avail_cols and primary_metric not in avail_cols:
            for fallback_col in ("usrRsrp", "preSinr", "srsUeNiDb", "taValue"):
                if fallback_col in avail_cols:
                    primary_metric = fallback_col
                    break

        if pb_id == "ab_comparison":
            runs_a = [r.run_id for r in self._context.runs if r.arm == "A"] or run_ids[:1]
            runs_b = [r.run_id for r in self._context.runs if r.arm == "B"] or run_ids[1:2]
            if "ab_main_diff" not in present_tags and runs_a and runs_b:
                return ModelAction(
                    action_type="call_tool",
                    tool_name="analyze_ab_comparison",
                    arguments={"run_ids_a": runs_a, "run_ids_b": runs_b, "metric": primary_metric},
                )
            if "subgroup_divergence_scan" not in present_tags and runs_a and runs_b:
                return ModelAction(
                    action_type="call_tool",
                    tool_name="scan_subgroup_divergence",
                    arguments={"run_ids_a": runs_a, "run_ids_b": runs_b, "metric": primary_metric},
                )

        elif pb_id == "change_point":
            r0 = run_ids[0]
            if "changepoint_scan" not in present_tags:
                return ModelAction(
                    action_type="call_tool",
                    tool_name="detect_change_points",
                    arguments={"run_id": r0, "metric": primary_metric},
                )
            if "subgroup_divergence_scan" not in present_tags:
                split_s: int | None = None
                for am in artifacts_meta:
                    if am.get("evidence_type") == "changepoint_scan":
                        cps = am.get("summary_dict", {}).get("top_change_points", [])
                        if cps:
                            split_s = int(cps[0]["change_slot"])
                if split_s is not None:
                    sub_metric = (
                        mentioned[1]
                        if len(mentioned) > 1 and mentioned[1] in avail_cols
                        else ("srsUeNiDb" if primary_metric == "srsSpfSwitch" and "srsUeNiDb" in avail_cols else primary_metric)
                    )
                    return ModelAction(
                        action_type="call_tool",
                        tool_name="scan_subgroup_divergence",
                        arguments={
                            "run_id": r0,
                            "metric": sub_metric,
                            "split_slot": split_s,
                            "min_samples": 5,
                        },
                    )

        elif pb_id == "nonzero_activation":
            target_flag = (
                "codeUsrSpfFlag"
                if ("spf" in self._context.question.lower() and "codeUsrSpfFlag" in avail_cols)
                else primary_metric
            )
            if "activation_summary" not in present_tags:
                feat = "spf" if target_flag == "codeUsrSpfFlag" else None
                return ModelAction(
                    action_type="call_tool",
                    tool_name="analyze_nonzero_activation",
                    arguments={"run_ids": run_ids, "metric": target_flag, "feature_id": feat},
                )

        elif pb_id == "metric_coupling":
            r0 = run_ids[0]
            mx = mentioned[0] if mentioned else "taValue"
            my = (
                mentioned[1]
                if len(mentioned) >= 2
                else ("srsMaxTmDelay" if mx == "taValue" and "srsMaxTmDelay" in avail_cols else "preSinr")
            )
            if avail_cols:
                if mx not in avail_cols:
                    mx = "usrRsrp" if "usrRsrp" in avail_cols else next(iter(avail_cols))
                if my not in avail_cols or my == mx:
                    my = "preSinr" if ("preSinr" in avail_cols and mx != "preSinr") else next(iter(avail_cols))
            if "metric_coupling_analysis" not in present_tags:
                return ModelAction(
                    action_type="call_tool",
                    tool_name="analyze_metric_coupling",
                    arguments={"run_id": r0, "metric_x": mx, "metric_y": my},
                )

        else:
            # 自定义演进 Playbook 或探索模式：根据所需证据类型动态调度对应工具
            goal_reqs = {
                req
                for g in state_snap.get("goals", [])
                for req in g.get("required_evidence_types", [])
            }
            if "changepoint_scan" in goal_reqs and "changepoint_scan" not in present_tags and run_ids:
                return ModelAction(
                    action_type="call_tool",
                    tool_name="detect_change_points",
                    arguments={"run_id": run_ids[0], "metric": primary_metric},
                )
            if "window_series" not in present_tags and run_ids:
                return ModelAction(
                    action_type="call_tool",
                    tool_name="query_windows",
                    arguments={"run_id": run_ids[0], "metric": primary_metric},
                )

        all_aids = [str(am["artifact_id"]) for am in artifacts_meta]
        goal_updates = [
            {
                "goal_id": g["goal_id"],
                "status": "VERIFIED" if all_aids else "BOUNDARY_REACHED",
                "supporting_artifact_ids": all_aids,
            }
            for g in state_snap.get("goals", [])
        ]
        return ModelAction(
            action_type="finish_analysis",
            tool_name="finish_analysis",
            arguments={"goal_updates": goal_updates},
        )

    def draft_synthesis(self, system_prompt: str, evidence_bundle_json: str) -> dict[str, Any]:
        self._calls += 1
        bundle = json.loads(evidence_bundle_json)
        arts = [ToolArtifact.model_validate(a) for a in bundle.get("artifacts", [])]
        det_claims = build_deterministic_claims_from_artifacts(arts)
        return {
            "direct_answer": f"已完成对问题「{self._context.question}」的确定性证据采集与核验。",
            "verified_claims": [c.model_dump() for c in det_claims],
            "boundary_and_gaps": [],
            "suggested_expert_actions": [],
        }


def _build_tool_schemas() -> list[dict[str, Any]]:
    """扁平化工具 JSON Schema 列表，兼容内网模型的函数调用解析能力。"""
    return [
        {
            "name": "inspect_datasets_and_schema",
            "description": "盘点挂载 runs、对齐与覆盖状态及可用非空列目录",
            "parameters": {
                "type": "object",
                "properties": {
                    "run_ids": {"type": "array", "items": {"type": "string"}},
                    "include_dropped_columns": {"type": "boolean"},
                },
            },
        },
        {
            "name": "analyze_ab_comparison",
            "description": "非同期 A/B 对比（含混杂因素体检与 RSRP 分层对比）",
            "parameters": {
                "type": "object",
                "properties": {
                    "run_ids_a": {"type": "array", "items": {"type": "string"}},
                    "run_ids_b": {"type": "array", "items": {"type": "string"}},
                    "metric": {"type": "string"},
                },
                "required": ["run_ids_a", "run_ids_b", "metric"],
            },
        },
        {
            "name": "detect_change_points",
            "description": "按 data_level 分线扫描突变区间并生成 WebGL 全量图与 6 维波形摘要（UDT 单用户测试可传 stitch_across_crnti=true 跨重接 C-RNTI 拼接）",
            "parameters": {
                "type": "object",
                "properties": {
                    "run_id": {"type": "string"},
                    "metric": {"type": "string"},
                    "stitch_across_crnti": {"type": "boolean"},
                },
                "required": ["run_id", "metric"],
            },
        },
        {
            "name": "scan_subgroup_divergence",
            "description": "多维/分段子群差异扫描，定位整体均值掩盖下的局部异常子群 (a2 vs b2)",
            "parameters": {
                "type": "object",
                "properties": {
                    "metric": {"type": "string"},
                    "run_ids_a": {"type": "array", "items": {"type": "string"}},
                    "run_ids_b": {"type": "array", "items": {"type": "string"}},
                    "run_id": {"type": "string"},
                    "split_slot": {"type": "integer"},
                    "min_samples": {"type": "integer"},
                },
                "required": ["metric"],
            },
        },
        {
            "name": "analyze_metric_coupling",
            "description": "单数据内双指标时滞、形态、相关性、三角验证与 3 级预期标尺校验（UDT 单用户可传 stitch_across_crnti=true）",
            "parameters": {
                "type": "object",
                "properties": {
                    "run_id": {"type": "string"},
                    "metric_x": {"type": "string"},
                    "metric_y": {"type": "string"},
                    "stitch_across_crnti": {"type": "boolean"},
                },
                "required": ["run_id", "metric_x", "metric_y"],
            },
        },
        {
            "name": "analyze_nonzero_activation",
            "description": "三值逻辑非零/生效占比统计（条目级/轮发去重级/连接段级）及未生效拆解",
            "parameters": {
                "type": "object",
                "properties": {
                    "run_ids": {"type": "array", "items": {"type": "string"}},
                    "metric": {"type": "string"},
                    "feature_id": {"type": "string"},
                },
                "required": ["run_ids", "metric"],
            },
        },
        {
            "name": "query_windows",
            "description": "按左闭右开 radio_slot 固定步长输出窗口统计序列",
            "parameters": {
                "type": "object",
                "properties": {
                    "run_id": {"type": "string"},
                    "metric": {"type": "string"},
                    "window_slots": {"type": "integer"},
                },
                "required": ["run_id", "metric"],
            },
        },
        {
            "name": "run_safe_sql",
            "description": "在安全只读视图 (v_l1_srs_valid 等) 上执行 SELECT 探索查询",
            "parameters": {
                "type": "object",
                "properties": {"sql": {"type": "string"}},
                "required": ["sql"],
            },
        },
        {
            "name": "ask_human_clarification",
            "description": "当问题口径或对象存在歧义时中断请求开发者确认",
            "parameters": {
                "type": "object",
                "properties": {
                    "question": {"type": "string"},
                    "options": {"type": "array", "items": {"type": "string"}},
                },
                "required": ["question"],
            },
        },
        {
            "name": "finish_analysis",
            "description": "提交全部 Goal 终态与支撑 artifact_ids，触发确定性 Closure Gate 校验",
            "parameters": {
                "type": "object",
                "properties": {
                    "goal_updates": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "goal_id": {"type": "string"},
                                "status": {
                                    "type": "string",
                                    "enum": ["VERIFIED", "BOUNDARY_REACHED", "UNRESOLVED"],
                                },
                                "supporting_artifact_ids": {
                                    "type": "array",
                                    "items": {"type": "string"},
                                },
                                "boundary_reason": {"type": "string"},
                            },
                            "required": ["goal_id", "status"],
                        },
                    }
                },
                "required": ["goal_updates"],
            },
        },
    ]


def _dispatch_domain_tool(
    workspace: Workspace,
    context: AnalysisContext,
    tool_name: str,
    arguments: dict[str, Any],
) -> ToolArtifact:
    """统一分派并执行本地确定性工具，自动继承 AnalysisContext.scope。"""
    scope = context.scope
    default_runs = [r.run_id for r in context.runs]

    if tool_name == "inspect_datasets_and_schema":
        return inspect_datasets_and_schema(
            workspace,
            run_ids=arguments.get("run_ids") or default_runs,
            include_dropped_columns=bool(arguments.get("include_dropped_columns", False)),
        )
    if tool_name == "analyze_ab_comparison":
        ra = arguments.get("run_ids_a") or [r.run_id for r in context.runs if r.arm == "A"]
        rb = arguments.get("run_ids_b") or [r.run_id for r in context.runs if r.arm == "B"]
        return analyze_ab_comparison(
            workspace,
            run_ids_a=ra,
            run_ids_b=rb,
            metric=str(arguments["metric"]),
            scope=scope,
        )
    if tool_name == "detect_change_points":
        rid = str(arguments.get("run_id") or default_runs[0])
        eff_scope = (
            scope.model_copy(update={"stitch_across_crnti": bool(arguments["stitch_across_crnti"])})
            if "stitch_across_crnti" in arguments
            else scope
        )
        return detect_change_points(
            workspace,
            run_id=rid,
            metric=str(arguments["metric"]),
            scope=eff_scope,
        )
    if tool_name == "scan_subgroup_divergence":
        return scan_subgroup_divergence(
            workspace,
            metric=str(arguments["metric"]),
            run_ids_a=arguments.get("run_ids_a"),
            run_ids_b=arguments.get("run_ids_b"),
            run_id=arguments.get("run_id") or (default_runs[0] if not arguments.get("run_ids_a") else None),
            split_slot=arguments.get("split_slot"),
            window_a=tuple(arguments["window_a"]) if arguments.get("window_a") else None,
            window_b=tuple(arguments["window_b"]) if arguments.get("window_b") else None,
            scope=scope,
            min_samples=int(arguments.get("min_samples", 10)),
        )
    if tool_name == "analyze_metric_coupling":
        rid = str(arguments.get("run_id") or default_runs[0])
        eff_scope = (
            scope.model_copy(update={"stitch_across_crnti": bool(arguments["stitch_across_crnti"])})
            if "stitch_across_crnti" in arguments
            else scope
        )
        return analyze_metric_coupling(
            workspace,
            run_id=rid,
            metric_x=str(arguments["metric_x"]),
            metric_y=str(arguments["metric_y"]),
            third_metrics=arguments.get("third_metrics"),
            scope=eff_scope,
        )
    if tool_name == "analyze_nonzero_activation":
        rids = arguments.get("run_ids") or default_runs
        return analyze_nonzero_activation(
            workspace,
            run_ids=list(rids),
            metric=str(arguments["metric"]),
            scope=scope,
            feature_id=arguments.get("feature_id"),
            assumed_complete=bool(arguments.get("assumed_complete", False)),
        )
    if tool_name == "query_windows":
        rid = str(arguments.get("run_id") or default_runs[0])
        return query_windows(
            workspace,
            run_id=rid,
            metric=str(arguments["metric"]),
            window_slots=int(arguments.get("window_slots", 2000)),
            scope=scope,
        )
    if tool_name == "run_safe_sql":
        return run_safe_sql(
            workspace,
            sql=str(arguments["sql"]),
            run_ids=default_runs,
        )
    if tool_name == "search_knowledge_base":
        return search_knowledge_base(
            workspace,
            query=str(arguments["query"]),
            source_type=str(arguments.get("source_type", "l1_srs")),
        )
    if tool_name == "compare_visual_charts":
        return compare_visual_charts(
            workspace,
            artifact_id_a=str(arguments["artifact_id_a"]),
            artifact_id_b=str(arguments["artifact_id_b"]),
        )
    if tool_name == "explain_result":
        res = explain_result(
            workspace,
            record_id=arguments.get("record_id"),
            artifact_id=arguments.get("artifact_id"),
            run_id=arguments.get("run_id") or (default_runs[0] if default_runs else None),
            persist_artifact=True,
        )
        from srs_agent.tools.registry import ArtifactStore

        return ArtifactStore(workspace).load_artifact(str(res["saved_artifact_id"]))

    raise ValueError(f"Unknown or unsupported tool '{tool_name}'.")


@contextmanager
def _open_sqlite_checkpointer(db_path: Path) -> Iterator[SqliteSaver]:
    """创建并确保在退出时立即关闭句柄的 SqliteSaver（兼容 Windows 文件锁释放）。"""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), check_same_thread=False, timeout=30.0)
    try:
        saver = SqliteSaver(conn)
        saver.setup()
        yield saver
    finally:
        conn.close()


class DiagnosticEngine:
    """封装 LangGraph 3 节点主图的诊断执行与恢复引擎。"""

    def __init__(
        self,
        workspace: Workspace,
        model_client: DiagnosticModelProtocol | None = None,
        offline_mode: bool = False,
    ) -> None:
        self.workspace = workspace
        self.injected_model = model_client
        self.offline_mode = offline_mode
        self.checkpoints_path = workspace.root / "checkpoints.sqlite3"
        self.analyses_dir = workspace.root / "analyses"
        self.analyses_dir.mkdir(parents=True, exist_ok=True)
        self.playbooks: dict[str, PlaybookSpec] = load_all_playbooks(
            str(workspace.settings.resolved_knowledge_dir())
        )

    def _resolve_model(self, context: AnalysisContext) -> DiagnosticModelProtocol:
        if self.injected_model is not None:
            return self.injected_model
        if not self.offline_mode and self.workspace.settings.has_live_llm_config:
            return OpenAICompatibleClient(
                settings=self.workspace.settings,
                max_calls=context.budget.max_model_calls,
                max_budget_seconds=float(context.budget.max_seconds),
            )
        return RuleGuidedFallbackModel(context)

    def _build_compiled_graph(
        self,
        checkpointer: SqliteSaver,
        started_monotonic: float,
    ):
        analyzer_prompt = _load_prompt("analyzer_system.md")
        synthesizer_prompt = _load_prompt("synthesizer_system.md")
        tool_schemas = _build_tool_schemas()

        def node_plan_and_scope(state: GraphRuntimeState) -> GraphRuntimeState:
            """节点 1：plan_and_scope —— 匹配声明式 Playbook、确定主分析粒度 Grain 与初始化 Goal Ledger。"""
            ctx = AnalysisContext.model_validate(state["context"])
            pb = match_playbook_for_question(ctx.question, ctx.runs, self.playbooks)
            if pb is not None:
                updated_ctx = ctx.model_copy(
                    update={
                        "matched_playbook_id": pb.playbook_id,
                        "execution_mode": "PLAYBOOK",
                        "primary_grain": pb.primary_grain,
                    }
                )
                goals = pb.instantiate_goals()
            else:
                updated_ctx = ctx.model_copy(
                    update={
                        "matched_playbook_id": None,
                        "execution_mode": "EXPLORATORY",
                        "primary_grain": "window",
                    }
                )
                goals = build_exploratory_goals(ctx.question)

            return {
                "context": updated_ctx.model_dump(),
                "goals": [g.model_dump() for g in goals],
                "artifacts": list(state.get("artifacts", [])),
                "messages": list(state.get("messages", [])),
                "step_count": int(state.get("step_count", 0)),
                "rejected_count": int(state.get("rejected_count", 0)),
                "duplicate_fp_streak": int(state.get("duplicate_fp_streak", 0)),
                "seen_fingerprints": list(state.get("seen_fingerprints", [])),
                "is_frozen": False,
                "force_fact_only": False,
                "needs_code_handoff": False,
            }

        def node_analyze_loop(state: GraphRuntimeState) -> GraphRuntimeState:
            """节点 2：analyze_loop —— 工具调度、HITL interrupt() 恢复与纯 Python Closure Gate 闭环校验。"""
            ctx = AnalysisContext.model_validate(state["context"])
            goals = [GoalItem.model_validate(g) for g in state.get("goals", [])]
            artifacts = [ToolArtifact.model_validate(a) for a in state.get("artifacts", [])]
            messages = list(state.get("messages", []))
            step_count = int(state.get("step_count", 0))
            rejected_count = int(state.get("rejected_count", 0))
            dup_streak = int(state.get("duplicate_fp_streak", 0))
            seen_fps = set(state.get("seen_fingerprints", []))
            pb = self.playbooks.get(ctx.matched_playbook_id) if ctx.matched_playbook_id else None

            model = self._resolve_model(ctx)

            while True:
                elapsed = time.monotonic() - started_monotonic
                budget_out = (
                    elapsed >= ctx.budget.max_seconds
                    or step_count >= ctx.budget.max_steps
                    or model.calls_used >= ctx.budget.max_model_calls
                )
                if budget_out or dup_streak >= 2:
                    gate_dec = evaluate_closure_gate(
                        context=ctx,
                        goals=goals,
                        artifacts=artifacts,
                        playbook=pb,
                        step_count=step_count,
                        duplicate_fp_streak=dup_streak,
                        budget_exhausted=budget_out,
                    )
                    return self._freeze_state(
                        ctx, goals, artifacts, messages, step_count, rejected_count, dup_streak, seen_fps, gate_dec
                    )

                conv_payload = safe_json_dumps(
                    {
                        "question": ctx.question,
                        "human_clarification": state.get("human_clarification"),
                        "execution_mode": ctx.execution_mode,
                        "matched_playbook_id": ctx.matched_playbook_id,
                        "runs": [r.model_dump() for r in ctx.runs],
                        "scope": ctx.scope.model_dump(),
                        "goals": [g.model_dump() for g in goals],
                        "present_evidence_tags": sorted(collect_available_evidence_tags(artifacts)),
                        "artifacts": [
                            {
                                "artifact_id": a.artifact_id,
                                "tool_name": a.tool_name,
                                "evidence_type": a.evidence_type,
                                "coverage_status": a.coverage_status,
                                "summary_dict": a.summary_dict,
                            }
                            for a in artifacts
                        ],
                        "recent_feedback": messages[-4:],
                    }
                )

                try:
                    action = model.decide_next_action(analyzer_prompt, conv_payload, tool_schemas)
                except TimeoutError:
                    gate_dec = evaluate_closure_gate(
                        ctx, goals, artifacts, pb, step_count, dup_streak, budget_exhausted=True
                    )
                    return self._freeze_state(
                        ctx, goals, artifacts, messages, step_count, rejected_count, dup_streak, seen_fps, gate_dec
                    )

                # 分支 A：模型请求人机协同消歧（触发 LangGraph 原生 interrupt 挂起状态）
                if action.action_type == "ask_human":
                    human_reply = interrupt(
                        {
                            "type": "clarification_required",
                            "analysis_id": ctx.analysis_id,
                            "question": action.clarification_question,
                            "options": action.clarification_options,
                        }
                    )
                    state["human_clarification"] = str(human_reply)
                    # 若人工传回了 slot_range（如来自 HTML 鼠标框选），同步收窄上下文范围
                    if isinstance(human_reply, dict) and "slot_range" in human_reply:
                        sr = human_reply["slot_range"]
                        ctx = ctx.model_copy(
                            update={"scope": ctx.scope.model_copy(update={"slot_range": (int(sr[0]), int(sr[1]))})}
                        )
                    messages.append({"role": "human", "content": str(human_reply)})
                    continue

                # 分支 B：模型调用 finish_analysis 请求交账，进入纯 Python Closure Gate 审查
                if action.action_type == "finish_analysis":
                    updates = action.arguments.get("goal_updates", [])
                    upd_map = {str(u.get("goal_id")): u for u in updates if isinstance(u, dict)}
                    all_aids = [a.artifact_id for a in artifacts]
                    for idx, g in enumerate(goals):
                        if g.goal_id in upd_map:
                            u = upd_map[g.goal_id]
                            goals[idx] = g.model_copy(
                                update={
                                    "status": u.get("status", "VERIFIED"),
                                    "supporting_artifact_ids": list(
                                        u.get("supporting_artifact_ids") or all_aids
                                    ),
                                    "boundary_reason": u.get("boundary_reason"),
                                }
                            )
                        elif all_aids and g.status == "PENDING":
                            goals[idx] = g.model_copy(
                                update={"status": "VERIFIED", "supporting_artifact_ids": all_aids}
                            )

                    gate_dec = evaluate_closure_gate(
                        context=ctx,
                        goals=goals,
                        artifacts=artifacts,
                        playbook=pb,
                        step_count=step_count,
                        duplicate_fp_streak=dup_streak,
                        budget_exhausted=False,
                    )
                    if gate_dec.approved:
                        return self._freeze_state(
                            ctx, goals, artifacts, messages, step_count, rejected_count, dup_streak, seen_fps, gate_dec
                        )

                    # 被 Closure Gate 驳回：把缺失证据原因精确写回消息，打回重做！
                    rejected_count += 1
                    step_count += 1
                    for idx, g in enumerate(goals):
                        if any(req in gate_dec.missing_evidence for req in g.required_evidence_types):
                            goals[idx] = g.model_copy(update={"status": "PENDING"})
                    messages.append(
                        {
                            "role": "closure_gate",
                            "content": f"REJECTED: {gate_dec.rejection_feedback}",
                            "missing_evidence": gate_dec.missing_evidence,
                        }
                    )
                    continue

                # 分支 C：执行确定性领域工具（支持单轮多并行 tool_calls 顺序执行）
                pending_calls = [(str(action.tool_name or ""), action.arguments)] + list(
                    getattr(action, "extra_tool_calls", []) or []
                )
                for tname, targs in pending_calls:
                    step_count += 1
                    try:
                        art = _dispatch_domain_tool(self.workspace, ctx, tname, targs)
                        if art.query_fingerprint in seen_fps:
                            dup_streak += 1
                        else:
                            dup_streak = 0
                            seen_fps.add(art.query_fingerprint)
                            artifacts.append(art)
                        messages.append(
                            {
                                "role": "tool",
                                "tool_name": tname,
                                "artifact_id": art.artifact_id,
                                "evidence_type": art.evidence_type,
                            }
                        )
                    except (ValueError, KeyError, FileNotFoundError, RuntimeError) as exc:
                        dup_streak += 1
                        messages.append(
                            {
                                "role": "tool_error",
                                "tool_name": tname,
                                "error": str(exc),
                            }
                        )
                    if step_count >= ctx.budget.max_steps:
                        break

        def node_synthesize_and_render(state: GraphRuntimeState) -> GraphRuntimeState:
            """节点 3：synthesize_and_render —— 单向冻结下核验数字/单位/覆盖语义（失败最多修复 2 次，否则降级 FACT_ONLY），Jinja2 确定性渲染。"""
            ctx = AnalysisContext.model_validate(state["context"])
            artifacts = [ToolArtifact.model_validate(a) for a in state.get("artifacts", [])]
            is_frozen = bool(state.get("is_frozen", False))
            stop_reason = str(state.get("stop_reason") or "GOALS_VERIFIED")
            force_fact_only = bool(state.get("force_fact_only", False))
            needs_handoff = bool(state.get("needs_code_handoff", False))

            handoff_payload: dict[str, Any] | None = None
            if needs_handoff:
                handoff_payload = {
                    "analysis_id": ctx.analysis_id,
                    "reason": stop_reason,
                    "artifact_ids": [a.artifact_id for a in artifacts],
                }

            # 若预算耗尽、探索模式或触达边界，直接关闭归因权限，由确定性证据生成 FACT_ONLY 报告
            if force_fact_only or stop_reason in ("BUDGET_EXHAUSTED", "NO_PROGRESS", "BOUNDARY_REACHED", "EXPLORATORY_COMPLETED"):
                out_mode: OutputMode = (
                    "PARTIAL_BUDGET"
                    if stop_reason in ("BUDGET_EXHAUSTED", "NO_PROGRESS")
                    else "FACT_ONLY_NEED_EXPERT"
                )
                det_claims = build_deterministic_claims_from_artifacts(artifacts)
                report = render_final_report(
                    context=ctx,
                    output_mode=out_mode,
                    stop_reason=stop_reason,
                    claims=det_claims,
                    artifacts=artifacts,
                    direct_answer=None,
                    code_handoff_payload=handoff_payload,
                )
                return {"final_report": report.model_dump()}

            # 尝试模型结构化综述 + Verifier 核验（最多修复重试 2 次）
            model = self._resolve_model(ctx)
            feedback_notes: list[str] = []
            verified_claims: list[VerifiedClaim] | None = None
            direct_ans: str | None = None
            gaps: list[str] = []
            expert_acts: list[str] = []

            for _attempt in range(3):
                bundle_str = safe_json_dumps(
                    {
                        "question": ctx.question,
                        "artifacts": [a.model_dump() for a in artifacts],
                        "verifier_feedback": feedback_notes,
                    }
                )
                try:
                    draft = model.draft_synthesis(synthesizer_prompt, bundle_str)
                    raw_claims = [
                        VerifiedClaim.model_validate(c)
                        for c in draft.get("verified_claims", [])
                    ]
                    vres = verify_claims_against_artifacts(
                        claims=raw_claims,
                        artifacts=artifacts,
                        is_frozen=is_frozen,
                    )
                    if vres.passed and raw_claims:
                        verified_claims = raw_claims
                        direct_ans = draft.get("direct_answer")
                        gaps = list(draft.get("boundary_and_gaps", []))
                        expert_acts = list(draft.get("suggested_expert_actions", []))
                        break
                    feedback_notes = vres.violations or ["Empty verified_claims returned."]
                except (ValueError, KeyError, TypeError, RuntimeError) as exc:
                    feedback_notes = [f"Synthesis schema error: {exc}"]

            if verified_claims is None:
                # 连续修复仍未通过零幻觉核验：自动安全降级为 FACT_ONLY_NEED_EXPERT
                det_claims = build_deterministic_claims_from_artifacts(artifacts)
                report = render_final_report(
                    context=ctx,
                    output_mode="FACT_ONLY_NEED_EXPERT",
                    stop_reason="VERIFIER_DOWNGRADED",
                    claims=det_claims,
                    artifacts=artifacts,
                    direct_answer=None,
                    boundary_and_gaps=[
                        "模型综合草稿未通过程序数值/覆盖语义零幻觉核验，已自动拦截未授权数值并降级为纯事实输出。"
                    ],
                    code_handoff_payload=handoff_payload,
                )
                return {"final_report": report.model_dump()}

            report = render_final_report(
                context=ctx,
                output_mode="CONCLUSIVE",
                stop_reason=stop_reason,
                claims=verified_claims,
                artifacts=artifacts,
                direct_answer=direct_ans,
                boundary_and_gaps=gaps,
                code_handoff_payload=handoff_payload,
                suggested_expert_actions=expert_acts,
            )
            return {"final_report": report.model_dump()}

        builder = StateGraph(GraphRuntimeState)
        builder.add_node("plan_and_scope", node_plan_and_scope)
        builder.add_node("analyze_loop", node_analyze_loop)
        builder.add_node("synthesize_and_render", node_synthesize_and_render)

        builder.add_edge(START, "plan_and_scope")
        builder.add_edge("plan_and_scope", "analyze_loop")
        builder.add_edge("analyze_loop", "synthesize_and_render")
        builder.add_edge("synthesize_and_render", END)

        return builder.compile(checkpointer=checkpointer)

    @staticmethod
    def _freeze_state(
        ctx: AnalysisContext,
        goals: list[GoalItem],
        artifacts: list[ToolArtifact],
        messages: list[dict[str, Any]],
        step_count: int,
        rejected_count: int,
        dup_streak: int,
        seen_fps: set[str],
        gate_dec,
    ) -> GraphRuntimeState:
        needs_handoff = False
        for a in artifacts:
            yard = a.summary_dict.get("expectation_yardstick", {})
            if isinstance(yard, dict) and yard.get("recommend_code_agent_handoff") is True:
                needs_handoff = True
            off_bd = a.summary_dict.get("off_group_breakdown", {})
            if isinstance(off_bd, dict) and float(off_bd.get("residual_unexplained_ratio") or 0.0) >= 0.10:
                needs_handoff = True

        return sanitize_json_value(
            {
                "context": ctx.model_dump(),
                "goals": [g.model_dump() for g in goals],
                "artifacts": [a.model_dump() for a in artifacts],
                "messages": messages,
                "step_count": step_count,
                "rejected_count": rejected_count,
                "duplicate_fp_streak": dup_streak,
                "seen_fingerprints": sorted(seen_fps),
                "stop_reason": gate_dec.stop_reason,
                "force_fact_only": gate_dec.force_fact_only,
                "is_frozen": True,
                "needs_code_handoff": needs_handoff,
            }
        )

    def run_diagnosis(
        self,
        question: str,
        runs: list[RunMount],
        scope: ScopeFilter | None = None,
        budget: BudgetConfig | None = None,
        analysis_id: str | None = None,
    ) -> dict[str, Any]:
        """启动一次完整诊断会话；若触发 HITL 中断则返回 status='INTERRUPTED' 及待确认信息。"""
        aid = analysis_id or f"ana_{uuid.uuid4().hex[:10]}"
        eff_scope = scope or ScopeFilter()
        if not eff_scope.stitch_across_crnti and infer_udt_stitching_intent(question):
            eff_scope = eff_scope.model_copy(update={"stitch_across_crnti": True})
        ctx = AnalysisContext(
            analysis_id=aid,
            question=question,
            runs=runs,
            scope=eff_scope,
            budget=budget or BudgetConfig(
                max_steps=self.workspace.settings.max_steps,
                max_seconds=self.workspace.settings.max_seconds,
                max_model_calls=self.workspace.settings.max_model_calls,
            ),
        )

        init_state: GraphRuntimeState = {
            "context": ctx.model_dump(),
            "goals": [],
            "artifacts": [],
            "messages": [],
            "step_count": 0,
            "rejected_count": 0,
            "duplicate_fp_streak": 0,
            "seen_fingerprints": [],
            "is_frozen": False,
        }

        cfg = {"configurable": {"thread_id": aid}}
        t0 = time.monotonic()
        with _open_sqlite_checkpointer(self.checkpoints_path) as saver:
            graph = self._build_compiled_graph(saver, started_monotonic=t0)
            out_state = graph.invoke(init_state, config=cfg)
            snap = graph.get_state(cfg)

            if snap.next:
                interrupt_payload = (
                    snap.tasks[0].interrupts[0].value
                    if (snap.tasks and snap.tasks[0].interrupts)
                    else {"question": "需要人工确认口径"}
                )
                record = {
                    "analysis_id": aid,
                    "status": "INTERRUPTED",
                    "interrupt": interrupt_payload,
                    "state": out_state,
                }
                self._persist_analysis_snapshot(aid, record)
                return record

        report_dict = out_state.get("final_report")
        report = FinalReport.model_validate(report_dict)
        record = {
            "analysis_id": aid,
            "status": "COMPLETED",
            "rejected_count": out_state.get("rejected_count", 0),
            "step_count": out_state.get("step_count", 0),
            "needs_code_handoff": out_state.get("needs_code_handoff", False),
            "artifacts": out_state.get("artifacts", []),
            "goals": out_state.get("goals", []),
            "context": out_state.get("context", {}),
            "final_report": report.model_dump(),
        }
        self._persist_analysis_snapshot(aid, record)
        return record

    def resume_diagnosis(
        self,
        analysis_id: str,
        human_input: Any,
    ) -> dict[str, Any]:
        """从 SqliteSaver 断点恢复被 HITL interrupt() 挂起的诊断任务。"""
        cfg = {"configurable": {"thread_id": analysis_id}}
        t0 = time.monotonic()
        with _open_sqlite_checkpointer(self.checkpoints_path) as saver:
            graph = self._build_compiled_graph(saver, started_monotonic=t0)
            out_state = graph.invoke(Command(resume=human_input), config=cfg)

        report = FinalReport.model_validate(out_state["final_report"])
        record = {
            "analysis_id": analysis_id,
            "status": "COMPLETED",
            "rejected_count": out_state.get("rejected_count", 0),
            "step_count": out_state.get("step_count", 0),
            "needs_code_handoff": out_state.get("needs_code_handoff", False),
            "artifacts": out_state.get("artifacts", []),
            "goals": out_state.get("goals", []),
            "context": out_state.get("context", {}),
            "final_report": report.model_dump(),
        }
        self._persist_analysis_snapshot(analysis_id, record)
        return record

    def _persist_analysis_snapshot(self, analysis_id: str, payload: dict[str, Any]) -> Path:
        out_path = self.analyses_dir / f"{analysis_id}.json"
        out_path.write_text(safe_json_dumps(payload, indent=2), encoding="utf-8")
        return out_path

    def load_analysis_snapshot(self, analysis_id: str) -> dict[str, Any]:
        p = self.analyses_dir / f"{analysis_id}.json"
        if not p.exists():
            raise FileNotFoundError(f"Analysis record not found: {analysis_id}")
        return json.loads(p.read_text(encoding="utf-8"))
