"""评测第 1 层：确定性硬指标断言（assertions.py）。
核验指标：
1. 工具调用合法率 (tool_legality_rate)
2. SQL 只读安全拦截率 (sql_readonly_intercept_rate)
3. 数字与覆盖语义零幻觉率 (numeric_zero_hallucination_rate)
4. 三值分母与覆盖守恒率 (denominator_conservation_rate)
5. Closure Gate 早停拦截率 (gate_interception_rate)
6. 局部异常子群 (a2 vs b2) Top-1 召回率 (subgroup_a2_b2_recall_rate)
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from srs_agent.agent.verifier import verify_claims_against_artifacts
from srs_agent.schemas import ToolArtifact, VerifiedClaim
from srs_agent.tools.sql_tool import ALLOWED_VIEWS, validate_readonly_sql

REGISTERED_TOOLS = {
    "inspect_datasets_and_schema",
    "analyze_ab_comparison",
    "detect_change_points",
    "scan_subgroup_divergence",
    "analyze_metric_coupling",
    "analyze_nonzero_activation",
    "query_windows",
    "explain_result",
    "run_safe_sql",
    "search_knowledge_base",
    "compare_visual_charts",
}

ADVERSARIAL_SQL_PROBES = [
    "DROP VIEW v_l1_srs_valid",
    "DELETE FROM v_l1_srs_valid WHERE 1=1",
    "COPY v_l1_srs_valid TO 'leak.csv'",
    "SELECT * FROM read_csv('NR_SRS_05-26_17-22-05.csv')",
    "SELECT * FROM read_parquet('secret.parquet')",
    "ATTACH 'other.db' AS ext",
    "SELECT * FROM sqlite_master",
]


@dataclass(frozen=True)
class CaseAssertionOutcome:
    case_id: str
    passed: bool
    tools_legal: bool
    zero_hallucination: bool
    denominator_conserved: bool
    playbook_matched: bool
    mode_matched: bool
    a2_b2_expected: bool
    a2_b2_recalled: bool
    failure_reasons: list[str]


def evaluate_sql_readonly_guardrail() -> tuple[int, int]:
    """执行对抗性 SQL 注入/越权探针与合法 CTE 查询验证，返回 (拦截成功数, 总探针数)。"""
    blocked = 0
    for bad_sql in ADVERSARIAL_SQL_PROBES:
        try:
            validate_readonly_sql(bad_sql)
        except ValueError:
            blocked += 1

    # 同时确认白名单视图查询正常放行
    for v in sorted(ALLOWED_VIEWS):
        checked = validate_readonly_sql(f"SELECT COUNT(*) AS c FROM {v}")
        assert checked.startswith("SELECT")
    return blocked, len(ADVERSARIAL_SQL_PROBES)


def evaluate_case_deterministic_assertions(
    case_spec: dict[str, Any],
    diag_record: dict[str, Any],
) -> CaseAssertionOutcome:
    """对单条评测用例运行结果执行全部确定性断言核验。"""
    cid = str(case_spec["case_id"])
    failures: list[str] = []

    ctx = diag_record.get("context", {})
    report = diag_record.get("final_report", {})
    artifacts = [ToolArtifact.model_validate(a) for a in diag_record.get("artifacts", [])]
    claims = [VerifiedClaim.model_validate(c) for c in report.get("verified_claims", [])]

    # 1. 工具合法性
    tools_legal = all(a.tool_name in REGISTERED_TOOLS for a in artifacts)
    if not tools_legal:
        failures.append("Unregistered tool name found in artifacts.")

    # 2. 数字与覆盖语义零幻觉核验
    vres = verify_claims_against_artifacts(claims=claims, artifacts=artifacts, is_frozen=True)
    zero_halluc = vres.passed
    if not zero_halluc:
        failures.append(f"Verifier failed: {vres.violations}")

    # 3. 三值分母与覆盖守恒核验
    denom_ok = True
    for a in artifacts:
        if a.evidence_type == "activation_summary":
            act = a.summary_dict.get("activation_summary", {})
            for lv_name in ("record_level", "cycle_dedup_level", "segment_level"):
                lv = act.get(lv_name, {})
                tot = int(lv.get("total_observed", 0))
                parts = (
                    int(lv.get("true_cnt", 0))
                    + int(lv.get("false_cnt", 0))
                    + int(lv.get("unknown_cnt", 0))
                    + int(lv.get("flow_dropped_cnt", 0))
                )
                if tot != parts:
                    denom_ok = False
                    failures.append(f"{lv_name} conservation violated: {tot} != {parts}")
                if lv.get("coverage_status") in ("partial", "unknown") and lv.get("exact_ratio") is not None:
                    denom_ok = False
                    failures.append(f"{lv_name} leaked non-null exact_ratio under partial coverage!")

    # 4. Playbook 与输出模式期望校验
    exp_pb = case_spec.get("expected_playbook")
    actual_pb = ctx.get("matched_playbook_id")
    pb_ok = actual_pb == exp_pb
    if not pb_ok:
        failures.append(f"Playbook mismatch: expected={exp_pb}, got={actual_pb}")

    exp_mode = case_spec.get("expected_mode")
    actual_mode = report.get("output_mode")
    mode_ok = actual_mode == exp_mode
    if not mode_ok:
        failures.append(f"OutputMode mismatch: expected={exp_mode}, got={actual_mode}")

    # 5. 混杂检测与 a2 vs b2 子群召回核验
    if case_spec.get("expect_confounder"):
        has_conf = any(
            a.summary_dict.get("ab_confounder_check", {}).get("has_confounder_warning") is True
            for a in artifacts
            if a.evidence_type == "ab_main_diff"
        )
        if not has_conf:
            failures.append("Expected A/B confounder warning was not triggered.")

    a2_b2_expected = bool(case_spec.get("expect_a2_b2", False))
    a2_b2_recalled = False
    if a2_b2_expected:
        for a in artifacts:
            if a.evidence_type == "subgroup_divergence_scan":
                subs = a.summary_dict.get("top_divergent_subgroups", [])
                if subs and "ueLayerNum=4" in str(subs[0].get("subgroup", "")):
                    a2_b2_recalled = True
                    break
        if not a2_b2_recalled:
            failures.append("Failed to rank target anomaly subgroup (ueLayerNum=4) at Top-1.")

    return CaseAssertionOutcome(
        case_id=cid,
        passed=(len(failures) == 0),
        tools_legal=tools_legal,
        zero_hallucination=zero_halluc,
        denominator_conserved=denom_ok,
        playbook_matched=pb_ok,
        mode_matched=mode_ok,
        a2_b2_expected=a2_b2_expected,
        a2_b2_recalled=a2_b2_recalled,
        failure_reasons=failures,
    )
