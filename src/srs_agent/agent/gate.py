"""纯 Python 确定性 Closure Gate 门卫引擎（0 LLM 消耗）。

四项刚性检查：
1. Goal 账本全覆盖（不得存在遗留 PENDING Goal）；
2. 所有标为 VERIFIED 的 Goal 必须绑定至少一个真实存在的 artifact_id；
3. 剧本轨道下必须满足 required_evidence 与触发的 conditional_evidence
   （如 A/B 缺混杂体检或子群扫描、突变/开关切换缺子群扫描、非零占比缺未生效拆解均直接驳回）；
4. 连续 2 轮无新 query_fingerprint 或达到预算上限时强制放行，并标记 NO_PROGRESS / BUDGET_EXHAUSTED。
"""

from __future__ import annotations

from dataclasses import dataclass, field

from srs_agent.knowledge.playbook import PlaybookSpec, collect_available_evidence_tags
from srs_agent.schemas import AnalysisContext, GoalItem, ToolArtifact


@dataclass(frozen=True)
class ClosureGateDecision:
    approved: bool
    stop_reason: str | None = None
    missing_evidence: list[str] = field(default_factory=list)
    rejection_feedback: str = ""
    force_fact_only: bool = False


def _evaluate_condition_triggered(
    condition_name: str,
    context: AnalysisContext,
    artifacts: list[ToolArtifact],
) -> bool:
    q_low = context.question.lower()
    if condition_name == "has_change_point_or_switch":
        if any(kw in q_low for kw in ("切换", "开关", "局部异常", "前后")):
            return True
        for art in artifacts:
            if (
                art.evidence_type == "changepoint_scan"
                and int(art.summary_dict.get("change_point_count", 0)) > 0
            ):
                return True
        return False

    if condition_name == "has_false_activation_records":
        for art in artifacts:
            if art.evidence_type == "activation_summary":
                act = art.summary_dict.get("activation_summary", {})
                rec_lv = act.get("record_level", {})
                if int(rec_lv.get("false_cnt", 0)) > 0:
                    return True
        return False

    return False


def evaluate_closure_gate(
    context: AnalysisContext,
    goals: list[GoalItem],
    artifacts: list[ToolArtifact],
    playbook: PlaybookSpec | None,
    step_count: int,
    duplicate_fp_streak: int = 0,
    budget_exhausted: bool = False,
) -> ClosureGateDecision:
    """对 finish_analysis 提交请求执行确定性规则核查。"""
    # 硬护栏 4：超预算或连续 2 轮重复指纹无进展时强制终止循环，不死循环卡死
    if budget_exhausted or step_count >= context.budget.max_steps:
        return ClosureGateDecision(
            approved=True,
            stop_reason="BUDGET_EXHAUSTED",
            force_fact_only=True,
        )
    if duplicate_fp_streak >= 2:
        return ClosureGateDecision(
            approved=True,
            stop_reason="NO_PROGRESS",
            force_fact_only=True,
        )

    valid_art_ids = {a.artifact_id for a in artifacts}
    reasons: list[str] = []
    missing_ev: list[str] = []

    # 检查 1：所有 Goal 必须脱离 PENDING 状态
    pending_goals = [g.goal_id for g in goals if g.status == "PENDING"]
    if pending_goals:
        reasons.append(f"Goals still PENDING without terminal status: {pending_goals}.")

    # 检查 2：标为 VERIFIED 的 Goal 必须绑定真实存在的 artifact_id
    for g in goals:
        if g.status == "VERIFIED":
            bound = [aid for aid in g.supporting_artifact_ids if aid in valid_art_ids]
            if not bound:
                reasons.append(
                    f"Goal '{g.goal_id}' is marked VERIFIED but has no valid supporting_artifact_ids."
                )

    # 检查 3：剧本轨道下校验 required_evidence 与 conditional_evidence
    present_tags = collect_available_evidence_tags(artifacts)
    if context.execution_mode == "PLAYBOOK" and playbook is not None:
        for req in playbook.required_evidence:
            if req not in present_tags:
                # 若对应 Goal 已明确标为 BOUNDARY_REACHED 且说明原因，允许进入 FACT_ONLY 降级放行
                all_bounded = any(g.status == "BOUNDARY_REACHED" for g in goals)
                if not all_bounded:
                    missing_ev.append(req)
                    reasons.append(f"Playbook '{playbook.playbook_id}' missing required evidence: '{req}'.")

        for cond in playbook.conditional_evidence:
            if (
                _evaluate_condition_triggered(cond.condition, context, artifacts)
                and cond.require not in present_tags
            ):
                missing_ev.append(cond.require)
                reasons.append(
                    f"Conditional rule '{cond.condition}' triggered: missing '{cond.require}'. {cond.reason}"
                )

    if reasons:
        return ClosureGateDecision(
            approved=False,
            missing_evidence=missing_ev,
            rejection_feedback=" | ".join(reasons),
        )

    # 判断最终放行模式：探索模式、存在 BOUNDARY_REACHED / UNRESOLVED 或违背物理预期时强制走 FACT_ONLY
    has_boundary = any(g.status in ("BOUNDARY_REACHED", "UNRESOLVED") for g in goals)
    has_principle_conflict = False
    for art in artifacts:
        yard = art.summary_dict.get("expectation_yardstick", {})
        if isinstance(yard, dict) and yard.get("recommend_code_agent_handoff") is True:
            has_principle_conflict = True
        off_bd = art.summary_dict.get("off_group_breakdown", {})
        if isinstance(off_bd, dict) and float(off_bd.get("residual_unexplained_ratio") or 0.0) >= 0.10:
            has_principle_conflict = True

    if context.execution_mode == "EXPLORATORY":
        return ClosureGateDecision(
            approved=True,
            stop_reason="EXPLORATORY_COMPLETED",
            force_fact_only=True,
        )

    if has_boundary or has_principle_conflict:
        return ClosureGateDecision(
            approved=True,
            stop_reason="BOUNDARY_REACHED",
            force_fact_only=True,
        )

    return ClosureGateDecision(
        approved=True,
        stop_reason="GOALS_VERIFIED",
        force_fact_only=False,
    )
