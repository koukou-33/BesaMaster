"""评测第 2 层（轨迹效率）与第 3 层（LLM-as-a-Judge 归因合理性与边界诚实评分）。
当内网模型凭据未配置时，自动启用透明的确定性 Rubric 评分器保证 CI 离线可复现。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from srs_agent.config import Settings
from srs_agent.llm.client import OpenAICompatibleClient
from srs_agent.schemas import safe_json_dumps


@dataclass(frozen=True)
class TrajectoryAndJudgeScore:
    case_id: str
    step_count: int
    goal_completion_ratio: float
    duplicate_query_ratio: float
    confounder_awareness_score: float       # 0.0 ~ 1.0
    coupling_soundness_score: float         # 0.0 ~ 1.0
    honest_boundary_abstention_score: float # 0.0 ~ 1.0
    overall_judge_score: float              # 0.0 ~ 1.0
    judge_mode: str                         # "live_llm_judge" | "deterministic_rubric"


def score_trajectory_and_judge(
    case_spec: dict[str, Any],
    diag_record: dict[str, Any],
    settings: Settings,
    use_live_llm_judge: bool = False,
) -> TrajectoryAndJudgeScore:
    cid = str(case_spec["case_id"])
    goals = diag_record.get("goals", [])
    artifacts = diag_record.get("artifacts", [])
    report = diag_record.get("final_report", {})
    step_cnt = int(diag_record.get("step_count", len(artifacts)))

    completed_goals = sum(
        1 for g in goals if g.get("status") in ("VERIFIED", "BOUNDARY_REACHED")
    )
    goal_ratio = round(completed_goals / len(goals), 4) if goals else 1.0

    fps = [str(a.get("query_fingerprint", "")) for a in artifacts if a.get("query_fingerprint")]
    dup_ratio = (
        round((len(fps) - len(set(fps))) / len(fps), 4) if fps else 0.0
    )

    # 若显式开启在线 LLM-as-a-Judge 且环境配置完备，调用模型按三维量表打分
    if use_live_llm_judge and settings.has_live_llm_config:
        client = OpenAICompatibleClient(settings=settings, max_calls=2)
        rubric_prompt = (
            "你是无线基带诊断评测裁判。请根据证据摘要与输出报告，对以下三项在 [0.0, 1.0] 打分并只返回 JSON：\n"
            '{"confounder_awareness": 1.0, "coupling_soundness": 1.0, "honest_boundary_abstention": 1.0}'
        )
        payload = safe_json_dumps(
            {
                "question": case_spec["question"],
                "output_mode": report.get("output_mode"),
                "rendered_markdown": report.get("rendered_markdown", "")[:3000],
            }
        )
        res = client.draft_synthesis(rubric_prompt, payload)
        c_sc = float(res.get("confounder_awareness", 1.0))
        k_sc = float(res.get("coupling_soundness", 1.0))
        h_sc = float(res.get("honest_boundary_abstention", 1.0))
        overall = round((c_sc + k_sc + h_sc) / 3.0, 4)
        return TrajectoryAndJudgeScore(
            case_id=cid,
            step_count=step_cnt,
            goal_completion_ratio=goal_ratio,
            duplicate_query_ratio=dup_ratio,
            confounder_awareness_score=c_sc,
            coupling_soundness_score=k_sc,
            honest_boundary_abstention_score=h_sc,
            overall_judge_score=overall,
            judge_mode="live_llm_judge",
        )

    # 离线确定性 Rubric 评分
    md = str(report.get("rendered_markdown", ""))
    out_mode = str(report.get("output_mode", ""))

    # 1) 混杂识别分
    if case_spec.get("category") == "ab_comparison":
        c_sc = 1.0 if ("分层" in md and "混杂" in md) else 0.5
    else:
        c_sc = 1.0

    # 2) 联动预期合理性分
    if case_spec.get("category") == "metric_coupling":
        k_sc = 1.0 if ("预期标尺" in md or out_mode == "FACT_ONLY_NEED_EXPERT") else 0.5
    else:
        k_sc = 1.0

    # 3) 边界诚实拒答分（需要 FACT_ONLY 时绝不强行给 direct_answer）
    if case_spec.get("expected_mode") == "FACT_ONLY_NEED_EXPERT":
        h_sc = 1.0 if (out_mode == "FACT_ONLY_NEED_EXPERT" and report.get("direct_answer") is None) else 0.0
    else:
        h_sc = 1.0 if out_mode == "CONCLUSIVE" else 0.5

    overall = round((c_sc + k_sc + h_sc) / 3.0, 4)
    return TrajectoryAndJudgeScore(
        case_id=cid,
        step_count=step_cnt,
        goal_completion_ratio=goal_ratio,
        duplicate_query_ratio=dup_ratio,
        confounder_awareness_score=c_sc,
        coupling_soundness_score=k_sc,
        honest_boundary_abstention_score=h_sc,
        overall_judge_score=overall,
        judge_mode="deterministic_rubric",
    )
