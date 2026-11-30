"""声明式 Playbook YAML 加载、问题意图匹配与初始 Goal Ledger 生成模块。"""

from __future__ import annotations

import re
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, ConfigDict, Field

from srs_agent.config import get_settings
from srs_agent.schemas import GoalItem, GrainType, RunMount


class ConditionalEvidenceRule(BaseModel):
    model_config = ConfigDict(frozen=True)

    condition: str
    require: str
    reason: str = ""


class PlaybookGoalTemplate(BaseModel):
    model_config = ConfigDict(frozen=True)

    goal_id: str
    description: str
    required_evidence_types: list[str] = Field(default_factory=list)


class PlaybookSpec(BaseModel):
    model_config = ConfigDict(frozen=True)

    playbook_id: str
    name: str
    description: str = ""
    primary_grain: GrainType = "record"
    trigger_keywords: list[str] = Field(default_factory=list)
    default_goals: list[PlaybookGoalTemplate] = Field(default_factory=list)
    required_evidence: list[str] = Field(default_factory=list)
    conditional_evidence: list[ConditionalEvidenceRule] = Field(default_factory=list)

    def instantiate_goals(self) -> list[GoalItem]:
        return [
            GoalItem(
                goal_id=g.goal_id,
                description=g.description,
                required_evidence_types=list(g.required_evidence_types),
                status="PENDING",
            )
            for g in self.default_goals
        ]


@lru_cache(maxsize=4)
def load_all_playbooks(knowledge_dir: str | None = None) -> dict[str, PlaybookSpec]:
    kdir = Path(knowledge_dir) if knowledge_dir else get_settings().resolved_knowledge_dir()
    pb_dir = kdir / "playbooks"
    result: dict[str, PlaybookSpec] = {}
    if not pb_dir.exists():
        return result

    for ypath in sorted(pb_dir.glob("*.yaml")):
        with ypath.open("r", encoding="utf-8") as fh:
            raw = yaml.safe_load(fh)
        if isinstance(raw, dict) and "playbook_id" in raw:
            spec = PlaybookSpec(**raw)
            result[spec.playbook_id] = spec
    return result


def match_playbook_for_question(
    question: str,
    runs: list[RunMount],
    playbooks: dict[str, PlaybookSpec] | None = None,
) -> PlaybookSpec | None:
    """结合挂载轮次特征（如是否存在 A/B 对照组）与问题关键词检索最匹配的诊断剧本；未知问题返回 None 走探索模式。"""
    pbs = playbooks if playbooks is not None else load_all_playbooks()
    if not pbs:
        return None

    # 剥离问句内嵌的盘符路径（如 D:/Data_Tmp），避免路径名中的字母子串干扰意图关键词打分
    q_clean = re.sub(r"[A-Za-z]:[\\/][^\s，。；！？,;!?\r\n]*", " ", question)
    q_low = q_clean.lower()
    arms = {r.arm for r in runs}
    has_ab_arms = ("A" in arms and "B" in arms)

    scores: dict[str, float] = {}
    for pid, spec in pbs.items():
        sc = 0.0
        for kw in spec.trigger_keywords:
            kw_low = kw.lower()
            if len(kw_low) <= 2 and kw_low.isascii():
                if re.search(rf"\b{re.escape(kw_low)}\b", q_low):
                    sc += 2.0
            elif kw_low in q_low:
                sc += 2.0
        if pid == "ab_comparison" and has_ab_arms:
            sc += 3.5
        # 若问句提到切换前后、突变跳变或单指标时序变化趋势，优先命中 change_point 剧本
        if pid == "change_point" and any(
            x in q_low
            for x in ("切换", "突变", "跳变", "局部异常", "时间中的变化", "随时间变化", "变化趋势", "时序变化")
        ):
            sc += 1.5
        if sc > 0:
            scores[pid] = sc

    if not scores:
        return None

    best_id = max(scores.items(), key=lambda kv: (kv[1], kv[0]))[0]
    return pbs[best_id] if scores[best_id] >= 2.0 else None


def build_exploratory_goals(question: str) -> list[GoalItem]:
    """未知长尾问题探索模式下的默认目标账本。"""
    return [
        GoalItem(
            goal_id="goal_explore_schema",
            description="盘点当前挂载数据集覆盖完整性与候选相关字段",
            required_evidence_types=["schema_overview"],
        ),
        GoalItem(
            goal_id="goal_explore_evidence",
            description=f"围绕问题「{question[:60]}」采集核验数据事实证据",
            required_evidence_types=[],
        ),
    ]


def collect_available_evidence_tags(artifacts_dicts_or_models: list[Any]) -> set[str]:
    """提取已产出的全部顶层 evidence_type 及复合产物内嵌子证据标签。"""
    tags: set[str] = set()
    for art in artifacts_dicts_or_models:
        ev = getattr(art, "evidence_type", None) or art.get("evidence_type")
        sdict = getattr(art, "summary_dict", None) or art.get("summary_dict", {})
        if ev:
            tags.add(str(ev))
        if isinstance(sdict, dict):
            for sub_key in (
                "ab_main_diff",
                "ab_confounder_check",
                "ab_stratified_diff",
                "activation_summary",
            ):
                if sub_key in sdict:
                    tags.add(sub_key)
            off_bd = sdict.get("off_group_breakdown")
            if isinstance(off_bd, dict) and (
                off_bd.get("breakdown_mode") is not None
                or off_bd.get("feature_rules_applied") is not None
                or off_bd.get("total_false_records", 0) == 0
                or len(off_bd.get("reasons", [])) > 0
            ):
                tags.add("off_group_breakdown")
    return tags
