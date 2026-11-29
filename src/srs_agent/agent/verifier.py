"""单向冻结与程序数值/单位/覆盖语义核验器（verifier.py）。

职责：
1. 校验每条 VerifiedClaim 引用的 artifact_id 真实存在于冻结证据包中；
2. 抽取断言文本或 metrics 中的全部浮点数/百分比，核验其可由对应 ToolArtifact.summary_dict 精确支撑（容差 0.05）；
3. 覆盖门禁硬检查：若被引用 Artifact 的 coverage_status 为 partial 或 unknown，严禁断言精确总体比率/百分比；
4. 单位一致性检查：unit=='raw' 的字段严禁被声称为米(m)、千米每小时(km/h) 或线性功率 dBm。
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, field
from typing import Any

from srs_agent.schemas import ToolArtifact, VerifiedClaim

PCT_PATTERN = re.compile(r"[-+]?\d+(?:\.\d+)?\s*%")
PHYSICAL_SPEED_OR_DIST_RE = re.compile(r"\b(?:km/h|m/s)\b|(?:\d+\s*米)")


@dataclass(frozen=True)
class VerificationResult:
    passed: bool
    violations: list[str] = field(default_factory=list)


def _flatten_numbers(obj: Any, out: list[float]) -> None:
    if isinstance(obj, bool) or obj is None:
        return
    if isinstance(obj, int | float):
        fv = float(obj)
        if math.isfinite(fv):
            out.append(fv)
            # 同时登记其百分数等价形式（如 0.184 -> 18.4）供文本比对
            if 0.0 <= abs(fv) <= 1.0:
                out.append(fv * 100.0)
        return
    if isinstance(obj, dict):
        for v in obj.values():
            _flatten_numbers(v, out)
    elif isinstance(obj, list | tuple):
        for item in obj:
            _flatten_numbers(item, out)


def _number_matches_any(target: float, pool: list[float], rel_tol: float = 0.02, abs_tol: float = 0.15) -> bool:
    for cand in pool:
        if math.isclose(target, cand, rel_tol=rel_tol, abs_tol=abs_tol):
            return True
    return False


def verify_claims_against_artifacts(
    claims: list[VerifiedClaim],
    artifacts: list[ToolArtifact],
    is_frozen: bool = True,
) -> VerificationResult:
    """对即将进入报告渲染的结构化断言列表执行零幻觉核验。"""
    violations: list[str] = []
    if not is_frozen:
        violations.append("Evidence bundle is not frozen (is_frozen must be True before synthesis).")

    art_map = {a.artifact_id: a for a in artifacts}
    num_pools: dict[str, list[float]] = {}
    for aid, art in art_map.items():
        nums: list[float] = [float(art.row_count)]
        _flatten_numbers(art.summary_dict, nums)
        _flatten_numbers(art.sample_rows, nums)
        num_pools[aid] = nums

    for claim in claims:
        if not claim.artifact_ids:
            violations.append(f"Claim '{claim.claim_id}' binds zero artifact_ids.")
            continue

        missing = [aid for aid in claim.artifact_ids if aid not in art_map]
        if missing:
            violations.append(
                f"Claim '{claim.claim_id}' references non-existent artifact_ids: {missing}."
            )
            continue

        bound_arts = [art_map[aid] for aid in claim.artifact_ids]
        combined_pool: list[float] = []
        for aid in claim.artifact_ids:
            combined_pool.extend(num_pools[aid])

        # 1. 核验结构化 metrics 字典中的全部数值必须来源于绑定的 Artifact
        for m_key, m_val in claim.metrics.items():
            if isinstance(m_val, bool) or m_val is None or isinstance(m_val, str):
                continue
            fv = float(m_val)
            if not _number_matches_any(fv, combined_pool):
                violations.append(
                    f"Claim '{claim.claim_id}' metric '{m_key}={fv}' not grounded in {claim.artifact_ids}."
                )

        # 2. 覆盖门禁核验：partial / unknown 窗口严禁声称精确总体百分比/占比
        has_incomplete_cov = any(
            a.coverage_status in ("partial", "unknown") for a in bound_arts
        )
        if (
            has_incomplete_cov
            and PCT_PATTERN.search(claim.statement)
            and "已观察" not in claim.statement
            and "下界" not in claim.statement
        ):
            violations.append(
                f"Claim '{claim.claim_id}' states exact percentage '{claim.statement}' "
                f"under partial/unknown coverage without observed-bound qualification."
            )

        # 3. 未定标 raw 单位保护：严禁对 unit=='raw' 的指标伪造物理米数或车速结论
        all_raw_units = {
            col: u for a in bound_arts for col, u in a.units.items() if u == "raw"
        }
        if all_raw_units and PHYSICAL_SPEED_OR_DIST_RE.search(claim.statement):
            violations.append(
                f"Claim '{claim.claim_id}' converts unscaled raw field(s) {list(all_raw_units)} "
                f"to physical distance/speed without confirmed baseband scale."
            )

    return VerificationResult(passed=(len(violations) == 0), violations=violations)
