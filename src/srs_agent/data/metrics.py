"""无线统计口径模块：dBm 线性功率均值、分位数、三值逻辑、覆盖门禁与 data_level 多级去重聚合。"""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np

from srs_agent.knowledge.catalog import FieldSpec
from srs_agent.schemas import CoverageStatus


def compute_linear_power_mean_dbm(values_dbm: np.ndarray) -> float | None:
    """数值稳定地计算 10 * log10(mean(10^(x / 10)))（log-sum-exp 防上下溢）。"""
    clean = values_dbm[np.isfinite(values_dbm)]
    if clean.size == 0:
        return None
    # 10^(x/10) = exp(x * ln(10) / 10)
    ln10_div10 = math.log(10.0) / 10.0
    scaled = clean * ln10_div10
    m = float(np.max(scaled))
    mean_exp = float(np.mean(np.exp(scaled - m)))
    res = (m + math.log(mean_exp)) / ln10_div10
    return float(round(res, 4))


def summarize_metric_array(
    values: Sequence[float | int | None] | np.ndarray,
    field_spec: FieldSpec | None = None,
) -> dict[str, Any]:
    """输出算术均值、线性功率均值（仅当 unit=='dBm' 且 linear_power_mean=True）与标准分位数。"""
    if isinstance(values, np.ndarray):
        arr = values.astype(np.float64, copy=False)
    else:
        arr = np.array(
            [float(v) if v is not None else np.nan for v in values],
            dtype=np.float64,
        )
    finite = arr[np.isfinite(arr)]
    n = int(finite.size)
    null_cnt = int(arr.size - n)
    unit = field_spec.unit if field_spec else "raw"
    allow_lin = bool(field_spec and field_spec.unit == "dBm" and field_spec.linear_power_mean)

    if n == 0:
        return {
            "count": 0,
            "null_count": null_cnt,
            "unit": unit,
            "mean": None,
            "linear_power_mean_dbm": None,
            "std": None,
            "min": None,
            "p05": None,
            "p50": None,
            "p90": None,
            "p95": None,
            "p99": None,
            "max": None,
        }

    q05, q50, q90, q95, q99 = np.percentile(finite, [5, 50, 90, 95, 99])
    lin_mean = compute_linear_power_mean_dbm(finite) if allow_lin else None
    std_val = float(np.std(finite, ddof=1)) if n > 1 else 0.0

    return {
        "count": n,
        "null_count": null_cnt,
        "unit": unit,
        "mean": round(float(np.mean(finite)), 4),
        "linear_power_mean_dbm": lin_mean,
        "std": round(std_val, 4),
        "min": round(float(np.min(finite)), 4),
        "p05": round(float(q05), 4),
        "p50": round(float(q50), 4),
        "p90": round(float(q90), 4),
        "p95": round(float(q95), 4),
        "p99": round(float(q99), 4),
        "max": round(float(np.max(finite)), 4),
    }


@dataclass(frozen=True)
class TriStateRatioResult:
    """严格遵循三值逻辑（TRUE / FALSE / UNKNOWN）、分母守恒与覆盖门禁的比率统计结果。"""

    total_observed: int
    true_cnt: int
    false_cnt: int
    unknown_cnt: int
    flow_dropped_cnt: int
    coverage_status: CoverageStatus
    exact_ratio: float | None
    known_denominator_ratio: float | None
    observed_lower_bound_cnt: int

    def to_dict(self) -> dict[str, Any]:
        # 硬性守恒断言
        assert (
            self.total_observed
            == self.true_cnt + self.false_cnt + self.unknown_cnt + self.flow_dropped_cnt
        ), "Tri-state denominator conservation violated!"
        return {
            "total_observed": self.total_observed,
            "true_cnt": self.true_cnt,
            "false_cnt": self.false_cnt,
            "unknown_cnt": self.unknown_cnt,
            "flow_dropped_cnt": self.flow_dropped_cnt,
            "known_cnt": self.true_cnt + self.false_cnt,
            "coverage_status": self.coverage_status,
            "exact_ratio": self.exact_ratio,
            "known_denominator_ratio": self.known_denominator_ratio,
            "observed_lower_bound_cnt": self.observed_lower_bound_cnt,
        }


def compute_tristate_ratio(
    states: Sequence[bool | None],
    flow_dropped_cnt: int = 0,
    coverage_status: CoverageStatus = "complete",
) -> TriStateRatioResult:
    """计算三值逻辑占比：
    - 仅当 coverage_status in ('complete', 'assumed_complete') 且 unknown_cnt == 0 且分母 > 0 时返回 exact_ratio；
      当无事件（true_cnt == 0）但完整覆盖且无未知时返回真 0.0。
    - partial / unknown 覆盖下，exact_ratio 强制返回 None（SQL NULL），同时提供 known_denominator_ratio 与已观察下界。
    """
    t_cnt = 0
    f_cnt = 0
    u_cnt = 0
    for st in states:
        if st is True:
            t_cnt += 1
        elif st is False:
            f_cnt += 1
        else:
            u_cnt += 1

    known = t_cnt + f_cnt
    total_obs = known + u_cnt + int(flow_dropped_cnt)
    known_ratio = round(t_cnt / known, 6) if known > 0 else None

    effective_cov: CoverageStatus = (
        "partial" if flow_dropped_cnt > 0 and coverage_status == "complete" else coverage_status
    )
    if effective_cov in ("complete", "assumed_complete") and u_cnt == 0 and known > 0:
        exact: float | None = round(t_cnt / known, 6)
    else:
        exact = None

    return TriStateRatioResult(
        total_observed=total_obs,
        true_cnt=t_cnt,
        false_cnt=f_cnt,
        unknown_cnt=u_cnt,
        flow_dropped_cnt=int(flow_dropped_cnt),
        coverage_status=effective_cov,
        exact_ratio=exact,
        known_denominator_ratio=known_ratio,
        observed_lower_bound_cnt=t_cnt,
    )


def aggregate_multilevel_activation(
    states: Sequence[bool | None],
    segment_ids: Sequence[str | None],
    cycle_keys: Sequence[tuple[str, int] | None],
    flow_dropped_cnt: int = 0,
    coverage_status: CoverageStatus = "complete",
) -> dict[str, Any]:
    """同时输出条目级、轮发周期去重级（消除 1T4R vs 2T4R 资源数偏差）与连接段级三套口径。"""
    rec_res = compute_tristate_ratio(
        states=states,
        flow_dropped_cnt=flow_dropped_cnt,
        coverage_status=coverage_status,
    )

    # 轮发周期去重级：同一 (segment_id, cycle_bucket) 内任一资源 TRUE 计 TRUE，全 FALSE 计 FALSE，否则 UNKNOWN
    by_cycle: dict[tuple[str, int], list[bool | None]] = {}
    for st, ckey in zip(states, cycle_keys, strict=False):
        if ckey is not None:
            by_cycle.setdefault(ckey, []).append(st)
    cycle_states: list[bool | None] = []
    for slist in by_cycle.values():
        if any(x is True for x in slist):
            cycle_states.append(True)
        elif any(x is None for x in slist):
            cycle_states.append(None)
        else:
            cycle_states.append(False)
    cycle_res = compute_tristate_ratio(
        states=cycle_states,
        flow_dropped_cnt=0,
        coverage_status=rec_res.coverage_status,
    )

    # 连接段（会话）级：同一 segment_id 内：激活过 (any_active) 与 全程激活 (all_active)
    by_seg: dict[str, list[bool | None]] = {}
    for st, seg in zip(states, segment_ids, strict=False):
        if seg is not None:
            by_seg.setdefault(seg, []).append(st)
    seg_any_states: list[bool | None] = []
    for slist in by_seg.values():
        if any(x is True for x in slist):
            seg_any_states.append(True)
        elif all(x is False for x in slist):
            seg_any_states.append(False)
        else:
            seg_any_states.append(None)
    seg_res = compute_tristate_ratio(
        states=seg_any_states,
        flow_dropped_cnt=0,
        coverage_status=rec_res.coverage_status,
    )

    return {
        "record_level": rec_res.to_dict(),
        "cycle_dedup_level": cycle_res.to_dict(),
        "segment_level": seg_res.to_dict(),
    }
