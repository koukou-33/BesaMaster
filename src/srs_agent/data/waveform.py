"""折线 6 维正交波形形态特征提取、变点扫描与两组差异综合效应量打分模块。"""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass

import numpy as np
from scipy import stats

from srs_agent.data.metrics import compute_linear_power_mean_dbm
from srs_agent.knowledge.catalog import FieldSpec
from srs_agent.schemas import WaveformFeatures


def _bimodality_coefficient(x: np.ndarray) -> float | None:
    """Sarle 双峰系数 BC = (skewness^2 + 1) / (kurtosis_excess + 3 * (n-1)^2 / ((n-2)*(n-3)))。
    BC > 0.555 常提示双峰或上下分层跳变。
    """
    n = x.size
    if n < 6:
        return None
    std = float(np.std(x, ddof=1))
    if std < 1e-12:
        return 0.0
    skew = float(stats.skew(x, bias=False))
    kurt_excess = float(stats.kurtosis(x, fisher=True, bias=False))
    denom = kurt_excess + (3.0 * ((n - 1) ** 2)) / ((n - 2) * (n - 3))
    if denom <= 1e-12:
        return None
    bc = (skew * skew + 1.0) / denom
    return round(float(max(0.0, min(1.0, bc))), 4)


def extract_waveform_features(
    radio_slots: Sequence[int] | np.ndarray,
    values: Sequence[float | None] | np.ndarray,
    field_spec: FieldSpec | None = None,
    flow_break_cnt: int = 0,
    slots_per_sec: float = 2000.0,
) -> WaveformFeatures:
    """一次性计算单条序列或分段的 6 维正交波形特征（< 200 tokens JSON）。"""
    s_arr = np.asarray(radio_slots, dtype=np.float64)
    v_arr = np.array(
        [float(v) if v is not None else np.nan for v in values],
        dtype=np.float64,
    )

    total_len = int(v_arr.size)
    valid_mask = np.isfinite(v_arr) & np.isfinite(s_arr)
    s_valid = s_arr[valid_mask]
    v_valid = v_arr[valid_mask]
    n = int(v_valid.size)

    if n == 0:
        return WaveformFeatures(
            sample_count=0,
            missing_gap_ratio=1.0 if total_len > 0 else 0.0,
            flow_break_cnt=flow_break_cnt,
        )

    # 按时间排序保证差分与回归稳定
    order = np.argsort(s_valid, kind="mergesort")
    s_sorted = s_valid[order]
    v_sorted = v_valid[order]

    # 1. 整体水平维
    mean_v = float(np.mean(v_sorted))
    median_v = float(np.median(v_sorted))
    std_v = float(np.std(v_sorted, ddof=1)) if n > 1 else 0.0
    allow_lin = bool(field_spec and field_spec.unit == "dBm" and field_spec.linear_power_mean)
    lin_mean = compute_linear_power_mean_dbm(v_sorted) if allow_lin else None

    # 2. 尖峰毛刺维（使用鲁棒 MAD 判定孤立尖峰/掉坑）
    p05, p25, p75, p90, p95, p99 = np.percentile(v_sorted, [5, 25, 75, 90, 95, 99])
    mad = float(np.median(np.abs(v_sorted - median_v)))
    robust_sigma = 1.4826 * mad if mad > 1e-9 else std_v
    if robust_sigma > 1e-9 and n >= 5:
        spikes = np.abs(v_sorted - median_v) > (3.5 * robust_sigma)
        spike_cnt = int(np.sum(spikes))
        spike_ratio = round(spike_cnt / n, 4)
    else:
        spike_cnt = 0
        spike_ratio = 0.0

    # 3. 趋势漂移维（段内按秒回归斜率）
    t_sec = (s_sorted - s_sorted[0]) / slots_per_sec
    slope_per_sec: float | None = None
    r_sq: float | None = None
    if n >= 3 and float(np.ptp(t_sec)) > 1e-6:
        if std_v < 1e-12:
            slope_per_sec = 0.0
            r_sq = 0.0
        else:
            reg = stats.linregress(t_sec, v_sorted)
            slope_per_sec = round(float(reg.slope), 5)
            r_sq = round(float(reg.rvalue**2), 4) if math.isfinite(reg.rvalue) else 0.0

    # 4. 振荡锯齿维（一阶差分绝对值均值、大跳变率与符号翻转乒乓率）
    mean_abs_diff: float | None = None
    high_jump_ratio = 0.0
    sign_flip_ratio = 0.0
    if n >= 2:
        diffs = np.diff(v_sorted)
        abs_diffs = np.abs(diffs)
        mean_abs_diff = round(float(np.mean(abs_diffs)), 4)
        jump_thd = max(2.0 * robust_sigma, 1e-6) if robust_sigma > 1e-9 else 1.0
        high_jump_ratio = round(float(np.mean(abs_diffs > jump_thd)), 4)
        if diffs.size >= 2:
            signs = np.sign(diffs)
            flips = (signs[1:] * signs[:-1]) < 0
            sign_flip_ratio = round(float(np.mean(flips)), 4)

    # 5. 上下分层维
    iqr_val = round(float(p75 - p25), 4)
    bc_val = _bimodality_coefficient(v_sorted)

    # 6. 连续与通断维
    null_ratio = (total_len - n) / total_len if total_len > 0 else 0.0
    gap_ratio = null_ratio
    if n >= 3:
        slot_steps = np.diff(s_sorted)
        pos_steps = slot_steps[slot_steps > 0]
        if pos_steps.size >= 2:
            med_step = float(np.median(pos_steps))
            if med_step > 0:
                large_gaps = int(np.sum(slot_steps > (3.0 * med_step)))
                gap_ratio = max(null_ratio, large_gaps / max(1, slot_steps.size))

    unique_vals = np.unique(v_sorted)
    state_flips = 0
    if unique_vals.size <= 8 and n >= 2:
        state_flips = int(np.sum(np.diff(v_sorted) != 0))

    return WaveformFeatures(
        mean=round(mean_v, 4),
        linear_power_mean_dbm=lin_mean,
        median=round(median_v, 4),
        std=round(std_v, 4),
        min_val=round(float(v_sorted.min()), 4),
        max_val=round(float(v_sorted.max()), 4),
        p05=round(float(p05), 4),
        p25=round(float(p25), 4),
        p75=round(float(p75), 4),
        p90=round(float(p90), 4),
        p95=round(float(p95), 4),
        p99=round(float(p99), 4),
        spike_count=spike_cnt,
        spike_ratio=spike_ratio,
        slope_per_sec=slope_per_sec,
        r_squared=r_sq,
        mean_abs_diff=mean_abs_diff,
        high_jump_ratio=high_jump_ratio,
        sign_flip_ratio=sign_flip_ratio,
        iqr=iqr_val,
        bimodality_coeff=bc_val,
        sample_count=n,
        missing_gap_ratio=round(float(gap_ratio), 4),
        flow_break_cnt=int(flow_break_cnt),
        state_flip_cnt=state_flips,
    )


def compute_waveform_divergence_score(
    feat_a: WaveformFeatures,
    feat_b: WaveformFeatures,
) -> float:
    """综合对比两组 6 维波形特征（兼顾均值偏移、P99 尖峰恶化与一阶差分抖动跳变），用于排定显著异常子群。"""
    if feat_a.sample_count == 0 or feat_b.sample_count == 0:
        return 0.0

    # 合并标准差下限保护（防常量序列除零并保持实际物理量级敏感性）
    s_a = feat_a.std or 0.0
    s_b = feat_b.std or 0.0
    pooled_std = max(math.sqrt((s_a * s_a + s_b * s_b) / 2.0), 1.0)

    mean_a = (
        feat_a.linear_power_mean_dbm
        if feat_a.linear_power_mean_dbm is not None
        else (feat_a.mean or 0.0)
    )
    mean_b = (
        feat_b.linear_power_mean_dbm
        if feat_b.linear_power_mean_dbm is not None
        else (feat_b.mean or 0.0)
    )
    smd_level = abs(mean_b - mean_a) / pooled_std

    p99_shift = abs((feat_b.p99 or 0.0) - (feat_a.p99 or 0.0)) / pooled_std
    p05_shift = abs((feat_b.p05 or 0.0) - (feat_a.p05 or 0.0)) / pooled_std
    tail_score = max(p99_shift, p05_shift)

    jit_a = feat_a.mean_abs_diff or 0.0
    jit_b = feat_b.mean_abs_diff or 0.0
    jitter_shift = abs(jit_b - jit_a) / max(pooled_std, 0.5)

    iqr_shift = abs((feat_b.iqr or 0.0) - (feat_a.iqr or 0.0)) / pooled_std

    score = 0.45 * smd_level + 0.25 * tail_score + 0.20 * jitter_shift + 0.10 * iqr_shift
    return round(float(score), 4)


@dataclass(frozen=True)
class ChangePointCandidate:
    """单条曲线上的显著突变点候选。"""

    split_index: int
    change_slot: int
    before_start_slot: int
    after_end_slot: int
    delta_mean: float
    z_score: float
    kind: str  # "step_shift" | "variance_or_jitter_burst"


def detect_series_change_points(
    radio_slots: np.ndarray,
    values: np.ndarray,
    min_segment_points: int = 8,
    min_z_score: float = 2.5,
    max_candidates: int = 3,
) -> list[ChangePointCandidate]:
    """确定性双窗口/二元分割扫描单条序列中的显著阶跃或抖动突变点。"""
    valid = np.isfinite(values) & np.isfinite(radio_slots)
    s = radio_slots[valid].astype(np.int64)
    v = values[valid].astype(np.float64)
    n = int(v.size)
    if n < 2 * min_segment_points:
        return []

    order = np.argsort(s, kind="mergesort")
    s = s[order]
    v = v[order]

    # 若为二值/小整数枚举开关列（如 0/1 开关或 1/2/4 流数），直接定位精确状态跳变点
    uniq = np.unique(v)
    if 2 <= uniq.size <= 4 and float(np.ptp(uniq)) <= 4.0 and float(np.min(uniq)) >= 0.0:
        flips = np.where(np.diff(v) != 0)[0] + 1
        cands: list[ChangePointCandidate] = []
        for idx in flips[:max_candidates]:
            left_m = float(np.mean(v[:idx]))
            right_m = float(np.mean(v[idx:]))
            cands.append(
                ChangePointCandidate(
                    split_index=int(idx),
                    change_slot=int(s[idx]),
                    before_start_slot=int(s[0]),
                    after_end_slot=int(s[-1]) + 1,
                    delta_mean=round(right_m - left_m, 4),
                    z_score=10.0,
                    kind="state_switch",
                )
            )
        return cands

    # 连续指标：累积和 O(N) 扫描最大化标准化均值差 + 局部滑动窗校验
    csum = np.concatenate([[0.0], np.cumsum(v)])
    csum2 = np.concatenate([[0.0], np.cumsum(v * v)])

    best_scores = np.zeros(n, dtype=np.float64)
    deltas = np.zeros(n, dtype=np.float64)
    w = min(max(min_segment_points, n // 6), 200)

    for k in range(min_segment_points, n - min_segment_points + 1):
        l0 = max(0, k - w)
        r1 = min(n, k + w)
        nl = k - l0
        nr = r1 - k
        if nl < min_segment_points or nr < min_segment_points:
            continue
        ml = (csum[k] - csum[l0]) / nl
        mr = (csum[r1] - csum[k]) / nr
        vl = max(0.0, (csum2[k] - csum2[l0]) / nl - ml * ml)
        vr = max(0.0, (csum2[r1] - csum2[k]) / nr - mr * mr)
        pooled = math.sqrt((vl + vr) / 2.0 + 1e-6)
        z = abs(mr - ml) / max(pooled, 0.25)

        # 同时检测均值平稳但一阶差分抖动剧增的场景
        if k - l0 >= 4 and r1 - k >= 4:
            jl = float(np.mean(np.abs(np.diff(v[l0:k]))))
            jr = float(np.mean(np.abs(np.diff(v[k:r1]))))
            jz = abs(jr - jl) / max(min(jl, jr), 0.25)
        else:
            jz = 0.0

        score = max(z, 0.75 * jz)
        best_scores[k] = score
        deltas[k] = mr - ml

    chosen: list[ChangePointCandidate] = []
    suppressed = np.zeros(n, dtype=bool)
    for _ in range(max_candidates):
        masked = np.where(suppressed, 0.0, best_scores)
        k_best = int(np.argmax(masked))
        if masked[k_best] < min_z_score:
            break
        kind = (
            "step_shift"
            if abs(deltas[k_best]) >= 0.5
            else "variance_or_jitter_burst"
        )
        chosen.append(
            ChangePointCandidate(
                split_index=k_best,
                change_slot=int(s[k_best]),
                before_start_slot=int(s[max(0, k_best - w)]),
                after_end_slot=int(s[min(n - 1, k_best + w - 1)]) + 1,
                delta_mean=round(float(deltas[k_best]), 4),
                z_score=round(float(masked[k_best]), 4),
                kind=kind,
            )
        )
        lo = max(0, k_best - w)
        hi = min(n, k_best + w)
        suppressed[lo:hi] = True

    chosen.sort(key=lambda c: c.change_slot)
    return chosen
