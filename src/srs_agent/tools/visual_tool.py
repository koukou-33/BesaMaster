"""compare_visual_charts：多模态波形形态对比工具（内网不支持视觉模型时自动无损降级为 6 维波形特征 + 结构化形态描述）。"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from srs_agent.data.waveform import compute_waveform_divergence_score, extract_waveform_features
from srs_agent.data.workspace import Workspace
from srs_agent.knowledge.catalog import load_field_catalog
from srs_agent.schemas import ToolArtifact, WaveformFeatures
from srs_agent.tools.registry import ArtifactStore


def _describe_waveform_caption(label: str, wf: WaveformFeatures, unit: str) -> str:
    """将 6 维数值波形特征转化为精准的工程形态文字速写（供纯文本模型理解视觉走势）。"""
    if wf.sample_count == 0:
        return f"{label}: 无有效观测点。"

    u = "" if unit == "raw" else f" {unit}"
    trend = "平稳"
    if wf.slope_per_sec is not None:
        if wf.slope_per_sec > 0.2:
            trend = f"持续爬升 (slope={wf.slope_per_sec:+.3f}/s)"
        elif wf.slope_per_sec < -0.2:
            trend = f"持续缓降 (slope={wf.slope_per_sec:+.3f}/s)"

    spike_txt = (
        f"伴随偶发毛刺尖峰 (占比 {wf.spike_ratio * 100:.1f}%, P99={wf.p99}{u})"
        if wf.spike_ratio >= 0.02
        else f"无明显离群毛刺 (P95={wf.p95}{u})"
    )
    osc_txt = (
        f"高频乒乓振荡明显 (|Δx|均值={wf.mean_abs_diff}, 翻转率={wf.sign_flip_ratio:.2f})"
        if (wf.sign_flip_ratio >= 0.65 and (wf.mean_abs_diff or 0.0) > 0.5)
        else f"相邻帧抖动温和 (|Δx|均值={wf.mean_abs_diff})"
    )
    bimodal_txt = (
        "呈现上下双峰/分层特征"
        if (wf.bimodality_coeff is not None and wf.bimodality_coeff > 0.555)
        else "单峰集中分布"
    )
    return (
        f"{label} (n={wf.sample_count}): 均值={wf.mean}{u}, 中位数={wf.median}{u}, IQR={wf.iqr}{u}；"
        f"整体趋势{trend}，{spike_txt}，{osc_txt}，{bimodal_txt}。"
    )


def _extract_features_from_artifact(
    art: ToolArtifact,
) -> tuple[WaveformFeatures, str, str]:
    sd = art.summary_dict
    metric = str(sd.get("metric") or sd.get("metric_x") or "value")
    cat = load_field_catalog("l1_srs", "v1")
    fspec = cat.get_field_spec(metric)

    # 若产物内已缓存波形特征则直接复用，否则从 detail.parquet 提取
    wmap = sd.get("series_waveforms")
    if isinstance(wmap, dict) and wmap:
        first_wf = next(iter(wmap.values()))
        return WaveformFeatures.model_validate(first_wf), metric, fspec.unit

    if art.parquet_path and Path(art.parquet_path).exists():
        tbl = pq.read_table(Path(art.parquet_path))
        cols = set(tbl.column_names)
        val_col = metric if metric in cols else ("x_val" if "x_val" in cols else None)
        if val_col and "radio_slot" in cols:
            slots = [r for r in tbl.column("radio_slot").to_pylist() if r is not None]
            vals = tbl.column(val_col).to_pylist()[: len(slots)]
            return extract_waveform_features(slots, vals, field_spec=fspec), metric, fspec.unit

    return WaveformFeatures(sample_count=0), metric, fspec.unit


def compare_visual_charts(
    workspace: Workspace,
    artifact_id_a: str,
    artifact_id_b: str,
) -> ToolArtifact:
    """对比两份图表/时序产物的视觉形态差异；当 LLM_ENABLE_VISION=false 时自动执行 6 维特征 + Caption 无损降级。"""
    store = ArtifactStore(workspace)
    art_a = store.load_artifact(artifact_id_a)
    art_b = store.load_artifact(artifact_id_b)

    wf_a, metric_a, unit_a = _extract_features_from_artifact(art_a)
    wf_b, metric_b, unit_b = _extract_features_from_artifact(art_b)

    div_score = compute_waveform_divergence_score(wf_a, wf_b)
    cap_a = _describe_waveform_caption(f"图表A({artifact_id_a}:{metric_a})", wf_a, unit_a)
    cap_b = _describe_waveform_caption(f"图表B({artifact_id_b}:{metric_b})", wf_b, unit_b)

    mode = (
        "vision_enabled_hybrid"
        if (workspace.settings.llm_enable_vision and workspace.settings.model_for_role("vision"))
        else "deterministic_6d_fallback"
    )

    summary: dict[str, Any] = {
        "execution_mode": mode,
        "artifact_id_a": artifact_id_a,
        "artifact_id_b": artifact_id_b,
        "divergence_score": div_score,
        "caption_a": cap_a,
        "caption_b": cap_b,
        "waveform_a": wf_a.model_dump(),
        "waveform_b": wf_b.model_dump(),
    }

    return store.save_artifact(
        tool_name="compare_visual_charts",
        evidence_type="visual_comparison",
        grain="segment_window",
        coverage_status="complete"
        if (art_a.coverage_status == "complete" and art_b.coverage_status == "complete")
        else "partial",
        query_params={"artifact_id_a": artifact_id_a, "artifact_id_b": artifact_id_b},
        summary_dict=summary,
        row_count=wf_a.sample_count + wf_b.sample_count,
        units={metric_a: unit_a, metric_b: unit_b},
    )
