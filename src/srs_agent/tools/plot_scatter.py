"""4. plot_scatter（v5.1 正交工具 #4）：
固化全量不降采样的独立 WebGL 纯散点图呈现工具（mode='markers'，点间绝不连线）：
- 支持 1～3 个指标排布为共享 radio_slot X 轴的上下联动子图；
- 支持按四级标准粒度（cell / segment / resource / freq_rb）或任意显式列 color_by 分色；
- 自动叠加物理极端值（is_extreme_value=true）红色空心菱形高亮与异常时间窗阴影；
- 内嵌 EPOCH_ANCHOR 与 4 整数轻量指针，支持自适应双行刻度（>2s 显示秒+帧，≤2s 展开毫秒+精确时隙）与单击/框选溯源。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pyarrow as pa

from srs_agent.data.workspace import Workspace
from srs_agent.knowledge.catalog import load_field_catalog
from srs_agent.reporting.chart_html import (
    HighlightZone,
    SubplotMetricSpec,
    build_scatter_traces_from_rows,
    extract_epoch_anchor_from_rows,
    render_multi_scattergl_html,
)
from srs_agent.schemas import DrillLevel, ScopeFilter, ToolArtifact
from srs_agent.tools.registry import (
    ArtifactStore,
    compute_semantic_fingerprint,
    evaluate_scope_coverage,
)


def _coerce_scope(scope_filter: ScopeFilter | dict[str, Any] | None) -> ScopeFilter | None:
    if scope_filter is None:
        return None
    if isinstance(scope_filter, ScopeFilter):
        return scope_filter
    if isinstance(scope_filter, dict):
        return ScopeFilter.model_validate(scope_filter)
    raise TypeError(f"Unsupported scope_filter type: {type(scope_filter)}")


def _parse_highlight_zones(
    highlight_ranges: list[dict[str, Any] | tuple[int, int] | list[int]] | None,
) -> list[HighlightZone]:
    zones: list[HighlightZone] = []
    for idx, item in enumerate(highlight_ranges or [], start=1):
        if isinstance(item, dict):
            s0 = int(item.get("start_slot", item.get("start", 0)))
            s1 = int(item.get("end_slot", item.get("end", s0 + 1)))
            lbl = str(item.get("label", f"zone_{idx}"))
            col = str(item.get("color", "rgba(251, 191, 36, 0.13)"))
            zones.append(HighlightZone(start_slot=s0, end_slot=max(s1, s0 + 1), label=lbl, color=col))
        elif isinstance(item, (list, tuple)) and len(item) >= 2:
            s0, s1 = int(item[0]), int(item[1])
            zones.append(HighlightZone(start_slot=s0, end_slot=max(s1, s0 + 1), label=f"[{s0},{s1})"))
    return zones


def plot_scatter(
    workspace: Workspace,
    run_ids: list[str],
    metrics: list[str],
    drill_level: DrillLevel = "resource",
    color_by: str | None = None,
    scope_filter: ScopeFilter | dict[str, Any] | None = None,
    highlight_ranges: list[dict[str, Any] | tuple[int, int] | list[int]] | None = None,
) -> ToolArtifact:
    """渲染 1～3 个指标共享 X 轴联动的纯散点 WebGL HTML 并落盘三联 ToolArtifact (evidence_type='scatter_chart')。"""
    if not run_ids:
        raise ValueError("run_ids must be non-empty.")
    if not metrics or len(metrics) > 3:
        raise ValueError("metrics must contain 1 to 3 metric names.")

    scope = _coerce_scope(scope_filter)
    cat = load_field_catalog("l1_srs", "v1", knowledge_dir=workspace.settings.resolved_knowledge_dir())
    resolved_metrics = [cat.resolve_name(m) for m in metrics]
    resolved_color_by = (
        color_by
        if color_by in (None, "rb_band", "run_id", "cell_key", "segment_id", "domain_id")
        else cat.resolve_name(color_by)
    )

    files = workspace.list_source_files(run_ids=run_ids, source_type="L1_SRS")
    if not files:
        raise ValueError(f"No L1_SRS source files mounted for run_ids={run_ids}.")
    file_id_to_name = {f.file_id: f.original_name for f in files}

    where_sql, params = Workspace.build_scope_sql(scope, run_ids=run_ids)
    cov_status, _, limitations = evaluate_scope_coverage(workspace, run_ids, where_sql, params)

    with workspace.connect_duckdb(run_ids=run_ids) as con:
        avail_cols = {r[0] for r in con.execute("DESCRIBE v_l1_srs_valid").fetchall()}
        for mcol in resolved_metrics:
            if mcol not in avail_cols:
                raise ValueError(f"Metric column '{mcol}' is not available in v_l1_srs_valid.")

        base_coord_cols = [
            c
            for c in (
                "record_id",
                "run_id",
                "file_id",
                "file_row_id",
                "domain_id",
                "radio_slot",
                "frmNum",
                "slot_in_frame",
                "uwTime",
                "cell_key",
                "logicCellId",
                "crnti",
                "segment_id",
                "resourceId",
                "freqUserRbStart",
                "freqUserRbNum",
                "is_extreme_value",
            )
            if c in avail_cols
        ]
        sel_exprs: list[str] = [f'"{c}"' for c in base_coord_cols]
        if (
            resolved_color_by
            and resolved_color_by not in base_coord_cols
            and resolved_color_by != "rb_band"
            and resolved_color_by in avail_cols
        ):
            sel_exprs.append(f'"{resolved_color_by}"')

        for mcol in resolved_metrics:
            if mcol not in base_coord_cols and mcol != resolved_color_by:
                sel_exprs.append(f'TRY_CAST("{mcol}" AS DOUBLE) AS "{mcol}"')
            elif mcol in base_coord_cols:
                # 已在 base_coord_cols 中原样选出
                pass

        q = f"""
            SELECT {", ".join(dict.fromkeys(sel_exprs))}
            FROM v_l1_srs_valid
            {where_sql}
            ORDER BY radio_slot, file_row_id
        """
        cur = con.execute(q, params)
        cnames = [d[0] for d in cur.description]
        rows = [dict(zip(cnames, r, strict=False)) for r in cur.fetchall()]

    stitch_udt = bool(scope and scope.stitch_across_crnti)
    slots_per_sec = float(workspace.settings.scs_khz // 15 * 1000)
    epoch_anchor = extract_epoch_anchor_from_rows(rows, slots_per_sec=slots_per_sec)
    zones = _parse_highlight_zones(highlight_ranges)

    # UDT 重接事件自动标注阴影线
    if stitch_udt and rows:
        prev_r: dict[str, Any] | None = None
        for r in rows:
            if r.get("crnti") is None or r.get("radio_slot") is None:
                continue
            if (
                prev_r is not None
                and prev_r.get("domain_id") == r.get("domain_id")
                and int(prev_r["crnti"]) != int(r["crnti"])
            ):
                s0 = int(prev_r["radio_slot"])
                s1 = max(int(r["radio_slot"]), s0 + 1)
                zones.append(
                    HighlightZone(
                        start_slot=s0,
                        end_slot=s1,
                        label=f"重接:{prev_r['crnti']}→{r['crnti']}",
                        color="rgba(245, 158, 11, 0.20)",
                    )
                )
            prev_r = r

    subplots: list[SubplotMetricSpec] = []
    merged_file_map: dict[int, str] = {}
    split_policy_str = ""
    total_extreme_pts = 0
    units_map: dict[str, str] = {}

    for mcol in resolved_metrics:
        fspec = cat.get_field_spec(mcol)
        units_map[mcol] = fspec.unit
        traces, fmap, sp_pol, ext_cnt = build_scatter_traces_from_rows(
            rows=rows,
            metric_col=mcol,
            data_level=fspec.data_level,
            file_id_to_name=file_id_to_name,
            drill_level=drill_level,
            color_by=resolved_color_by,
            stitch_across_crnti=stitch_udt,
            extreme_bounds=fspec.extreme_bounds,
        )
        merged_file_map.update(fmap)
        if not split_policy_str:
            split_policy_str = sp_pol
        total_extreme_pts += ext_cnt
        subplots.append(SubplotMetricSpec(metric_name=mcol, unit=fspec.unit, traces=traces))

    plotted_slots = [int(r["radio_slot"]) for r in rows if r.get("radio_slot") is not None]
    slot_span = [min(plotted_slots), max(plotted_slots) + 1] if plotted_slots else None

    extreme_rec_ids = [
        int(r["record_id"])
        for r in rows
        if r.get("is_extreme_value") is True and r.get("record_id") is not None
    ][:15]

    title_metrics = " / ".join(resolved_metrics)
    udt_tag = " [UDT 单用户重接拼接]" if stitch_udt else ""
    chart_title = f"5G NR SRS 纯散点观测图{udt_tag}：{title_metrics} ({drill_level})"

    def _build_chart(art_id: str, html_out: Path) -> Path:
        return render_multi_scattergl_html(
            output_path=html_out,
            artifact_id=art_id,
            title=chart_title,
            subplots=subplots,
            split_policy=split_policy_str or f"drill_level={drill_level}",
            file_map=merged_file_map,
            run_ids=run_ids,
            highlights=zones,
            epoch_anchor=epoch_anchor,
            warn_max_points=workspace.settings.chart_warn_points,
        )

    detail_table = pa.Table.from_pylist(rows) if rows else None
    summary: dict[str, Any] = {
        "run_ids": list(run_ids),
        "metrics": resolved_metrics,
        "drill_level": drill_level,
        "color_by": resolved_color_by or split_policy_str,
        "mode": "markers",
        "point_count": len(rows),
        "subplot_count": len(subplots),
        "slot_range_observed": slot_span,
        "extreme_point_count": total_extreme_pts,
        "extreme_record_ids": extreme_rec_ids,
        "epoch_anchor": epoch_anchor,
    }

    sample_rows = [
        {
            "record_id": int(r["record_id"]),
            "radio_slot": int(r["radio_slot"]),
            "cell_key": r.get("cell_key"),
            "crnti": r.get("crnti"),
            "resourceId": r.get("resourceId"),
            **{m: r.get(m) for m in resolved_metrics},
        }
        for r in rows[:6]
        if r.get("record_id") is not None and r.get("radio_slot") is not None
    ]

    sem_fp = compute_semantic_fingerprint(
        tool_name="plot_scatter",
        evidence_type="scatter_chart",
        run_ids=run_ids,
        metrics=resolved_metrics,
        drill_level=drill_level,
        core_scope=scope,
        extra_semantic_key=resolved_color_by,
    )
    store = ArtifactStore(workspace)
    return store.save_artifact(
        tool_name="plot_scatter",
        evidence_type="scatter_chart",
        grain="record",
        coverage_status=cov_status,
        query_params={
            "run_ids": sorted(run_ids),
            "metrics": resolved_metrics,
            "drill_level": drill_level,
            "color_by": resolved_color_by,
            "scope": scope.model_dump() if scope else None,
            "highlight_ranges": [
                {"start": z.start_slot, "end": z.end_slot, "label": z.label} for z in zones
            ],
        },
        summary_dict=summary,
        row_count=len(rows),
        detail_table=detail_table,
        sample_rows=sample_rows,
        units=units_map,
        limitations=limitations,
        chart_builder=_build_chart if rows else None,
        semantic_fingerprint=sem_fp,
    )
