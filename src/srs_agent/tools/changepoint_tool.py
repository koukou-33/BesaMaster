"""detect_change_points：基于 radio_slot 与 data_level 分线扫描突变区间，产出三联产物（WebGL HTML + Parquet + 6维摘要）。"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa

from srs_agent.data.waveform import detect_series_change_points, extract_waveform_features
from srs_agent.data.workspace import Workspace
from srs_agent.knowledge.catalog import load_field_catalog
from srs_agent.reporting.chart_html import (
    HighlightZone,
    build_series_traces_from_rows,
    render_scattergl_html,
)
from srs_agent.schemas import ScopeFilter, ToolArtifact
from srs_agent.tools.registry import ArtifactStore, evaluate_scope_coverage


def detect_change_points(
    workspace: Workspace,
    run_id: str,
    metric: str,
    scope: ScopeFilter | None = None,
    min_segment_points: int = 8,
    min_z_score: float = 2.5,
) -> ToolArtifact:
    """按字段 data_level 分线消除轮发假锯齿，扫描突变点并输出三联产物与前后上下文快照。"""
    cat = load_field_catalog("l1_srs", "v1")
    target_col = cat.resolve_name(metric)
    fspec = cat.get_field_spec(target_col)

    files = workspace.list_source_files([run_id], "L1_SRS")
    if not files:
        raise ValueError(f"No source files found for run_id='{run_id}'.")
    file_id_to_name = {f.file_id: f.original_name for f in files}

    where_sql, params = Workspace.build_scope_sql(scope, run_ids=[run_id])
    cov_status, flow_cnt, limitations = evaluate_scope_coverage(
        workspace, [run_id], where_sql, params
    )

    context_candidates = ["srsSpfSwitch", "codeUsrSpfSw", "codeUsrSpfFlag", "ueLayerNum", "usrRsrp", "srsUeNiDb", "preSinr"]

    with workspace.connect_duckdb(run_ids=[run_id]) as con:
        avail_cols = {r[0] for r in con.execute("DESCRIBE v_l1_srs_valid").fetchall()}
        if target_col not in avail_cols:
            raise ValueError(f"Metric column '{target_col}' is not present in run '{run_id}'.")

        ctx_cols = [c for c in context_candidates if c in avail_cols and c != target_col]
        sel_cols = [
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
            f'TRY_CAST("{target_col}" AS DOUBLE) AS "{target_col}"',
        ] + [f'TRY_CAST("{c}" AS DOUBLE) AS "{c}"' for c in ctx_cols]

        q = f"""
            SELECT {", ".join(dict.fromkeys(sel_cols))}
            FROM v_l1_srs_valid
            {where_sql}
            ORDER BY radio_slot, file_row_id
        """
        cur = con.execute(q, params)
        col_names = [d[0] for d in cur.description]
        rows = [dict(zip(col_names, r, strict=False)) for r in cur.fetchall()]

    non_null_rows = [r for r in rows if r.get(target_col) is not None and r.get("radio_slot") is not None]

    # 按 data_level 确定分线键，避免多天线 resourceId 增益差被误判为高频突变
    series_groups: dict[str, list[dict[str, Any]]] = {}
    for r in non_null_rows:
        if fspec.data_level == "cell":
            gkey = str(r.get("cell_key", "cell"))
        elif fspec.data_level == "ue":
            gkey = str(r.get("segment_id") or r.get("crnti", "ue"))
        else:
            seg = r.get("segment_id") or f"rnti_{r.get('crnti', 'na')}"
            gkey = f"{seg}|res={r.get('resourceId', 'na')}"
        series_groups.setdefault(gkey, []).append(r)

    detected_events: list[dict[str, Any]] = []
    series_waveforms: dict[str, Any] = {}
    highlights: list[HighlightZone] = []

    for gkey, grows in sorted(series_groups.items()):
        s_arr = np.array([int(r["radio_slot"]) for r in grows], dtype=np.int64)
        v_arr = np.array([float(r[target_col]) for r in grows], dtype=np.float64)

        overall_wf = extract_waveform_features(
            s_arr,
            v_arr,
            field_spec=fspec,
            flow_break_cnt=flow_cnt,
            slots_per_sec=float(workspace.settings.scs_khz // 15 * 1000),
        )
        series_waveforms[gkey] = overall_wf.model_dump()

        cands = detect_series_change_points(
            s_arr,
            v_arr,
            min_segment_points=min_segment_points,
            min_z_score=min_z_score,
        )
        for cand in cands:
            k = cand.split_index
            wf_before = extract_waveform_features(s_arr[:k], v_arr[:k], field_spec=fspec)
            wf_after = extract_waveform_features(s_arr[k:], v_arr[k:], field_spec=fspec)

            # 检查突变点前后关联开关/流数同步变化快照
            ctx_snapshot: dict[str, Any] = {}
            for ccol in ctx_cols:
                b_vals = [float(r[ccol]) for r in grows[:k] if r.get(ccol) is not None]
                a_vals = [float(r[ccol]) for r in grows[k:] if r.get(ccol) is not None]
                if b_vals and a_vals:
                    mb = round(float(np.mean(b_vals)), 4)
                    ma = round(float(np.mean(a_vals)), 4)
                    if abs(ma - mb) > 1e-4:
                        ctx_snapshot[ccol] = {"before_mean": mb, "after_mean": ma, "delta": round(ma - mb, 4)}

            detected_events.append(
                {
                    "series_key": gkey,
                    "change_slot": cand.change_slot,
                    "change_record_id": int(grows[k]["record_id"]),
                    "kind": cand.kind,
                    "delta_mean": cand.delta_mean,
                    "z_score": cand.z_score,
                    "before_window": [cand.before_start_slot, cand.change_slot],
                    "after_window": [cand.change_slot, cand.after_end_slot],
                    "waveform_before": wf_before.model_dump(),
                    "waveform_after": wf_after.model_dump(),
                    "coincident_context_changes": ctx_snapshot,
                }
            )

    detected_events.sort(key=lambda e: float(e["z_score"]), reverse=True)
    for ev in detected_events[:5]:
        highlights.append(
            HighlightZone(
                start_slot=int(ev["before_window"][0]),
                end_slot=int(ev["after_window"][1]),
                label=f"{ev['kind']}@{ev['change_slot']}",
            )
        )

    traces, file_map, split_policy = build_series_traces_from_rows(
        rows=non_null_rows,
        metric_col=target_col,
        data_level=fspec.data_level,
        file_id_to_name=file_id_to_name,
    )

    detail_table = pa.Table.from_pylist(non_null_rows) if non_null_rows else pa.table({})

    def _build_chart(art_id: str, html_out: Path) -> Path:
        return render_scattergl_html(
            output_path=html_out,
            artifact_id=art_id,
            title=f"时序波形与突变扫描：{target_col} (run={run_id})",
            metric_name=target_col,
            unit=fspec.unit,
            split_policy=split_policy,
            traces=traces,
            file_map=file_map,
            run_ids=[run_id],
            highlights=highlights,
            max_line_gap_slots=workspace.settings.chart_line_break_slots,
            warn_max_points=workspace.settings.chart_warn_points,
        )

    summary = {
        "run_id": run_id,
        "metric": target_col,
        "data_level": fspec.data_level,
        "unit": fspec.unit,
        "series_count": len(series_groups),
        "change_point_count": len(detected_events),
        "top_change_points": detected_events[:10],
        "series_waveforms": dict(list(series_waveforms.items())[:12]),
    }

    sample_out = [
        {
            "record_id": int(r["record_id"]),
            "radio_slot": int(r["radio_slot"]),
            "cell_key": r["cell_key"],
            "crnti": r.get("crnti"),
            "resourceId": r.get("resourceId"),
            target_col: r[target_col],
        }
        for r in non_null_rows[:6]
    ]

    store = ArtifactStore(workspace)
    return store.save_artifact(
        tool_name="detect_change_points",
        evidence_type="changepoint_scan",
        grain="change_point",
        coverage_status=cov_status,
        query_params={
            "run_id": run_id,
            "metric": target_col,
            "scope": scope.model_dump() if scope else None,
            "min_segment_points": min_segment_points,
            "min_z_score": min_z_score,
        },
        summary_dict=summary,
        row_count=len(non_null_rows),
        detail_table=detail_table if non_null_rows else None,
        sample_rows=sample_out,
        units={target_col: fspec.unit},
        limitations=limitations,
        chart_builder=_build_chart if non_null_rows else None,
    )
