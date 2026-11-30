"""analyze_ab_comparison：非同期 A/B 对比分析（算术/线性功率均值、混杂因素体检、RSRP 分层对比与独立 HTML）。"""

from __future__ import annotations

import math
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa

from srs_agent.data.metrics import summarize_metric_array
from srs_agent.data.workspace import Workspace
from srs_agent.knowledge.catalog import load_field_catalog
from srs_agent.reporting.chart_html import TraceSeriesInput, render_scattergl_html
from srs_agent.schemas import ScopeFilter, ToolArtifact
from srs_agent.tools.registry import ArtifactStore, evaluate_scope_coverage


def analyze_ab_comparison(
    workspace: Workspace,
    run_ids_a: list[str],
    run_ids_b: list[str],
    metric: str,
    scope: ScopeFilter | None = None,
    stratify_metric: str = "usrRsrp",
    bin_width: float = 5.0,
    min_samples: int = 5,
) -> ToolArtifact:
    """执行非同期 A/B 多轮对比：整体差异 (B - A)、混杂体检、RSRP 共同支持域分层对比与 WebGL 图表。"""
    if not run_ids_a or not run_ids_b:
        raise ValueError("Both run_ids_a and run_ids_b must be non-empty.")
    if set(run_ids_a) & set(run_ids_b):
        raise ValueError("run_ids_a and run_ids_b must be disjoint.")

    cat = load_field_catalog("l1_srs", "v1")
    target_col = cat.resolve_name(metric)
    strat_col = cat.resolve_name(stratify_metric)
    fspec = cat.get_field_spec(target_col)

    runs_a = workspace.list_runs(run_ids_a)
    runs_b = workspace.list_runs(run_ids_b)
    if len(runs_a) != len(run_ids_a) or len(runs_b) != len(run_ids_b):
        raise ValueError("One or more specified A/B runs do not exist in workspace.")

    exp_ids = {r.experiment_id for r in runs_a + runs_b}
    if len(exp_ids) > 1:
        raise ValueError(f"A/B runs belong to different experiments: {sorted(exp_ids)}")

    files_a = workspace.list_source_files(run_ids_a, "L1_SRS")
    files_b = workspace.list_source_files(run_ids_b, "L1_SRS")
    dup_hashes = {f.sha256 for f in files_a} & {f.sha256 for f in files_b}
    if dup_hashes:
        raise ValueError("Refusing A/B comparison with identical source CSV mounted in both A and B.")

    all_runs = list(run_ids_a) + list(run_ids_b)
    where_sql, params = Workspace.build_scope_sql(scope, run_ids=all_runs)
    cov_status, _, limitations = evaluate_scope_coverage(workspace, all_runs, where_sql, params)

    file_id_to_name = {f.file_id: f.original_name for f in files_a + files_b}

    with workspace.connect_duckdb(run_ids=all_runs) as con:
        avail_cols = {
            r[0] for r in con.execute("DESCRIBE v_l1_srs_valid").fetchall()
        }
        if target_col not in avail_cols:
            raise ValueError(f"Metric column '{target_col}' is not available in v_l1_srs_valid.")

        select_cols = [
            "record_id",
            "run_id",
            "file_id",
            "file_row_id",
            "radio_slot",
            "cell_key",
            "logicCellId",
            "crnti",
            "segment_id",
            "resourceId",
            f'TRY_CAST("{target_col}" AS DOUBLE) AS target_val',
        ]
        for extra in (strat_col, "usrRsrp", "ueLayerNum", "freqUserRbNum"):
            if extra in avail_cols and extra != target_col:
                select_cols.append(f'TRY_CAST("{extra}" AS DOUBLE) AS "{extra}"')
        q = f"""
            SELECT {", ".join(dict.fromkeys(select_cols))}
            FROM v_l1_srs_valid
            {where_sql}
            ORDER BY run_id, radio_slot, file_row_id
        """
        cur = con.execute(q, params)
        col_names = [d[0] for d in cur.description]
        fetched = [dict(zip(col_names, row, strict=False)) for row in cur.fetchall()]

    set_a = set(run_ids_a)
    rows_a = [r for r in fetched if r["run_id"] in set_a and r["target_val"] is not None]
    rows_b = [r for r in fetched if r["run_id"] not in set_a and r["target_val"] is not None]

    vals_a = np.array([float(r["target_val"]) for r in rows_a], dtype=np.float64)
    vals_b = np.array([float(r["target_val"]) for r in rows_b], dtype=np.float64)

    sum_a = summarize_metric_array(vals_a, fspec)
    sum_b = summarize_metric_array(vals_b, fspec)

    delta_mean = (
        round(sum_b["mean"] - sum_a["mean"], 4)
        if (sum_a["mean"] is not None and sum_b["mean"] is not None)
        else None
    )
    delta_lin = (
        round(sum_b["linear_power_mean_dbm"] - sum_a["linear_power_mean_dbm"], 4)
        if (
            sum_a["linear_power_mean_dbm"] is not None
            and sum_b["linear_power_mean_dbm"] is not None
        )
        else None
    )
    delta_p50 = (
        round(sum_b["p50"] - sum_a["p50"], 4)
        if (sum_a["p50"] is not None and sum_b["p50"] is not None)
        else None
    )

    # 每轮独立均值（支持多 repetition 等权均值核对）
    per_run_stats: dict[str, dict[str, Any]] = {}
    for rid in all_runs:
        r_vals = np.array(
            [float(r["target_val"]) for r in fetched if r["run_id"] == rid and r["target_val"] is not None],
            dtype=np.float64,
        )
        per_run_stats[rid] = summarize_metric_array(r_vals, fspec)

    # 1. 背景混杂因素自动体检 (ab_confounder_check)
    confounder_flags: list[str] = []
    confounder_details: dict[str, Any] = {}

    rsrp_key = "target_val" if target_col == "usrRsrp" else "usrRsrp"
    rsrp_a = [float(r[rsrp_key]) for r in rows_a if r.get(rsrp_key) is not None]
    rsrp_b = [float(r[rsrp_key]) for r in rows_b if r.get(rsrp_key) is not None]
    if rsrp_a and rsrp_b and target_col != "usrRsrp":
        rsrp_diff = float(np.mean(rsrp_b) - np.mean(rsrp_a))
        confounder_details["usrRsrp_mean_diff_db"] = round(rsrp_diff, 4)
        if abs(rsrp_diff) >= 3.0:
            confounder_flags.append(
                f"Background usrRsrp differs by {rsrp_diff:+.2f} dB between B and A; check stratified results."
            )

    layers_a = [int(r["ueLayerNum"]) for r in rows_a if r.get("ueLayerNum") is not None]
    layers_b = [int(r["ueLayerNum"]) for r in rows_b if r.get("ueLayerNum") is not None]
    if layers_a and layers_b:
        all_l = sorted(set(layers_a) | set(layers_b))
        dist_a = {k: round(layers_a.count(k) / len(layers_a), 4) for k in all_l}
        dist_b = {k: round(layers_b.count(k) / len(layers_b), 4) for k in all_l}
        tvd = 0.5 * sum(abs(dist_b[k] - dist_a[k]) for k in all_l)
        confounder_details["ueLayerNum_distribution"] = {"A": dist_a, "B": dist_b, "tvd": round(tvd, 4)}
        if tvd >= 0.20:
            confounder_flags.append(
                f"ueLayerNum composition shifted substantially (TVD={tvd:.2f})."
            )

    cells_a = {str(r["cell_key"]) for r in rows_a}
    cells_b = {str(r["cell_key"]) for r in rows_b}
    confounder_details["cell_overlap"] = {
        "common_cells": sorted(cells_a & cells_b),
        "only_in_a": sorted(cells_a - cells_b),
        "only_in_b": sorted(cells_b - cells_a),
    }
    if not (cells_a & cells_b) and cells_a and cells_b:
        confounder_flags.append("Arms A and B have zero common cell_key overlap!")

    # 2. 按分层指标（默认 usrRsrp 5dB 分桶）进行共同支持域分层对比 (ab_stratified_diff)
    s_key = "target_val" if strat_col == target_col else strat_col
    bins_a: dict[int, list[float]] = {}
    bins_b: dict[int, list[float]] = {}
    if bin_width > 0:
        for r in rows_a:
            sv = r.get(s_key)
            if sv is not None and math.isfinite(float(sv)):
                b_idx = math.floor(float(sv) / bin_width)
                bins_a.setdefault(b_idx, []).append(float(r["target_val"]))
        for r in rows_b:
            sv = r.get(s_key)
            if sv is not None and math.isfinite(float(sv)):
                b_idx = math.floor(float(sv) / bin_width)
                bins_b.setdefault(b_idx, []).append(float(r["target_val"]))

    strata_rows: list[dict[str, Any]] = []
    weighted_num = 0.0
    weighted_den = 0
    for b_idx in sorted(set(bins_a.keys()) & set(bins_b.keys())):
        va = np.array(bins_a[b_idx], dtype=np.float64)
        vb = np.array(bins_b[b_idx], dtype=np.float64)
        if va.size < min_samples or vb.size < min_samples:
            continue
        ma = float(np.mean(va))
        mb = float(np.mean(vb))
        diff = mb - ma
        weight = int(va.size + vb.size)
        weighted_num += diff * weight
        weighted_den += weight
        low_edge = round(b_idx * bin_width, 2)
        high_edge = round((b_idx + 1) * bin_width, 2)
        strata_rows.append(
            {
                "stratum": f"[{low_edge}, {high_edge})",
                "count_a": int(va.size),
                "count_b": int(vb.size),
                "mean_a": round(ma, 4),
                "mean_b": round(mb, 4),
                "delta_b_minus_a": round(diff, 4),
            }
        )

    stratified_weighted_delta = (
        round(weighted_num / weighted_den, 4) if weighted_den > 0 else None
    )

    detail_table = pa.Table.from_pylist(
        [
            {
                "record_id": int(r["record_id"]),
                "arm_group": "A" if r["run_id"] in set_a else "B",
                "run_id": str(r["run_id"]),
                "file_id": str(r["file_id"]),
                "file_row_id": int(r["file_row_id"]),
                "radio_slot": int(r["radio_slot"]),
                "cell_key": str(r["cell_key"]),
                "crnti": int(r["crnti"]) if r.get("crnti") is not None else None,
                "resourceId": int(r["resourceId"]) if r.get("resourceId") is not None else None,
                target_col: float(r["target_val"]),
            }
            for r in (rows_a + rows_b)
        ]
    )

    fid_to_idx = {fid: idx for idx, fid in enumerate(sorted(file_id_to_name))}
    file_map = {idx: file_id_to_name[fid] for fid, idx in fid_to_idx.items()}

    def _make_arm_trace(label: str, arm_rows: list[dict[str, Any]]) -> TraceSeriesInput:
        return TraceSeriesInput(
            name=label,
            radio_slots=[int(r["radio_slot"]) for r in arm_rows],
            values=[float(r["target_val"]) for r in arm_rows],
            record_ids=[int(r["record_id"]) for r in arm_rows],
            file_indices=[fid_to_idx[str(r["file_id"])] for r in arm_rows],
            file_row_ids=[int(r["file_row_id"]) for r in arm_rows],
            hover_extras=[f"| run={r['run_id']} cell={r['cell_key']}" for r in arm_rows],
        )

    traces = [_make_arm_trace("Arm A", rows_a), _make_arm_trace("Arm B", rows_b)]

    def _build_chart(art_id: str, html_out: Path) -> Path:
        return render_scattergl_html(
            output_path=html_out,
            artifact_id=art_id,
            title=f"A/B 对比时序与分布：{target_col} (B - A)",
            metric_name=target_col,
            unit=fspec.unit,
            split_policy="arm_group (A vs B)",
            traces=traces,
            file_map=file_map,
            run_ids=all_runs,
            max_line_gap_slots=workspace.settings.chart_line_break_slots,
            warn_max_points=workspace.settings.chart_warn_points,
        )

    summary = {
        "metric": target_col,
        "unit": fspec.unit,
        "ab_main_diff": {
            "arm_a": sum_a,
            "arm_b": sum_b,
            "delta_mean_b_minus_a": delta_mean,
            "delta_linear_power_db_b_minus_a": delta_lin,
            "delta_p50_b_minus_a": delta_p50,
            "per_run": per_run_stats,
        },
        "ab_confounder_check": {
            "has_confounder_warning": bool(confounder_flags),
            "warnings": confounder_flags,
            "details": confounder_details,
        },
        "ab_stratified_diff": {
            "stratify_by": strat_col,
            "bin_width": bin_width,
            "common_support_strata_count": len(strata_rows),
            "stratified_weighted_delta": stratified_weighted_delta,
            "strata": strata_rows,
        },
    }

    store = ArtifactStore(workspace)
    return store.save_artifact(
        tool_name="analyze_ab_comparison",
        evidence_type="ab_main_diff",
        grain="segment_window",
        coverage_status=cov_status,
        query_params={
            "run_ids_a": sorted(run_ids_a),
            "run_ids_b": sorted(run_ids_b),
            "metric": target_col,
            "scope": scope.model_dump() if scope else None,
            "stratify_metric": strat_col,
            "bin_width": bin_width,
            "min_samples": min_samples,
        },
        summary_dict=summary,
        row_count=len(rows_a) + len(rows_b),
        detail_table=detail_table,
        sample_rows=(rows_a[:3] + rows_b[:3]),
        units={target_col: fspec.unit},
        limitations=limitations + confounder_flags,
        chart_builder=_build_chart if (rows_a or rows_b) else None,
    )
