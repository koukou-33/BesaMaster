"""3. analyze_series（v5.1 正交工具 #3 —— 通用时序与联动数学引擎）：
纯粹客观数学引擎，不含任何业务诊断结论：
1. 单指标模式（len(metrics) == 1）：按 drill_level 与字段 data_level 分组消除 1T4R 轮发假锯齿，
   扫描突变点/固定窗分段并提取 6 维正交波形特征（产出 series_profile 或 changepoint_scan），
   支持 UDT 单用户跨 C-RNTI 重接时序拼接；
2. 双/多指标模式（len(metrics) >= 2）：在同实体同 radio_slot 轴上精确配对，计算突变起点时滞 Δt_onset、
   滞后网格互相关、全局与分段 Spearman 秩相关、前后变化幅度与协变量同步快照（产出 metric_coupling）。
"""

from __future__ import annotations

import math
from typing import Any

import numpy as np
import pyarrow as pa
from scipy import stats

from srs_agent.data.metrics import compute_linear_power_mean_dbm
from srs_agent.data.waveform import detect_series_change_points, extract_waveform_features
from srs_agent.data.workspace import Workspace
from srs_agent.knowledge.catalog import FieldSpec, load_field_catalog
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


def _safe_spearman(x: np.ndarray, y: np.ndarray) -> tuple[float | None, float | None]:
    valid = np.isfinite(x) & np.isfinite(y)
    xv = x[valid]
    yv = y[valid]
    if xv.size < 5:
        return None, None
    if float(np.std(xv)) < 1e-12 or float(np.std(yv)) < 1e-12:
        return None, None
    res = stats.spearmanr(xv, yv)
    rho = float(res.statistic)
    pval = float(res.pvalue)
    if not math.isfinite(rho):
        return None, None
    return round(rho, 4), round(pval, 6) if math.isfinite(pval) else None


def _entity_key_for_row(
    row: dict[str, Any],
    drill_level: DrillLevel,
    data_level: str,
    stitch_udt: bool,
) -> str:
    if drill_level == "cell" or data_level == "cell":
        lcid = row.get("logicCellId")
        return f"cell_{lcid}" if lcid is not None else str(row.get("cell_key", "cell"))
    if stitch_udt:
        dom = row.get("domain_id") or "dom"
        if drill_level == "segment" or data_level == "ue":
            return f"udt_{dom}"
        if drill_level == "freq_rb":
            return f"udt_{dom}|RB[{row.get('freqUserRbStart', 'na')},+{row.get('freqUserRbNum', 'na')})"
        return f"udt_{dom}|res={row.get('resourceId', 'na')}"
    if drill_level == "segment" or data_level == "ue":
        return str(row.get("segment_id") or f"rnti_{row.get('crnti', 'na')}")
    if drill_level == "freq_rb":
        seg = row.get("segment_id") or f"rnti_{row.get('crnti', 'na')}"
        return f"{seg}|RB[{row.get('freqUserRbStart', 'na')},+{row.get('freqUserRbNum', 'na')})"
    seg = row.get("segment_id") or f"rnti_{row.get('crnti', 'na')}"
    return f"{seg}|res={row.get('resourceId', 'na')}"


def _aggregate_same_slot_series(
    grows: list[dict[str, Any]],
    metric_col: str,
    fspec: FieldSpec,
) -> list[dict[str, Any]]:
    """当 drill_level='cell' 或 'segment' 将同一时刻多资源/多用户折叠至同一序列时，先按 radio_slot 聚合防止同一时刻多点产生伪差分。"""
    by_slot: dict[int, list[dict[str, Any]]] = {}
    for r in grows:
        s = r.get("radio_slot")
        if s is not None and r.get(metric_col) is not None:
            by_slot.setdefault(int(s), []).append(r)

    collapsed: list[dict[str, Any]] = []
    allow_lin = bool(fspec.unit == "dBm" and fspec.linear_power_mean)
    for s in sorted(by_slot.keys()):
        items = by_slot[s]
        if len(items) == 1:
            collapsed.append(items[0])
        else:
            vals = np.array([float(it[metric_col]) for it in items], dtype=np.float64)
            agg_v = compute_linear_power_mean_dbm(vals) if allow_lin else round(float(np.mean(vals)), 4)
            rep = dict(items[0])
            rep[metric_col] = agg_v if agg_v is not None else float(items[0][metric_col])
            collapsed.append(rep)
    return collapsed


def _compute_peak_rate_and_envelope(
    slots: np.ndarray,
    vals: np.ndarray,
    slots_per_sec: float,
) -> dict[str, Any]:
    """提取纯客观瞬时跳变速率极值与后半段相对前半段 P05~P95 包络越界率（供 Layer 3 预期标尺判定）。"""
    out: dict[str, Any] = {
        "peak_abs_step": None,
        "peak_abs_rate_per_sec": None,
        "baseline_p05": None,
        "baseline_p95": None,
        "post_out_of_envelope_ratio": None,
    }
    if vals.size >= 2:
        dt_sec = np.diff(slots.astype(np.float64)) / slots_per_sec
        dv = np.abs(np.diff(vals))
        out["peak_abs_step"] = round(float(np.max(dv)), 4)
        valid_dt = dt_sec > 0
        if np.any(valid_dt):
            out["peak_abs_rate_per_sec"] = round(float(np.max(dv[valid_dt] / dt_sec[valid_dt])), 4)
    mid = vals.size // 2
    if mid >= 5:
        p05, p95 = np.percentile(vals[:mid], [5, 95])
        margin = max(0.5 * float(p95 - p05), 1.0)
        post = vals[mid:]
        out_mask = (post < (p05 - margin)) | (post > (p95 + margin))
        out["baseline_p05"] = round(float(p05), 4)
        out["baseline_p95"] = round(float(p95), 4)
        out["post_out_of_envelope_ratio"] = round(float(np.mean(out_mask)), 4)
    return out


def analyze_series(
    workspace: Workspace,
    run_id: str,
    metrics: list[str],
    drill_level: DrillLevel = "resource",
    scope_filter: ScopeFilter | dict[str, Any] | None = None,
    segment_mode: str = "changepoint",
    window_slots: int | None = None,
    min_segment_points: int = 8,
    min_z_score: float = 2.5,
    max_lag_slots: int = 80,
    min_pairs: int = 8,
) -> ToolArtifact:
    """正交工具 #3 统一入口：单指标输出 series_profile / changepoint_scan，双/多指标输出 metric_coupling。"""
    if not metrics:
        raise ValueError("metrics must contain at least 1 metric name.")

    scope = _coerce_scope(scope_filter)
    cat = load_field_catalog("l1_srs", "v1", knowledge_dir=workspace.settings.resolved_knowledge_dir())
    resolved_metrics = [cat.resolve_name(m) for m in metrics]

    files = workspace.list_source_files([run_id], "L1_SRS")
    if not files:
        raise ValueError(f"No L1_SRS source files found for run_id='{run_id}'.")

    where_sql, params = Workspace.build_scope_sql(scope, run_ids=[run_id])
    cov_status, flow_cnt, limitations = evaluate_scope_coverage(workspace, [run_id], where_sql, params)
    slots_per_sec = float(workspace.settings.scs_khz // 15 * 1000)
    stitch_udt = bool(scope and scope.stitch_across_crnti)

    # ==================== 分支 A：单指标时序剖析 / 变点扫描 ====================
    if len(resolved_metrics) == 1:
        target_col = resolved_metrics[0]
        fspec = cat.get_field_spec(target_col)
        ctx_candidates = [
            "srsSpfSwitch",
            "codeUsrSpfSw",
            "codeUsrSpfFlag",
            "ueLayerNum",
            "usrRsrp",
            "srsUeNiDb",
            "preSinr",
        ]
        with workspace.connect_duckdb(run_ids=[run_id]) as con:
            avail_cols = {r[0] for r in con.execute("DESCRIBE v_l1_srs_valid").fetchall()}
            if target_col not in avail_cols:
                raise ValueError(f"Metric column '{target_col}' is not present in run '{run_id}'.")
            ctx_cols = [c for c in ctx_candidates if c in avail_cols and c != target_col]
            coord_cols = [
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
                )
                if c in avail_cols
            ]
            sel_exprs = [f'"{c}"' for c in coord_cols]
            sel_exprs.append(f'TRY_CAST("{target_col}" AS DOUBLE) AS "{target_col}"')
            for ccol in ctx_cols:
                sel_exprs.append(f'TRY_CAST("{ccol}" AS DOUBLE) AS "{ccol}"')

            q = f"""
                SELECT {", ".join(dict.fromkeys(sel_exprs))}
                FROM v_l1_srs_valid
                {where_sql}
                ORDER BY radio_slot, file_row_id
            """
            cur = con.execute(q, params)
            cnames = [d[0] for d in cur.description]
            rows = [dict(zip(cnames, r, strict=False)) for r in cur.fetchall()]

        non_null_rows = [
            r for r in rows if r.get(target_col) is not None and r.get("radio_slot") is not None
        ]

        reconnection_events: list[dict[str, Any]] = []
        crnti_sequence: list[int] = []
        if stitch_udt and non_null_rows:
            prev_r: dict[str, Any] | None = None
            for r in non_null_rows:
                cur_rnti = r.get("crnti")
                if cur_rnti is None:
                    continue
                cur_rnti_i = int(cur_rnti)
                if not crnti_sequence or crnti_sequence[-1] != cur_rnti_i:
                    crnti_sequence.append(cur_rnti_i)
                if (
                    prev_r is not None
                    and prev_r.get("domain_id") == r.get("domain_id")
                    and int(prev_r["crnti"]) != cur_rnti_i
                ):
                    pv = float(prev_r[target_col])
                    cv = float(r[target_col])
                    reconnection_events.append(
                        {
                            "radio_slot": int(r["radio_slot"]),
                            "prev_radio_slot": int(prev_r["radio_slot"]),
                            "gap_slots": int(r["radio_slot"]) - int(prev_r["radio_slot"]),
                            "uwTime": r.get("uwTime"),
                            "from_crnti": int(prev_r["crnti"]),
                            "to_crnti": cur_rnti_i,
                            "from_cell": prev_r.get("cell_key"),
                            "to_cell": r.get("cell_key"),
                            "metric_before": round(pv, 4),
                            "metric_after": round(cv, 4),
                            "delta_metric": round(cv - pv, 4),
                        }
                    )
                prev_r = r

        series_groups: dict[str, list[dict[str, Any]]] = {}
        for r in non_null_rows:
            gkey = _entity_key_for_row(r, drill_level=drill_level, data_level=fspec.data_level, stitch_udt=stitch_udt)
            series_groups.setdefault(gkey, []).append(r)

        detected_events: list[dict[str, Any]] = []
        series_waveforms: dict[str, Any] = {}
        fixed_windows_out: list[dict[str, Any]] = []
        peak_rate_global: float | None = None
        peak_step_global: float | None = None
        max_env_exceed: float | None = None

        for gkey, raw_grows in sorted(series_groups.items()):
            grows = (
                _aggregate_same_slot_series(raw_grows, target_col, fspec)
                if drill_level in ("cell", "segment")
                else raw_grows
            )
            s_arr = np.array([int(r["radio_slot"]) for r in grows], dtype=np.int64)
            v_arr = np.array([float(r[target_col]) for r in grows], dtype=np.float64)

            overall_wf = extract_waveform_features(
                s_arr,
                v_arr,
                field_spec=fspec,
                flow_break_cnt=flow_cnt,
                slots_per_sec=slots_per_sec,
            )
            series_waveforms[gkey] = overall_wf.model_dump()

            kin = _compute_peak_rate_and_envelope(s_arr, v_arr, slots_per_sec)
            if kin["peak_abs_rate_per_sec"] is not None:
                peak_rate_global = max(peak_rate_global or 0.0, float(kin["peak_abs_rate_per_sec"]))
            if kin["peak_abs_step"] is not None:
                peak_step_global = max(peak_step_global or 0.0, float(kin["peak_abs_step"]))
            if kin["post_out_of_envelope_ratio"] is not None:
                max_env_exceed = max(max_env_exceed or 0.0, float(kin["post_out_of_envelope_ratio"]))

            if segment_mode == "fixed_window" and window_slots and window_slots > 0:
                w_step = int(window_slots)
                win_map: dict[int, tuple[list[int], list[float]]] = {}
                for rs_i, val_f in zip(s_arr.tolist(), v_arr.tolist(), strict=False):
                    wb = (rs_i // w_step) * w_step
                    pair = win_map.setdefault(wb, ([], []))
                    pair[0].append(rs_i)
                    pair[1].append(val_f)
                for wb, (ws_list, wv_list) in sorted(win_map.items()):
                    wwf = extract_waveform_features(ws_list, wv_list, field_spec=fspec, slots_per_sec=slots_per_sec)
                    fixed_windows_out.append(
                        {
                            "series_key": gkey,
                            "window_start_slot": wb,
                            "window_end_slot": wb + w_step,
                            "waveform": wwf.model_dump(),
                        }
                    )
            elif segment_mode != "profile":
                cands = detect_series_change_points(
                    s_arr,
                    v_arr,
                    min_segment_points=min_segment_points,
                    min_z_score=min_z_score,
                )
                for cand in cands:
                    k = cand.split_index
                    wf_before = extract_waveform_features(s_arr[:k], v_arr[:k], field_spec=fspec, slots_per_sec=slots_per_sec)
                    wf_after = extract_waveform_features(s_arr[k:], v_arr[k:], field_spec=fspec, slots_per_sec=slots_per_sec)
                    ctx_snapshot: dict[str, Any] = {}
                    for ccol in ctx_cols:
                        b_vals = [float(r[ccol]) for r in grows[:k] if r.get(ccol) is not None]
                        a_vals = [float(r[ccol]) for r in grows[k:] if r.get(ccol) is not None]
                        if b_vals and a_vals:
                            mb = round(float(np.mean(b_vals)), 4)
                            ma = round(float(np.mean(a_vals)), 4)
                            if abs(ma - mb) > 1e-4:
                                ctx_snapshot[ccol] = {
                                    "before_mean": mb,
                                    "after_mean": ma,
                                    "delta": round(ma - mb, 4),
                                }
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
        ev_type = "series_profile" if segment_mode in ("profile", "fixed_window") else "changepoint_scan"

        distinct_crntis = sorted({int(r["crnti"]) for r in non_null_rows if r.get("crnti") is not None})
        summary: dict[str, Any] = {
            "run_id": run_id,
            "metric": target_col,
            "data_level": fspec.data_level,
            "drill_level": drill_level,
            "segment_mode": segment_mode,
            "unit": fspec.unit,
            "scale": fspec.scale,
            "udt_stitched": stitch_udt,
            "distinct_crnti_count": len(distinct_crntis),
            "series_count": len(series_groups),
            "change_point_count": len(detected_events),
            "top_change_points": detected_events[:10],
            "series_waveforms": dict(list(series_waveforms.items())[:12]),
            "kinematics_and_envelope": {
                "peak_abs_step": peak_step_global,
                "peak_abs_rate_per_sec": peak_rate_global,
                "max_post_out_of_envelope_ratio": max_env_exceed,
            },
        }
        if fixed_windows_out:
            summary["fixed_windows"] = fixed_windows_out[:30]
        if stitch_udt:
            summary["crnti_sequence"] = crnti_sequence[:30]
            summary["reconnection_count"] = len(reconnection_events)
            summary["reconnection_events"] = reconnection_events[:15]

        detail_table = pa.Table.from_pylist(non_null_rows) if non_null_rows else None
        sample_out = [
            {
                "record_id": int(r["record_id"]),
                "radio_slot": int(r["radio_slot"]),
                "cell_key": r.get("cell_key"),
                "crnti": r.get("crnti"),
                "resourceId": r.get("resourceId"),
                target_col: r[target_col],
            }
            for r in non_null_rows[:6]
        ]

        sem_fp = compute_semantic_fingerprint(
            tool_name="analyze_series",
            evidence_type=ev_type,
            run_ids=[run_id],
            metrics=[target_col],
            drill_level=drill_level,
            core_scope=scope,
            extra_semantic_key=segment_mode,
        )
        store = ArtifactStore(workspace)
        return store.save_artifact(
            tool_name="analyze_series",
            evidence_type=ev_type,
            grain=drill_level,
            coverage_status=cov_status,
            query_params={
                "run_id": run_id,
                "metrics": [target_col],
                "drill_level": drill_level,
                "segment_mode": segment_mode,
                "window_slots": window_slots,
                "scope": scope.model_dump() if scope else None,
                "min_segment_points": min_segment_points,
                "min_z_score": min_z_score,
            },
            summary_dict=summary,
            row_count=len(non_null_rows),
            detail_table=detail_table,
            sample_rows=sample_out,
            units={target_col: fspec.unit},
            limitations=limitations,
            semantic_fingerprint=sem_fp,
        )

    # ==================== 分支 B：双/多指标时序联动数学引擎 ====================
    col_x, col_y = resolved_metrics[0], resolved_metrics[1]
    spec_x, spec_y = cat.get_field_spec(col_x), cat.get_field_spec(col_y)
    default_controls = ["usrRsrp", "srsUeNiDb", "ueLayerNum", "instBfSinrGain[0]"]
    req_controls = list(dict.fromkeys([*resolved_metrics[2:], *default_controls]))
    req_controls = [m for m in req_controls if m not in (col_x, col_y)]

    with workspace.connect_duckdb(run_ids=[run_id]) as con:
        avail_cols = {r[0] for r in con.execute("DESCRIBE v_l1_srs_valid").fetchall()}
        for req in (col_x, col_y):
            if req not in avail_cols:
                raise ValueError(f"Column '{req}' is not available in run '{run_id}'.")
        active_controls = [m for m in req_controls if m in avail_cols]

        coord_cols = [
            c
            for c in (
                "record_id",
                "run_id",
                "file_id",
                "file_row_id",
                "domain_id",
                "radio_slot",
                "cell_key",
                "logicCellId",
                "crnti",
                "segment_id",
                "resourceId",
                "freqUserRbStart",
                "freqUserRbNum",
            )
            if c in avail_cols
        ]
        sel_exprs = [f'"{c}"' for c in coord_cols]
        sel_exprs.append(f'TRY_CAST("{col_x}" AS DOUBLE) AS x_val')
        sel_exprs.append(f'TRY_CAST("{col_y}" AS DOUBLE) AS y_val')
        for cm in active_controls:
            if cm not in coord_cols:
                sel_exprs.append(f'TRY_CAST("{cm}" AS DOUBLE) AS "{cm}"')

        q = f"""
            SELECT {", ".join(dict.fromkeys(sel_exprs))}
            FROM v_l1_srs_valid
            {where_sql}
            ORDER BY radio_slot, file_row_id
        """
        cur = con.execute(q, params)
        cnames = [d[0] for d in cur.description]
        all_rows = [dict(zip(cnames, r, strict=False)) for r in cur.fetchall()]

    joint_data_level = (
        "cell"
        if (spec_x.data_level == "cell" and spec_y.data_level == "cell")
        else "resource"
    )
    grouped_entity: dict[str, dict[int, list[dict[str, Any]]]] = {}
    for r in all_rows:
        if r.get("x_val") is None or r.get("y_val") is None or r.get("radio_slot") is None:
            continue
        ekey = _entity_key_for_row(r, drill_level=drill_level, data_level=joint_data_level, stitch_udt=stitch_udt)
        s = int(r["radio_slot"])
        grouped_entity.setdefault(ekey, {}).setdefault(s, []).append(r)

    paired_rows: list[dict[str, Any]] = []
    entity_series: dict[str, list[dict[str, Any]]] = {}
    dup_excluded = 0
    for ekey, slot_map in sorted(grouped_entity.items()):
        clean_e: list[dict[str, Any]] = []
        for s in sorted(slot_map.keys()):
            items = slot_map[s]
            if len(items) > 1:
                if drill_level in ("cell", "segment"):
                    rep = dict(items[0])
                    rep["x_val"] = float(np.mean([float(it["x_val"]) for it in items]))
                    rep["y_val"] = float(np.mean([float(it["y_val"]) for it in items]))
                    clean_e.append(rep)
                    paired_rows.append(rep)
                else:
                    dup_excluded += len(items)
                    continue
            else:
                clean_e.append(items[0])
                paired_rows.append(items[0])
        if clean_e:
            entity_series[ekey] = clean_e

    if dup_excluded > 0:
        limitations.append(
            f"Excluded {dup_excluded} duplicate same-entity same-slot observations to enforce exact pairing."
        )

    n_pairs = len(paired_rows)
    slots_all = np.array([int(r["radio_slot"]) for r in paired_rows], dtype=np.int64)
    x_all = np.array([float(r["x_val"]) for r in paired_rows], dtype=np.float64)
    y_all = np.array([float(r["y_val"]) for r in paired_rows], dtype=np.float64)

    zero_lag_rho, zero_lag_pval = (
        _safe_spearman(x_all, y_all) if n_pairs >= min_pairs else (None, None)
    )

    best_lag: int | None = None
    best_lag_rho: float | None = None
    lag_profile: list[dict[str, Any]] = []
    if entity_series and n_pairs >= min_pairs:
        step_candidates: list[int] = []
        for erows in entity_series.values():
            if len(erows) >= 2:
                diffs = np.diff([int(r["radio_slot"]) for r in erows])
                pos = diffs[diffs > 0]
                if pos.size > 0:
                    step_candidates.append(int(np.median(pos)))
        base_step = max(1, int(np.median(step_candidates)) if step_candidates else 20)
        lag_grid = sorted(
            {0}
            | {k * base_step for k in range(-4, 5) if abs(k * base_step) <= max_lag_slots}
        )
        for lag in lag_grid:
            lx: list[float] = []
            ly: list[float] = []
            for erows in entity_series.values():
                s_lookup = {int(r["radio_slot"]): r for r in erows}
                for s_t, rx in s_lookup.items():
                    ry = s_lookup.get(s_t + lag)
                    if ry is not None:
                        lx.append(float(rx["x_val"]))
                        ly.append(float(ry["y_val"]))
            if len(lx) >= min_pairs:
                rho_l, _ = _safe_spearman(np.array(lx), np.array(ly))
                if rho_l is not None:
                    lag_profile.append({"lag_slots": lag, "pairs": len(lx), "spearman_rho": rho_l})
                    if best_lag_rho is None or abs(rho_l) > abs(best_lag_rho):
                        best_lag_rho = rho_l
                        best_lag = lag

    onset_lag_slots: int | None = None
    if entity_series:
        largest_e = max(entity_series.values(), key=len)
        es = np.array([int(r["radio_slot"]) for r in largest_e], dtype=np.int64)
        ex = np.array([float(r["x_val"]) for r in largest_e], dtype=np.float64)
        ey = np.array([float(r["y_val"]) for r in largest_e], dtype=np.float64)
        cpx = detect_series_change_points(es, ex, max_candidates=1)
        cpy = detect_series_change_points(es, ey, max_candidates=1)
        if cpx and cpy:
            onset_lag_slots = int(cpy[0].change_slot - cpx[0].change_slot)

    wf_x = extract_waveform_features(slots_all, x_all, field_spec=spec_x, slots_per_sec=slots_per_sec)
    wf_y = extract_waveform_features(slots_all, y_all, field_spec=spec_y, slots_per_sec=slots_per_sec)

    mid = n_pairs // 2
    first_half_rho, _ = _safe_spearman(x_all[:mid], y_all[:mid]) if mid >= 5 else (None, None)
    second_half_rho, _ = _safe_spearman(x_all[mid:], y_all[mid:]) if (n_pairs - mid) >= 5 else (None, None)
    delta_x = round(float(np.mean(x_all[mid:]) - np.mean(x_all[:mid])), 4) if mid >= 2 else 0.0
    delta_y = round(float(np.mean(y_all[mid:]) - np.mean(y_all[:mid])), 4) if mid >= 2 else 0.0
    rate_ratio = round(delta_y / delta_x, 4) if abs(delta_x) > 1e-6 else None

    control_metrics_delta: dict[str, Any] = {}
    for tm in active_controls:
        t_vals = [float(r[tm]) for r in paired_rows if r.get(tm) is not None]
        if len(t_vals) >= 4:
            half_t = len(t_vals) // 2
            mb = float(np.mean(t_vals[:half_t]))
            ma = float(np.mean(t_vals[half_t:]))
            control_metrics_delta[tm] = {
                "before_mean": round(mb, 4),
                "after_mean": round(ma, 4),
                "delta": round(ma - mb, 4),
            }

    # 提取按实体的峰值跳变速率与基线包络越界率（客观数值，供 Layer 3 预期标尺判定）
    peak_rate_x: float | None = None
    peak_rate_y: float | None = None
    for erows in entity_series.values():
        if len(erows) >= 2:
            es = np.array([int(r["radio_slot"]) for r in erows], dtype=np.int64)
            kx = _compute_peak_rate_and_envelope(es, np.array([float(r["x_val"]) for r in erows]), slots_per_sec)
            ky = _compute_peak_rate_and_envelope(es, np.array([float(r["y_val"]) for r in erows]), slots_per_sec)
            if kx["peak_abs_rate_per_sec"] is not None:
                peak_rate_x = max(peak_rate_x or 0.0, float(kx["peak_abs_rate_per_sec"]))
            if ky["peak_abs_rate_per_sec"] is not None:
                peak_rate_y = max(peak_rate_y or 0.0, float(ky["peak_abs_rate_per_sec"]))

    env_y = _compute_peak_rate_and_envelope(slots_all, y_all, slots_per_sec)

    detail_rows = [
        {
            "record_id": int(r["record_id"]),
            "radio_slot": int(r["radio_slot"]),
            "cell_key": str(r.get("cell_key", "")),
            "segment_id": r.get("segment_id"),
            "resourceId": r.get("resourceId"),
            col_x: float(r["x_val"]),
            col_y: float(r["y_val"]),
        }
        for r in paired_rows
    ]
    detail_table = pa.Table.from_pylist(detail_rows) if detail_rows else None

    summary = {
        "run_id": run_id,
        "metric_x": col_x,
        "metric_y": col_y,
        "metrics": resolved_metrics,
        "drill_level": drill_level,
        "udt_stitched": stitch_udt,
        "paired_count": n_pairs,
        "entity_series_count": len(entity_series),
        "coupling_metrics": {
            "zero_lag_spearman_rho": zero_lag_rho,
            "zero_lag_pvalue": zero_lag_pval,
            "first_half_spearman_rho": first_half_rho,
            "second_half_spearman_rho": second_half_rho,
            "best_lag_slots": best_lag,
            "best_lag_rho": best_lag_rho,
            "onset_lag_slots": onset_lag_slots,
            "delta_x_second_minus_first_half": delta_x,
            "delta_y_second_minus_first_half": delta_y,
            "delta_ratio_dy_over_dx": rate_ratio,
            "lag_profile": lag_profile,
        },
        "waveforms": {
            col_x: wf_x.model_dump(),
            col_y: wf_y.model_dump(),
        },
        "control_metrics_delta": control_metrics_delta,
        "kinematics_and_envelope": {
            f"{col_x}_peak_abs_rate_per_sec": peak_rate_x,
            f"{col_y}_peak_abs_rate_per_sec": peak_rate_y,
            f"{col_y}_baseline_p05": env_y["baseline_p05"],
            f"{col_y}_baseline_p95": env_y["baseline_p95"],
            f"{col_y}_post_out_of_envelope_ratio": env_y["post_out_of_envelope_ratio"],
        },
    }

    sem_fp = compute_semantic_fingerprint(
        tool_name="analyze_series",
        evidence_type="metric_coupling",
        run_ids=[run_id],
        metrics=[col_x, col_y],
        drill_level=drill_level,
        core_scope=scope,
    )
    store = ArtifactStore(workspace)
    return store.save_artifact(
        tool_name="analyze_series",
        evidence_type="metric_coupling",
        grain=drill_level,
        coverage_status=cov_status,
        query_params={
            "run_id": run_id,
            "metrics": resolved_metrics,
            "drill_level": drill_level,
            "scope": scope.model_dump() if scope else None,
            "max_lag_slots": max_lag_slots,
            "min_pairs": min_pairs,
        },
        summary_dict=summary,
        row_count=n_pairs,
        detail_table=detail_table,
        sample_rows=detail_rows[:6],
        units={col_x: spec_x.unit, col_y: spec_y.unit},
        limitations=limitations,
        semantic_fingerprint=sem_fp,
    )
