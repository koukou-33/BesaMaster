"""analyze_metric_coupling：单份数据内多指标联动分析（时滞、6维形态、Spearman相关、第三指标三角验证与3级预期标尺）。"""

from __future__ import annotations

import math
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
from scipy import stats

from srs_agent.data.waveform import detect_series_change_points, extract_waveform_features
from srs_agent.data.workspace import Workspace
from srs_agent.knowledge.catalog import load_domain_relations, load_field_catalog
from srs_agent.reporting.chart_html import TraceSeriesInput, render_scattergl_html
from srs_agent.schemas import ScopeFilter, ToolArtifact
from srs_agent.tools.registry import ArtifactStore, evaluate_scope_coverage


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


def analyze_metric_coupling(
    workspace: Workspace,
    run_id: str,
    metric_x: str,
    metric_y: str,
    third_metrics: list[str] | None = None,
    scope: ScopeFilter | None = None,
    max_lag_slots: int = 80,
    min_pairs: int = 8,
) -> ToolArtifact:
    """在同 (segment_id, resourceId) 时间轴上分析双指标联动与 3 级物理/统计预期校验。"""
    cat = load_field_catalog("l1_srs", "v1")
    dom_rels = load_domain_relations()

    col_x = cat.resolve_name(metric_x)
    col_y = cat.resolve_name(metric_y)
    spec_x = cat.get_field_spec(col_x)
    spec_y = cat.get_field_spec(col_y)

    default_thirds = ["usrRsrp", "srsUeNiDb", "ueLayerNum", "instBfSinrGain[0]"]
    req_thirds = [cat.resolve_name(m) for m in (third_metrics or default_thirds)]
    req_thirds = [m for m in req_thirds if m not in (col_x, col_y)]

    files = workspace.list_source_files([run_id], "L1_SRS")
    if not files:
        raise ValueError(f"No source files found for run_id='{run_id}'.")
    file_id_to_name = {f.file_id: f.original_name for f in files}

    where_sql, params = Workspace.build_scope_sql(scope, run_ids=[run_id])
    cov_status, _, limitations = evaluate_scope_coverage(workspace, [run_id], where_sql, params)

    with workspace.connect_duckdb(run_ids=[run_id]) as con:
        avail_cols = {r[0] for r in con.execute("DESCRIBE v_l1_srs_valid").fetchall()}
        for req in (col_x, col_y):
            if req not in avail_cols:
                raise ValueError(f"Column '{req}' is not available in run '{run_id}'.")
        active_thirds = [m for m in req_thirds if m in avail_cols]

        sel_cols = [
            "record_id",
            "run_id",
            "file_id",
            "file_row_id",
            "domain_id",
            "radio_slot",
            "cell_key",
            "crnti",
            "segment_id",
            "resourceId",
            f'TRY_CAST("{col_x}" AS DOUBLE) AS x_val',
            f'TRY_CAST("{col_y}" AS DOUBLE) AS y_val',
        ] + [f'TRY_CAST("{m}" AS DOUBLE) AS "{m}"' for m in active_thirds]

        q = f"""
            SELECT {", ".join(dict.fromkeys(sel_cols))}
            FROM v_l1_srs_valid
            {where_sql}
            ORDER BY segment_id, resourceId, radio_slot, file_row_id
        """
        cur = con.execute(q, params)
        cnames = [d[0] for d in cur.description]
        all_rows = [dict(zip(cnames, r, strict=False)) for r in cur.fetchall()]

    stitch_udt = bool(scope and scope.stitch_across_crnti)
    # 同实体同 slot 精确配对（若同实体同 slot 出现重复测量，排除冲突重复点保证一对一）
    grouped_entity: dict[str, dict[int, list[dict[str, Any]]]] = {}
    for r in all_rows:
        if r.get("x_val") is None or r.get("y_val") is None or r.get("radio_slot") is None:
            continue
        if spec_x.data_level == "cell" and spec_y.data_level == "cell":
            ekey = str(r.get("cell_key", "cell"))
        elif stitch_udt:
            dom = r.get("domain_id") or "dom"
            ekey = f"udt_{dom}|res={r.get('resourceId', 'na')}"
        else:
            seg = r.get("segment_id") or f"rnti_{r.get('crnti', 'na')}"
            ekey = f"{seg}|res={r.get('resourceId', 'na')}"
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
                dup_excluded += len(items)
                continue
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

    # 1. 时滞扫描（正 lag 表示 X(t) 领先 Y(t + lag)）与突变起点时滞 Δt_onset
    best_lag: int | None = None
    best_lag_rho: float | None = None
    lag_profile: list[dict[str, Any]] = []
    if entity_series and n_pairs >= min_pairs:
        # 估计典型采样间隔步长
        step_candidates: list[int] = []
        for erows in entity_series.values():
            if len(erows) >= 2:
                diffs = np.diff([int(r["radio_slot"]) for r in erows])
                pos = diffs[diffs > 0]
                if pos.size > 0:
                    step_candidates.append(int(np.median(pos)))
        base_step = int(np.median(step_candidates)) if step_candidates else 20
        base_step = max(1, base_step)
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

    # 2. 6 维波形形态对比
    wf_x = extract_waveform_features(slots_all, x_all, field_spec=spec_x)
    wf_y = extract_waveform_features(slots_all, y_all, field_spec=spec_y)

    # 3. 前后半段变化率与第三指标三角验证
    mid = n_pairs // 2
    delta_x = (
        round(float(np.mean(x_all[mid:]) - np.mean(x_all[:mid])), 4) if mid >= 2 else 0.0
    )
    delta_y = (
        round(float(np.mean(y_all[mid:]) - np.mean(y_all[:mid])), 4) if mid >= 2 else 0.0
    )
    rate_ratio = round(delta_y / delta_x, 4) if abs(delta_x) > 1e-6 else None

    triangle_check: dict[str, Any] = {}
    for tm in active_thirds:
        t_vals = [float(r[tm]) for r in paired_rows if r.get(tm) is not None]
        if len(t_vals) >= 4:
            half_t = len(t_vals) // 2
            m_before = float(np.mean(t_vals[:half_t]))
            m_after = float(np.mean(t_vals[half_t:]))
            triangle_check[tm] = {
                "before_mean": round(m_before, 4),
                "after_mean": round(m_after, 4),
                "delta": round(m_after - m_before, 4),
            }

    # 4. 三级预期标尺判定 (Hard Physical Bound -> Statistical Envelope -> First-Principles)
    slots_per_sec = float(workspace.settings.scs_khz // 15 * 1000)

    # Tier 1: 物理硬边界
    tier1_status = "PASS"
    tier1_notes: list[str] = []
    for hb in dom_rels.get("hard_physical_bounds", []):
        hb_field = hb.get("field")
        if hb_field not in (col_x, col_y):
            continue
        target_spec = spec_x if hb_field == col_x else spec_y
        if hb.get("requires_confirmed_scale", True) and target_spec.scale is None:
            tier1_status = "RAW_UNIT_UNSCALED"
            tier1_notes.append(
                f"Field '{hb_field}' has unit='{target_spec.unit}' (scale=null); "
                f"skipping km/h speed conversion until baseband scale is confirmed."
            )
        elif target_spec.scale is not None:
            step_m = float(hb.get("ta_step_meters", 39.0625)) * float(target_spec.scale)
            max_kmh = float(hb.get("max_radial_speed_kmh", 500.0))
            for erows in entity_series.values():
                if len(erows) < 2:
                    continue
                es = np.array([int(r["radio_slot"]) for r in erows], dtype=np.float64)
                ev = np.array(
                    [float(r["x_val" if hb_field == col_x else "y_val"]) for r in erows],
                    dtype=np.float64,
                )
                dt_sec = np.diff(es) / slots_per_sec
                dv_m = np.abs(np.diff(ev)) * step_m
                valid_dt = dt_sec > 0
                if np.any(valid_dt):
                    speeds_kmh = (dv_m[valid_dt] / dt_sec[valid_dt]) * 3.6
                    peak_kmh = float(np.max(speeds_kmh))
                    if peak_kmh > max_kmh:
                        tier1_status = "HARD_BOUND_VIOLATION"
                        tier1_notes.append(
                            f"Peak equivalent radial speed {peak_kmh:.1f} km/h > {max_kmh} km/h "
                            f"(non-physical timing jump / multipath lock switch)."
                        )
                        break

    # Tier 2: 历史基线包络 (前 50% 作为基线段的 P05~P95 联合包络)
    tier2_status = "INSUFFICIENT_DATA"
    exceed_ratio = 0.0
    if mid >= 5:
        y_p05, y_p95 = np.percentile(y_all[:mid], [5, 95])
        margin = max(0.5 * float(y_p95 - y_p05), 1.0)
        post_y = y_all[mid:]
        out_mask = (post_y < (y_p05 - margin)) | (post_y > (y_p95 + margin))
        exceed_ratio = round(float(np.mean(out_mask)), 4)
        tier2_status = "OUT_OF_ENVELOPE" if exceed_ratio >= 0.25 else "WITHIN_ENVELOPE"

    # Tier 3: 物理角色第一性原理与领域联动规则校验
    tier3_status = "NEED_EXPERT_CONFIRMATION"
    tier3_matched_rule: str | None = None
    tier3_explanation = "No deterministic principle rule triggered; deferring causal judgment."

    for pr in cat.concepts.get("principle_relations", []):
        # 支持 (X, Y) 与 (Y, X) 双向对称匹配第一性原理角色对
        orientations = [
            (spec_x, spec_y, delta_x, delta_y),
            (spec_y, spec_x, delta_y, delta_x),
        ]
        matched_here = False
        for sx, sy, dx, dy in orientations:
            if sx.physical_role != pr["when_role_x"] or sy.physical_role != pr["expect_role_y"]:
                continue
            min_dx = float(pr.get("min_abs_delta_x", 1.0))
            x_dir = pr["x_direction"]
            x_triggered = (x_dir == "up" and dx >= min_dx) or (
                x_dir == "down" and dx <= -min_dx
            )
            if not x_triggered:
                continue
            ctrl_role = pr.get("control_role")
            ctrl_ok = True
            if ctrl_role:
                max_ctrl = float(pr.get("max_abs_delta_control", 1.5))
                for tm, tinfo in triangle_check.items():
                    if (
                        cat.get_field_spec(tm).physical_role == ctrl_role
                        and abs(float(tinfo["delta"])) > max_ctrl
                    ):
                        ctrl_ok = False
            if not ctrl_ok:
                continue

            tier3_matched_rule = pr["id"]
            exp_y = pr["expected_y_direction"]
            if (exp_y == "up" and dy > 0.2) or (exp_y == "down" and dy < -0.2):
                tier3_status = "CONSISTENT_WITH_PRINCIPLE"
                tier3_explanation = f"Matches first-principle '{pr['summary']}' (Δcause={dx:+.2f}, Δeffect={dy:+.2f})."
            elif (exp_y == "up" and dy < -0.5) or (exp_y == "down" and dy > 0.5):
                tier3_status = "PRINCIPLE_CONFLICT"
                tier3_explanation = (
                    f"Violates first-principle '{pr['summary']}': observed Δcause={dx:+.2f} "
                    f"but reverse Δeffect={dy:+.2f}; recommend Code Agent handoff."
                )
            matched_here = True
            break
        if matched_here:
            break

    if tier3_matched_rule is None:
        for cr in dom_rels.get("coupling_rules", []):
            pair_match = {cr["metric_x"], cr["metric_y"]} == {col_x, col_y}
            if pair_match and zero_lag_rho is not None:
                tier3_matched_rule = cr["id"]
                exp_rel = cr["expected_relation"]
                min_rho = float(cr.get("min_abs_spearman", 0.4))
                if exp_rel == "negative" and zero_lag_rho <= -min_rho:
                    tier3_status = "CONSISTENT_WITH_PRINCIPLE"
                    tier3_explanation = cr["description"]
                elif exp_rel == "negative" and zero_lag_rho >= min_rho:
                    tier3_status = "PRINCIPLE_CONFLICT"
                    tier3_explanation = f"Expected negative coupling, observed ρ={zero_lag_rho:+.3f}."
                elif exp_rel in ("positive", "positive_or_step_sync") and zero_lag_rho >= min_rho:
                    tier3_status = "CONSISTENT_WITH_PRINCIPLE"
                    tier3_explanation = cr["description"]
                break

    needs_code_handoff = (
        tier1_status == "HARD_BOUND_VIOLATION" or tier3_status == "PRINCIPLE_CONFLICT"
    )

    detail_table = pa.Table.from_pylist(paired_rows) if paired_rows else None

    fid_to_idx = {fid: idx for idx, fid in enumerate(sorted(file_id_to_name))}
    file_map = {idx: file_id_to_name[fid] for fid, idx in fid_to_idx.items()}
    traces: list[TraceSeriesInput] = []
    if paired_rows:
        traces = [
            TraceSeriesInput(
                name=f"X: {col_x} ({spec_x.unit})",
                radio_slots=[int(r["radio_slot"]) for r in paired_rows],
                values=[float(r["x_val"]) for r in paired_rows],
                record_ids=[int(r["record_id"]) for r in paired_rows],
                file_indices=[fid_to_idx[str(r["file_id"])] for r in paired_rows],
                file_row_ids=[int(r["file_row_id"]) for r in paired_rows],
            ),
            TraceSeriesInput(
                name=f"Y: {col_y} ({spec_y.unit})",
                radio_slots=[int(r["radio_slot"]) for r in paired_rows],
                values=[float(r["y_val"]) for r in paired_rows],
                record_ids=[int(r["record_id"]) for r in paired_rows],
                file_indices=[fid_to_idx[str(r["file_id"])] for r in paired_rows],
                file_row_ids=[int(r["file_row_id"]) for r in paired_rows],
            ),
        ]

    def _build_chart(art_id: str, html_out: Path) -> Path:
        return render_scattergl_html(
            output_path=html_out,
            artifact_id=art_id,
            title=f"双指标联动对比：{col_x} vs {col_y} (run={run_id})",
            metric_name=f"{col_x} & {col_y}",
            unit=f"{spec_x.unit} / {spec_y.unit}",
            split_policy="paired (segment_id, resourceId, radio_slot)",
            traces=traces,
            file_map=file_map,
            run_ids=[run_id],
            max_line_gap_slots=workspace.settings.chart_line_break_slots,
            warn_max_points=workspace.settings.chart_warn_points,
        )

    summary = {
        "run_id": run_id,
        "metric_x": col_x,
        "metric_y": col_y,
        "paired_count": n_pairs,
        "spearman_zero_lag": zero_lag_rho,
        "spearman_pvalue": zero_lag_pval,
        "best_lag_slots": best_lag,
        "best_lag_spearman": best_lag_rho,
        "onset_lag_slots_y_minus_x": onset_lag_slots,
        "lag_profile": lag_profile,
        "delta_x_second_vs_first_half": delta_x,
        "delta_y_second_vs_first_half": delta_y,
        "rate_ratio_dy_dx": rate_ratio,
        "waveform_x": wf_x.model_dump(),
        "waveform_y": wf_y.model_dump(),
        "triangle_third_metrics": triangle_check,
        "expectation_yardstick": {
            "tier1_hard_physical_bound": {"status": tier1_status, "notes": tier1_notes},
            "tier2_baseline_envelope": {
                "status": tier2_status,
                "post_exceed_ratio": exceed_ratio,
            },
            "tier3_first_principles": {
                "status": tier3_status,
                "matched_rule": tier3_matched_rule,
                "explanation": tier3_explanation,
            },
            "recommend_code_agent_handoff": needs_code_handoff,
        },
    }

    store = ArtifactStore(workspace)
    return store.save_artifact(
        tool_name="analyze_metric_coupling",
        evidence_type="metric_coupling_analysis",
        grain="resource",
        coverage_status=cov_status,
        query_params={
            "run_id": run_id,
            "metric_x": col_x,
            "metric_y": col_y,
            "third_metrics": active_thirds,
            "scope": scope.model_dump() if scope else None,
            "max_lag_slots": max_lag_slots,
            "min_pairs": min_pairs,
        },
        summary_dict=summary,
        row_count=n_pairs,
        detail_table=detail_table,
        sample_rows=paired_rows[:6],
        units={col_x: spec_x.unit, col_y: spec_y.unit},
        limitations=limitations + tier1_notes,
        chart_builder=_build_chart if paired_rows else None,
    )
