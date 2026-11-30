"""query_windows：左闭右开 [start_slot, end_slot) 无线时间窗口级统计与覆盖门禁核验。"""

from __future__ import annotations

from typing import Any

import numpy as np
import pyarrow as pa

from srs_agent.data.metrics import summarize_metric_array
from srs_agent.data.workspace import Workspace
from srs_agent.knowledge.catalog import load_field_catalog
from srs_agent.schemas import CoverageStatus, ScopeFilter, ToolArtifact
from srs_agent.tools.registry import ArtifactStore, evaluate_scope_coverage


def query_windows(
    workspace: Workspace,
    run_id: str,
    metric: str,
    window_slots: int = 2000,
    scope: ScopeFilter | None = None,
    assumed_complete: bool = False,
) -> ToolArtifact:
    """按固定左闭右开步长切分 radio_slot 窗口，输出每窗统计量、流控覆盖状态与已观察样本下界。"""
    if window_slots <= 0:
        raise ValueError("window_slots must be positive.")

    cat = load_field_catalog("l1_srs", "v1")
    target_col = cat.resolve_name(metric)
    fspec = cat.get_field_spec(target_col)

    where_sql, params = Workspace.build_scope_sql(scope, run_ids=[run_id])
    overall_cov, _, limitations = evaluate_scope_coverage(
        workspace,
        run_ids=[run_id],
        scope_where_sql=where_sql,
        scope_params=params,
        assumed_complete=assumed_complete,
    )

    with workspace.connect_duckdb(run_ids=[run_id]) as con:
        avail_cols = {r[0] for r in con.execute("DESCRIBE v_audit_rows").fetchall()}
        if target_col not in avail_cols:
            raise ValueError(f"Column '{target_col}' does not exist in run '{run_id}'.")

        q = f"""
            SELECT
                domain_id,
                radio_slot,
                is_flow_ctrl_dropped,
                is_valid_ue_layer,
                TRY_CAST("{target_col}" AS DOUBLE) AS val
            FROM v_audit_rows
            {where_sql}
            ORDER BY domain_id, radio_slot
        """
        rows = con.execute(q, params).fetchall()

    buckets: dict[tuple[str, int], dict[str, Any]] = {}
    for dom_id, rslot, is_flow_drop, is_valid_layer, val in rows:
        if rslot is None:
            continue
        w_start = (int(rslot) // window_slots) * window_slots
        key = (str(dom_id), w_start)
        b = buckets.setdefault(
            key,
            {"vals": [], "observed_valid": 0, "null_cnt": 0, "flow_dropped": 0},
        )
        if is_flow_drop:
            b["flow_dropped"] += 1
        elif is_valid_layer:
            b["observed_valid"] += 1
            if val is None:
                b["null_cnt"] += 1
            else:
                b["vals"].append(float(val))

    win_rows: list[dict[str, Any]] = []
    for (dom_id, w_start), b in sorted(buckets.items()):
        w_end = w_start + window_slots
        w_cov: CoverageStatus = (
            ("assumed_complete" if assumed_complete else "partial")
            if b["flow_dropped"] > 0
            else "complete"
        )
        stats_dict = summarize_metric_array(np.array(b["vals"], dtype=np.float64), fspec)
        # 严格覆盖门禁：partial 窗口下不报精确速率，仅报 observed_lower_bound_cnt
        exact_rate_per_sec = (
            round(b["observed_valid"] / (window_slots / 2000.0), 4)
            if w_cov in ("complete", "assumed_complete")
            else None
        )
        win_rows.append(
            {
                "domain_id": dom_id,
                "window_start_slot": w_start,
                "window_end_slot": w_end,
                "coverage_status": w_cov,
                "observed_lower_bound_cnt": int(b["observed_valid"]),
                "non_null_cnt": stats_dict["count"],
                "null_cnt": int(b["null_cnt"]),
                "flow_dropped_cnt": int(b["flow_dropped"]),
                "exact_rate_per_sec": exact_rate_per_sec,
                "mean": stats_dict["mean"],
                "linear_power_mean_dbm": stats_dict["linear_power_mean_dbm"],
                "p50": stats_dict["p50"],
                "p95": stats_dict["p95"],
                "p99": stats_dict["p99"],
            }
        )

    detail_table = pa.Table.from_pylist(win_rows) if win_rows else None
    summary = {
        "run_id": run_id,
        "metric": target_col,
        "unit": fspec.unit,
        "window_slots": window_slots,
        "window_count": len(win_rows),
        "windows": win_rows[:30],
    }

    store = ArtifactStore(workspace)
    return store.save_artifact(
        tool_name="query_windows",
        evidence_type="window_series",
        grain="window",
        coverage_status=overall_cov,
        query_params={
            "run_id": run_id,
            "metric": target_col,
            "window_slots": window_slots,
            "assumed_complete": assumed_complete,
            "scope": scope.model_dump() if scope else None,
        },
        summary_dict=summary,
        row_count=len(win_rows),
        detail_table=detail_table,
        sample_rows=win_rows[:6],
        units={target_col: fspec.unit},
        limitations=limitations,
    )
