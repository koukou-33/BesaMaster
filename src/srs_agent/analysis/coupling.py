"""Entity-local exact-slot lag scans with tie-aware Spearman correlations."""

import math
from collections import Counter

from srs_agent.analysis.common import mean, metric_rows, usable
from srs_agent.analysis.waveform import split_series
from srs_agent.data.query import FLOW_POLICY
from srs_agent.data.workspace import WorkspaceError


def ranks(values):
    order = sorted(range(len(values)), key=values.__getitem__)
    result, i = [0.0] * len(values), 0
    while i < len(order):
        j = i + 1
        while j < len(order) and values[order[j]] == values[order[i]]:
            j += 1
        for index in order[i:j]:
            result[index] = (i + j - 1) / 2 + 1
        i = j
    return result


def correlation(x, y, min_pairs):
    if len(x) < min_pairs:
        return {"pair_count": len(x), "spearman": None, "status": "INSUFFICIENT_PAIRS"}
    rx, ry = ranks(x), ranks(y)
    mx, my = mean(rx), mean(ry)
    vx, vy = math.fsum((v - mx) ** 2 for v in rx), math.fsum((v - my) ** 2 for v in ry)
    if not vx or not vy:
        return {"pair_count": len(x), "spearman": None, "status": "CONSTANT_INPUT"}
    value = math.fsum((a - mx) * (b - my) for a, b in zip(rx, ry)) / math.sqrt(vx * vy)
    return {"pair_count": len(x), "spearman": max(-1.0, min(1.0, value)), "status": "DESCRIPTIVE"}


def analyze_coupling(
    workspace, scope, metric_y, *, third_metric=None, max_lag_slots=4, min_pairs=5, max_gap_slots=1
):
    if (
        not metric_y
        or metric_y == scope.metric
        or third_metric in (scope.metric, metric_y)
        or not 0 <= max_lag_slots <= 20
        or not 3 <= min_pairs <= 10000
        or not 1 <= max_gap_slots <= 20480
    ):
        raise WorkspaceError("Use distinct metrics, lag 0..20, min pairs 3..10000 and gap 1..20480")
    rows, sources = metric_rows(workspace, scope)
    others, y_sources = metric_rows(workspace, scope.model_copy(update={"metric": metric_y}))
    y_by_id = {r["_record_id"]: r for r in others}
    third, third_sources = {}, []
    if third_metric:
        values, third_sources = metric_rows(
            workspace, scope.model_copy(update={"metric": third_metric})
        )
        third = {r["_record_id"]: r for r in values}
    counts = Counter(
        (r["file_id"], r["_domain"], r["_cell"], r["_crnti"], r["_slot"])
        for r in rows
        if r["_slot"] is not None
    )
    duplicate_count, invalid_count, aligned = 0, 0, []
    for original in rows:
        row = dict(original)
        y = y_by_id[row["_record_id"]]
        key = (row["file_id"], row["_domain"], row["_cell"], row["_crnti"], row["_slot"])
        if row["_slot"] is not None and counts[key] > 1:
            row["number"] = None
            duplicate_count += 1
        elif not usable(row) or not usable(y) or row["_slot"] is None or row["flow_affected"]:
            row["number"] = None
            invalid_count += 1
        row["y"] = y["number"]
        z = third.get(row["_record_id"])
        row["z"] = z["number"] if z and usable(z) else None
        aligned.append(row)
    segments = split_series(aligned, max_gap_slots)
    eligible = [s for s in segments if len(s["rows"]) >= min_pairs]
    if len(eligible) > 1000:
        raise WorkspaceError("More than 1000 eligible segments; narrow entity/time scope")
    results = []
    for segment in eligible:
        records = segment["rows"]
        by_slot = {r["_slot"]: r for r in records}
        scans = []
        for lag in range(-max_lag_slots, max_lag_slots + 1):
            pairs = [(r, by_slot[r["_slot"] + lag]) for r in records if r["_slot"] + lag in by_slot]
            scans.append(
                {
                    "lag_slots": lag,
                    **correlation(
                        [a["number"] for a, b in pairs], [b["y"] for a, b in pairs], min_pairs
                    ),
                    "sample_record_pairs": [
                        [a["_record_id"], b["_record_id"]] for a, b in pairs[:3]
                    ],
                }
            )
        valid = [s for s in scans if s["spearman"] is not None]
        best = (
            min(valid, key=lambda s: (-abs(s["spearman"]), abs(s["lag_slots"]), s["lag_slots"]))
            if valid
            else None
        )
        z_rows = [r for r in records if r["z"] is not None]
        results.append(
            {
                **{k: v for k, v in segment.items() if k != "rows"},
                "start_slot": records[0]["_slot"],
                "end_slot": records[-1]["_slot"] + 1,
                "lags": scans,
                "best_exploratory_lag": best,
                "third_metric_same_time": {
                    "x_z": correlation(
                        [r["number"] for r in z_rows], [r["z"] for r in z_rows], min_pairs
                    ),
                    "y_z": correlation(
                        [r["y"] for r in z_rows], [r["z"] for r in z_rows], min_pairs
                    ),
                }
                if third_metric
                else None,
            }
        )
    return workspace.save_artifact(
        {
            "tool_version": "coupling.v1",
            "evidence_kind": "metric_coupling_analysis",
            "scope": scope.model_dump(),
            "parameters": {
                "metric_y": metric_y,
                "third_metric": third_metric,
                "max_lag_slots": max_lag_slots,
                "min_pairs": min_pairs,
                "max_gap_slots": max_gap_slots,
            },
            "sources": {"x": sources, "y": y_sources, "third": third_sources},
            "flow_policy": FLOW_POLICY,
            "counts": {
                "observed_count": len(rows),
                "duplicate_time_records_excluded": duplicate_count,
                "invalid_or_flow_records_excluded": invalid_count,
                "aligned_count": len(rows) - duplicate_count - invalid_count,
                "segment_count": len(segments),
                "short_segment_count": len(segments) - len(eligible),
            },
            "segments": results,
            "interpretation": "FACT_ONLY_NEED_EXPERT",
            "unit": "UNCONFIRMED_RAW_VALUE",
            "limitations": [
                "Positive lag pairs X(t) with Y(t+lag); values must exist at exact local slots in the same contiguous entity segment",
                "No interpolation or cross-domain alignment; duplicate entity slots are excluded, not arbitrarily paired",
                "All flow-affected rows are excluded from temporal coupling, even if retained in scalar summaries",
                "Best absolute correlation across tested lags is exploratory; no significance or causal claim",
                "Third metric correlations are same-time descriptive checks, not independent causal validation",
                "Constant inputs and insufficient pairs are unknown; physical expectations require a confirmed field dictionary",
            ],
        }
    )
