"""Bounded input and numerical summaries shared by deterministic analyses."""

import math
import statistics

import duckdb

from srs_agent.data.query import prepare_metric_query
from srs_agent.data.workspace import WorkspaceError

MAX_RECORDS = 200_000


def metric_rows(workspace, scope, *, limit=MAX_RECORDS):
    base, params, sources = prepare_metric_query(workspace, scope, allow_missing=True)
    with duckdb.connect(config={"memory_limit": "256MB", "threads": "2"}) as connection:
        count = connection.execute(base + "SELECT count(*) FROM scoped", params).fetchone()[0]
        if count > limit:
            raise WorkspaceError(
                f"Analysis exceeds {limit} record budget; narrow scope (no sampling)"
            )
        rows = (
            connection.execute(base + "SELECT * FROM scoped ORDER BY file_id, _row_id", params)
            .fetch_arrow_table()
            .to_pylist()
        )
    return rows, sources


def usable(row):
    return not row["flow_excluded"] and row["number"] is not None and math.isfinite(row["number"])


def finite(value):
    return value if value is not None and math.isfinite(value) else None


def mean(values):
    return finite(statistics.mean(values)) if values else None


def quantile(ordered, probability):
    if not ordered:
        return None
    index = (len(ordered) - 1) * probability
    left = int(index)
    weight = index - left
    return finite(ordered[left] * (1 - weight) + ordered[min(left + 1, len(ordered) - 1)] * weight)


def numeric_summary(rows):
    values = sorted(row["number"] for row in rows if usable(row))
    affected = sum(row["flow_affected"] for row in rows)
    excluded = sum(row["flow_excluded"] for row in rows)
    return {
        "observed_count": len(rows),
        "numeric_count": len(values),
        "flow_excluded_count": excluded,
        "unknown_metric_count": len(rows) - excluded - len(values),
        "flow_affected_count": affected,
        "coverage_status": "unknown" if not rows else "partial" if affected else "complete",
        "mean": mean(values),
        "minimum": values[0] if values else None,
        "maximum": values[-1] if values else None,
        **{
            f"p{int(p * 100):02}": quantile(values, p)
            for p in (0.05, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99)
        },
    }
