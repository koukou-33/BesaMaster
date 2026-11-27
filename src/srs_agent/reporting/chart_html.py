"""Full-point WebGL chart, exact series Parquet and provenance manifest."""

import html
import json
import math
from importlib.resources import files
from uuid import uuid4

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from plotly.offline import get_plotlyjs

from srs_agent.data.etl_srs import sha256
from srs_agent.data.query import FLOW_POLICY, prepare_metric_query
from srs_agent.data.workspace import Workspace, WorkspaceError
from srs_agent.schemas import QueryScope

SERIES_SCHEMA = pa.schema(
    [
        ("record_id", pa.string()),
        ("file_id", pa.string()),
        ("file_row_id", pa.int64()),
        ("domain_id", pa.string()),
        ("cell", pa.string()),
        ("crnti", pa.string()),
        ("local_slot", pa.int64()),
        ("value", pa.float64()),
        ("time_status", pa.string()),
        ("flow_affected", pa.bool_()),
    ]
)


def safe_json(value) -> str:
    return (
        json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        .replace("&", "\\u0026")
        .replace("<", "\\u003c")
        .replace(">", "\\u003e")
        .replace("\u2028", "\\u2028")
        .replace("\u2029", "\\u2029")
    )


def build_chart(
    workspace: Workspace, scope: QueryScope, max_gap_slots: int = 1, max_points: int = 500_000
) -> dict:
    if not 1 <= max_gap_slots <= 20480:
        raise WorkspaceError("Connection gap must be in 1..20480 slots")
    if not 1 <= max_points <= 500_000:
        raise WorkspaceError("Point budget must be in 1..500000")
    base, params, sources = prepare_metric_query(workspace, scope)
    counts_sql = """
      SELECT count(*) AS observed_count,
      count(*) FILTER (WHERE flow_excluded) AS excluded_flow,
      count(*) FILTER (WHERE NOT flow_excluded AND NOT coalesce(isfinite(number), false)) AS excluded_metric,
      count(*) FILTER (WHERE NOT flow_excluded AND isfinite(number) AND _slot IS NULL) AS excluded_time,
      count(*) FILTER (WHERE NOT flow_excluded AND isfinite(number) AND _slot IS NOT NULL) AS point_count,
      count(*) FILTER (WHERE flow_affected) AS flow_affected_count FROM scoped
    """
    with duckdb.connect(config={"memory_limit": "256MB", "threads": "2"}) as connection:
        cursor = connection.execute(base + counts_sql, params)
        counts = dict(zip([c[0] for c in cursor.description], cursor.fetchone(), strict=True))
        if counts["point_count"] > max_points:
            raise WorkspaceError(
                "Chart exceeds point budget; narrow cell/UE/domain/time scope (no sampling performed)"
            )
        reader = connection.execute(
            base + "SELECT * FROM scoped ORDER BY file_id, _domain, _crnti, _row_id", params
        ).fetch_record_batch(rows_per_batch=4096)
        series, traces = [], []
        current_key = None
        trace = None
        previous = None
        file_indices = {s["file_id"]: i for i, s in enumerate(sources)}
        for batch in reader:
            for row in batch.to_pylist():
                key = (row["file_id"], row["_domain"], row["_cell"], row["_crnti"])
                if key != current_key:
                    current_key, trace, previous = key, None, None
                value = row["number"]
                if (
                    row["flow_excluded"]
                    or value is None
                    or not math.isfinite(value)
                    or row["_slot"] is None
                ):
                    previous = None
                    continue
                if trace is None:
                    trace = {
                        "type": "scattergl",
                        "mode": "lines+markers",
                        "connectgaps": False,
                        "name": html.escape(f"小区 {key[2]} · UE {key[3]} · 段 {len(traces) + 1}"),
                        "x": [],
                        "y": [],
                        "customdata": [],
                        "meta": {
                            "file_id": key[0],
                            "domain_id": key[1],
                            "cell": key[2],
                            "crnti": key[3],
                        },
                        "marker": {"size": 5, "opacity": 0.8},
                        "line": {"width": 1},
                        "hovertemplate": "slot %{x}<br>原始值 %{y}<br>记录 %{customdata[1]}<extra>%{fullData.name}</extra>",
                    }
                    traces.append(trace)
                connect = (
                    previous is not None
                    and row["_row_id"] == previous["_row_id"] + 1
                    and 0 < row["_slot"] - previous["_slot"] <= max_gap_slots
                    and not row["flow_affected"]
                    and not previous["flow_affected"]
                )
                if trace["x"] and not connect:
                    trace["x"].append(None)
                    trace["y"].append(None)
                    trace["customdata"].append(None)
                trace["x"].append(row["_slot"])
                trace["y"].append(value)
                trace["customdata"].append([file_indices[key[0]], row["_row_id"], row["_slot"]])
                series.append(
                    {
                        "record_id": row["_record_id"],
                        "file_id": key[0],
                        "file_row_id": row["_row_id"],
                        "domain_id": key[1],
                        "cell": key[2],
                        "crnti": key[3],
                        "local_slot": row["_slot"],
                        "value": value,
                        "time_status": row["_time_status"],
                        "flow_affected": row["flow_affected"],
                    }
                )
                previous = row
    artifact_id = workspace.new_artifact_id()
    stage = workspace._inside(f"staging/{artifact_id}_{uuid4().hex}")
    stage.mkdir(parents=True)
    manifest = {
        "artifact_id": artifact_id,
        "tool_version": "chart.v1",
        "scope": scope.model_dump(),
        "flow_policy": FLOW_POLICY,
        "counts": counts,
        "sources": sources,
        "unit": "UNCONFIRMED_RAW_VALUE",
        "max_gap_slots": max_gap_slots,
        "trace_count": len(traces),
        "downsampled": False,
        "selection_schema": "srs-selection.v1",
        "coverage_status": "unknown"
        if not counts["observed_count"]
        else "partial"
        if counts["flow_affected_count"]
        else "complete",
        "limitations": [
            "Local cycles are not absolute time; different domains are not aligned",
            "Lines connect only adjacent source records in the same file/domain/cell/UE within the explicit gap",
            "Flow-affected records are never connected by lines",
            "Time-window queries may include values outside the box selection; exact record IDs are exported separately",
        ],
    }
    pq.write_table(
        pa.Table.from_pylist(series, schema=SERIES_SCHEMA),
        stage / "series.parquet",
        compression="zstd",
    )
    payload = {"manifest": manifest, "traces": traces, "workspace": str(workspace.root)}
    template = (
        files("srs_agent.reporting").joinpath("templates/chart.html").read_text(encoding="utf-8")
    )
    document = template.replace("@@PLOTLY@@", get_plotlyjs()).replace(
        "@@DATA@@", safe_json(payload)
    )
    (stage / "chart.html").write_text(document, encoding="utf-8")
    manifest["html_sha256"] = sha256(stage / "chart.html")
    manifest["series_sha256"] = sha256(stage / "series.parquet")
    (stage / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    destination = workspace._inside(f"artifacts/{artifact_id}")
    destination.parent.mkdir(exist_ok=True)
    stage.rename(destination)
    return {
        "artifact_id": artifact_id,
        "point_count": counts["point_count"],
        "html_path": str(destination / "chart.html"),
        "manifest_path": str(destination / "manifest.json"),
        "series_path": str(destination / "series.parquet"),
        "counts": counts,
    }
