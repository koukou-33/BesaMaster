"""Parameterized raw-value summaries and source-record drilldown."""

import math
import re

import duckdb

from srs_agent.data.workspace import Workspace, WorkspaceError
from srs_agent.schemas import QueryScope

FLOW_POLICY = "tlv_trim_last_nonempty.v1"


def prepare_metric_query(workspace: Workspace, scope: QueryScope, *, allow_missing=False):
    """Return the same scoped rows and TLV eligibility to statistics and charts."""
    if (scope.start_slot is not None or scope.end_slot is not None) and not scope.domain_id:
        raise WorkspaceError("Slot filters require a domain ID; local cycles cannot be mixed")
    if (
        scope.start_slot is not None
        and scope.end_slot is not None
        and scope.start_slot >= scope.end_slot
    ):
        raise WorkspaceError("Slot interval must be nonempty and left-closed/right-open")
    sources = workspace.sources(scope.run_id, scope.file_id)
    selects, parameters, provenance = [], [], []
    found = False
    for original_name, folder, manifest in sources:
        column = next(
            (c for c in manifest.profile.columns if c.selected and c.name == scope.metric), None
        )
        found |= column is not None
        state = "FIELD_ABSENT" if column is None else column.status
        expression = (
            f'd."c_{column.position}"'
            if column and column.position in manifest.stored_positions
            else "CAST(NULL AS VARCHAR)"
        )
        selects.append(
            f"SELECT d._record_id, d._row_id, d._cell, d._crnti, d._domain, d._slot, d._time_status, "
            f"? AS file_id, ? AS field_status, {expression} AS raw_value, "
            "b.empty_count > 0 AS flow_affected, "
            "(b.empty_count > 0 AND (b.last_nonempty_row IS NULL "
            "OR d._row_id >= b.last_nonempty_row OR d._crnti='')) AS flow_excluded "
            "FROM read_parquet(?) d JOIN read_parquet(?) b ON d._block=b._block"
        )
        parameters.extend(
            [manifest.file_id, state, str(folder / "data.parquet"), str(folder / "blocks.parquet")]
        )
        provenance.append(
            {
                "file_id": manifest.file_id,
                "original_name": original_name,
                "source_sha256": manifest.profile.source_sha256,
                "data_sha256": manifest.data_sha256,
                "blocks_sha256": manifest.blocks_sha256,
                "parser_version": manifest.parser_version,
                "source_type": manifest.source_type,
                "field_status": state,
                "column_position": column.position if column else None,
            }
        )
    if not found and not allow_missing:
        raise WorkspaceError("Requested metric is absent from every mounted source")
    conditions = []
    for column, value, operator in [
        ("_cell", scope.cell, "="),
        ("_crnti", scope.crnti, "="),
        ("_domain", scope.domain_id, "="),
        ("_slot", scope.start_slot, ">="),
        ("_slot", scope.end_slot, "<"),
    ]:
        if value is not None:
            conditions.append(f"{column} {operator} ?")
            parameters.append(value)
    where = " AND ".join(conditions) or "TRUE"
    base = (
        "WITH combined AS (" + " UNION ALL ".join(selects) + "), scoped AS ("
        "SELECT *, TRY_CAST(raw_value AS DOUBLE) AS number FROM combined WHERE " + where + ") "
    )
    return base, parameters, provenance


def query_metric(workspace: Workspace, scope: QueryScope, limit: int = 6) -> dict:
    if not 1 <= limit <= 50:
        raise WorkspaceError("Sample limit must be in 1..50")
    base, parameters, provenance = prepare_metric_query(workspace, scope)
    aggregate = """
    SELECT count(*) AS observed_count,
      count(*) FILTER (WHERE flow_affected) AS flow_affected_count,
      count(*) FILTER (WHERE flow_excluded) AS flow_excluded_count,
      count(*) FILTER (WHERE NOT flow_excluded) AS eligible_count,
      count(*) FILTER (WHERE NOT flow_excluded AND field_status='FIELD_ABSENT') AS field_absent_count,
      count(*) FILTER (WHERE NOT flow_excluded AND field_status<>'FIELD_ABSENT' AND raw_value IS NULL) AS null_count,
      count(*) FILTER (WHERE NOT flow_excluded AND raw_value IS NOT NULL AND number IS NULL) AS parse_failure_count,
      count(*) FILTER (WHERE NOT flow_excluded AND number IS NOT NULL AND NOT isfinite(number)) AS nonfinite_count,
      count(*) FILTER (WHERE NOT flow_excluded AND isfinite(number)) AS numeric_count,
      count(*) FILTER (WHERE _time_status='invalid') AS invalid_time_count,
      min(number) FILTER (WHERE NOT flow_excluded AND isfinite(number)) AS minimum,
      max(number) FILTER (WHERE NOT flow_excluded AND isfinite(number)) AS maximum,
      avg(number) FILTER (WHERE NOT flow_excluded AND isfinite(number)) AS arithmetic_mean
    FROM scoped
    """
    with duckdb.connect(config={"memory_limit": "256MB", "threads": "2"}) as connection:
        cursor = connection.execute(base + aggregate, parameters)
        stats = dict(zip([c[0] for c in cursor.description], cursor.fetchone(), strict=True))
        cursor = connection.execute(
            base + "SELECT _record_id AS record_id, file_id, _row_id AS file_row_id, "
            "_cell AS cell, _domain AS domain_id, _slot AS local_slot, _time_status AS time_status, "
            "raw_value, flow_affected, flow_excluded FROM scoped ORDER BY file_id, _row_id LIMIT ?",
            parameters + [limit],
        )
        names = [c[0] for c in cursor.description]
        samples = [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
    overflow = []
    for name in ("minimum", "maximum", "arithmetic_mean"):
        if stats[name] is not None and not math.isfinite(stats[name]):
            overflow.append(name)
            stats[name] = None
    return workspace.save_artifact(
        {
            "tool_version": "query-metric.v2",
            "scope": scope.model_dump(),
            "flow_policy": FLOW_POLICY,
            "statistics_basis": "observed_retained_records",
            "coverage_status": "unknown"
            if stats["observed_count"] == 0
            else "partial"
            if stats["flow_affected_count"]
            else "complete",
            "coverage_basis": "User default no-flow policy within requested file scope only",
            "unit": "UNCONFIRMED_RAW_VALUE",
            "statistics": stats,
            "numeric_overflow": overflow,
            "sources": provenance,
            "sample_rows": samples,
            "limitations": [
                "No source-specific unit scaling or sentinel rules have been confirmed",
                "Affected TLV blocks exclude the last nonempty crnti record and all following records; empty crnti records are also ineligible",
                "No SFN unwrapping, cross-file time alignment or overlapping-event deduplication",
                "Counts and arithmetic statistics describe observed records, not population rates",
            ],
        }
    )


def explain_record(workspace: Workspace, run_id: str, record_id: str, include_empty=False) -> dict:
    match = re.fullmatch(r"([0-9a-f]{64}):([1-9][0-9]*)", record_id)
    if not match:
        raise WorkspaceError("Record ID must be a file ID followed by :logical-row-number")
    file_id, row_text = match.groups()
    name, folder, manifest = workspace.sources(run_id, file_id)[0]
    row_id = int(row_text)
    if row_id > manifest.profile.record_count:
        raise WorkspaceError("Record does not exist in source")
    with duckdb.connect(config={"memory_limit": "256MB", "threads": "2"}) as connection:
        cursor = connection.execute(
            "SELECT d._row_id AS file_row_id, d._text_start AS text_line_start, "
            "d._text_end AS text_line_end, d._cell AS cell, d._crnti AS crnti, d._domain AS domain_id, "
            "d._slot AS local_slot, d._time_status AS time_status, "
            "b.start_row AS block_start_row, b.end_row AS block_end_row, "
            "b.last_nonempty_row, b.empty_count AS block_empty_crnti_count "
            "FROM read_parquet(?) d JOIN read_parquet(?) b ON d._block=b._block WHERE d._record_id=?",
            [str(folder / "data.parquet"), str(folder / "blocks.parquet"), record_id],
        )
        record = cursor.fetchone()
        if record is None:
            raise WorkspaceError("Record missing from stored table")
        coordinates = dict(zip([c[0] for c in cursor.description], record, strict=True))
    raw = workspace.raw_lookup.read(
        folder / "raw.csv",
        manifest.profile.encoding,
        manifest.profile.source_sha256,
        coordinates["text_line_start"],
    )
    raw_cells = [
        {
            "position": c.position,
            "name": c.name,
            "value": raw[c.position - 1],
            "selected": c.selected,
            "stored": c.position in manifest.stored_positions,
        }
        for c in manifest.profile.columns
        if include_empty or raw[c.position - 1].strip()
    ]
    eligible = coordinates["block_empty_crnti_count"] == 0 or (
        coordinates["last_nonempty_row"] is not None
        and row_id < coordinates["last_nonempty_row"]
        and bool(coordinates["crnti"])
    )
    return {
        "run_id": run_id,
        "file_id": file_id,
        "record_id": record_id,
        "source_name": name,
        "source_sha256": manifest.profile.source_sha256,
        "coordinates": coordinates,
        "raw_cells": raw_cells,
        "omitted_empty_cells": manifest.profile.raw_column_count - len(raw_cells),
        "flow_policy": FLOW_POLICY,
        "query_eligible": eligible,
        "flow_row_status": "RETAINED" if eligible else "INVALID_FLOW_CTRL",
    }
