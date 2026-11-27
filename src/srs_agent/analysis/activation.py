"""Exact decimal nonzero predicate; no undocumented business activation rules."""

from collections import Counter, defaultdict
from decimal import Decimal, InvalidOperation

import duckdb

from srs_agent.data.query import FLOW_POLICY, prepare_metric_query
from srs_agent.data.workspace import Workspace
from srs_agent.schemas import QueryScope


def classify(row):
    if row["flow_excluded"]:
        return "EXCLUDED", "FLOW_CTRL"
    if row["field_status"] == "FIELD_ABSENT":
        return "UNKNOWN", "FIELD_ABSENT"
    if row["raw_value"] is None:
        return "UNKNOWN", "NULL"
    try:
        number = Decimal(row["raw_value"])
    except InvalidOperation:
        return "UNKNOWN", "PARSE_FAILURE"
    if not number.is_finite():
        return "UNKNOWN", "NONFINITE"
    return ("TRUE", "NONZERO") if number != 0 else ("FALSE", "ZERO")


def summarize(counts, affected):
    true, false, unknown, excluded = (counts[k] for k in ("TRUE", "FALSE", "UNKNOWN", "EXCLUDED"))
    eligible = true + false + unknown
    observed = eligible + excluded
    return {
        "observed_count": observed,
        "eligible_count": eligible,
        "true_count": true,
        "false_count": false,
        "unknown_count": unknown,
        "excluded_flow_count": excluded,
        "flow_affected_count": affected,
        "known_denominator": true + false,
        "observed_nonzero_fraction": true / (true + false) if true + false else None,
        "observed_scope_fraction": true / observed
        if observed and not unknown and not affected
        else None,
        "coverage_status": "unknown" if not observed else "partial" if affected else "complete",
        "determination_status": "UNKNOWN"
        if not true + false
        else "PARTIAL"
        if unknown or affected
        else "DETERMINATE",
    }


def analyze_nonzero(workspace: Workspace, scope: QueryScope) -> dict:
    base, params, sources = prepare_metric_query(workspace, scope, allow_missing=True)
    totals, reasons, affected = Counter(), Counter(), 0
    groups, group_affected, samples = defaultdict(Counter), Counter(), defaultdict(list)
    with duckdb.connect(config={"memory_limit": "256MB", "threads": "2"}) as connection:
        reader = connection.execute(
            base + "SELECT * FROM scoped ORDER BY file_id, _row_id", params
        ).fetch_record_batch(4096)
        for batch in reader:
            for row in batch.to_pylist():
                state, reason = classify(row)
                totals[state] += 1
                reasons[reason] += 1
                affected += int(row["flow_affected"])
                key = (row["file_id"], row["_cell"])
                groups[key][state] += 1
                group_affected[key] += int(row["flow_affected"])
                if len(samples[state]) < 5:
                    samples[state].append(
                        {
                            "record_id": row["_record_id"],
                            "raw_value": row["raw_value"],
                            "reason": reason,
                        }
                    )
    return workspace.save_artifact(
        {
            "tool_version": "nonzero.v1",
            "evidence_kind": "activation_summary",
            "scope": scope.model_dump(),
            "grain": "record",
            "predicate": "finite_decimal_raw_value != 0",
            "flow_policy": FLOW_POLICY,
            "statistics": summarize(totals, affected),
            "reason_counts": dict(reasons),
            "groups": [
                {"file_id": k[0], "cell": k[1], **summarize(v, group_affected[k])}
                for k, v in sorted(groups.items())
            ],
            "sample_rows": dict(samples),
            "sources": sources,
            "unit": "UNCONFIRMED_RAW_VALUE",
            "limitations": [
                "Raw numeric nonzero is not confirmed business activation; units, sentinels and feature prerequisites are unknown",
                "Observed fraction uses TRUE+FALSE only; UNKNOWN and flow-excluded records are separate",
                "Observed scope fraction is withheld for unknown values or flow-affected scope; no population inference",
                "FALSE means numeric zero only; causal off-reasons and 180s session rules are not inferred",
                "Different files may contain overlapping events; records are not event-deduplicated",
            ],
        }
    )
