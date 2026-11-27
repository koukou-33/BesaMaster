"""Explicit tool registry and deterministic scope binding."""

import hashlib
import json

from srs_agent.agent.contracts import Action, AskRequest
from srs_agent.analysis.activation import analyze_nonzero
from srs_agent.analysis.changes import detect_changes
from srs_agent.analysis.comparison import compare_runs
from srs_agent.analysis.coupling import analyze_coupling
from srs_agent.data.query import query_metric
from srs_agent.schemas import QueryScope

VERSIONS = {
    "query": "query-metric.v2",
    "nonzero": "nonzero.v1",
    "compare": "compare.v1",
    "changes": "changes.v1",
    "coupling": "coupling.v1",
    "chart": "chart.v1",
}


def bind_scope(request: AskRequest, action: Action):
    if action.tool == "compare":
        return {
            "runs_a": request.runs_a,
            "runs_b": request.runs_b,
            "metric": action.metric,
            "cell": request.cell,
            "crnti": request.crnti,
        }
    return QueryScope(
        run_id=request.run_id,
        metric=action.metric,
        cell=request.cell,
        crnti=request.crnti,
        file_id=request.file_id,
        domain_id=request.domain_id,
        start_slot=request.start_slot,
        end_slot=request.end_slot,
    ).model_dump()


def action_parameters(action):
    fields = {
        "query": (),
        "nonzero": (),
        "chart": ("max_gap_slots",),
        "compare": ("stratify_metric", "bin_width", "min_samples"),
        "changes": ("window", "min_delta", "max_gap_slots"),
        "coupling": ("metric_y", "third_metric", "max_lag_slots", "min_pairs", "max_gap_slots"),
    }
    return {field: getattr(action, field) for field in fields[action.tool]}


def fingerprint(request, action):
    return hashlib.sha256(
        json.dumps(
            {
                "tool": action.tool,
                "parameters": action_parameters(action),
                "scope": bind_scope(request, action),
            },
            sort_keys=True,
        ).encode()
    ).hexdigest()


def execute_action(workspace, request, action):
    scope = bind_scope(request, action)
    if action.tool == "compare":
        return compare_runs(
            workspace,
            **scope,
            stratify_metric=action.stratify_metric,
            bin_width=action.bin_width,
            min_samples=action.min_samples,
        )
    scope = QueryScope.model_validate(scope)
    if action.tool == "query":
        return query_metric(workspace, scope)
    if action.tool == "nonzero":
        return analyze_nonzero(workspace, scope)
    if action.tool == "changes":
        return detect_changes(
            workspace,
            scope,
            window=action.window,
            min_delta=action.min_delta,
            max_gap_slots=action.max_gap_slots,
        )
    if action.tool == "coupling":
        return analyze_coupling(
            workspace,
            scope,
            action.metric_y,
            third_metric=action.third_metric,
            max_lag_slots=action.max_lag_slots,
            min_pairs=action.min_pairs,
            max_gap_slots=action.max_gap_slots,
        )
    from srs_agent.reporting.chart_html import build_chart

    return build_chart(workspace, scope, max_gap_slots=action.max_gap_slots)
