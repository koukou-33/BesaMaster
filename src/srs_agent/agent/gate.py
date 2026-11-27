"""An evidence ID is insufficient: check bytes, scope, version and source identity."""

import json
import re

from srs_agent.agent.tools import VERSIONS, action_parameters, bind_scope
from srs_agent.data.etl_srs import sha256
from srs_agent.data.query import FLOW_POLICY
from srs_agent.data.workspace import WorkspaceError


def load_evidence(workspace, artifact_id, expected_hash=None):
    if not re.fullmatch(r"art_[0-9a-f]{32}", artifact_id):
        raise WorkspaceError("Invalid artifact identity")
    path = workspace._inside(f"artifacts/{artifact_id}.json")
    if not path.is_file():
        path = workspace._inside(f"artifacts/{artifact_id}/manifest.json")
    if expected_hash and sha256(path) != expected_hash:
        raise WorkspaceError("Evidence changed since checkpoint")
    value = json.loads(path.read_text(encoding="utf-8"))
    if value.get("artifact_id") != artifact_id:
        raise WorkspaceError("Evidence identity mismatch")
    if value.get("tool_version") == "chart.v1":
        for name, key in (("chart.html", "html_sha256"), ("series.parquet", "series_sha256")):
            if sha256(path.parent / name) != value.get(key):
                raise WorkspaceError("Chart evidence integrity failed")
    return value, sha256(path), path


def verify_evidence(workspace, request, action, artifact_id, snapshot, expected_hash=None):
    value, digest, path = load_evidence(workspace, artifact_id, expected_hash)
    if value.get("tool_version") != VERSIONS[action.tool] or value.get("scope") != bind_scope(
        request, action
    ):
        raise WorkspaceError("Evidence tool or scope mismatch")
    if value.get("unit") != "UNCONFIRMED_RAW_VALUE" or value.get("flow_policy") != FLOW_POLICY:
        raise WorkspaceError("Evidence unit or flow policy mismatch")
    if action.tool in ("nonzero", "compare") and value.get("grain") != "record":
        raise WorkspaceError("Evidence grain mismatch")
    parameters = action_parameters(action)
    if action.tool == "changes":
        parameters["window_records"] = parameters.pop("window")
        parameters["min_delta_raw"] = parameters.pop("min_delta")
    actual = value if action.tool == "chart" else value.get("parameters", {})
    if any(actual.get(k) != v for k, v in parameters.items()):
        raise WorkspaceError("Evidence parameter mismatch")
    groups = value["sources"].values() if isinstance(value["sources"], dict) else [value["sources"]]
    expected = {(s["run_id"], s["file_id"]): s for s in snapshot}
    groups = list(groups)
    if action.tool == "coupling" and (
        not value["sources"].get("x")
        or not value["sources"].get("y")
        or (action.third_metric and not value["sources"].get("third"))
    ):
        raise WorkspaceError("Evidence missing metric provenance")
    for sources in groups:
        seen = set()
        for source in sources:
            key = (source.get("run_id", request.run_id), source["file_id"])
            if key not in expected or any(
                source[k] != expected[key][k]
                for k in ("source_sha256", "data_sha256", "blocks_sha256", "parser_version")
            ):
                raise WorkspaceError("Evidence source mismatch")
            seen.add(key)
        if sources and seen != set(expected):
            raise WorkspaceError("Evidence omits requested sources")
    if not value["sources"]:
        raise WorkspaceError("Evidence has no provenance")
    if action.tool == "nonzero":
        s = value["statistics"]
        if (
            s["observed_count"]
            != sum(
                s[k] for k in ("true_count", "false_count", "unknown_count", "excluded_flow_count")
            )
            or s["known_denominator"] != s["true_count"] + s["false_count"]
        ):
            raise WorkspaceError("Evidence denominator conservation failed")
    return value, digest, path


def conclusion_state(action, evidence):
    """VERIFIED_FACTS means computed observed facts, never a physical conclusion."""
    if action.tool == "chart":
        known = evidence["counts"]["point_count"]
    elif action.tool == "coupling":
        known = any(s["best_exploratory_lag"] is not None for s in evidence["segments"])
    elif action.tool == "compare":
        known = evidence["common_support_group_count"]
    elif action.tool == "nonzero":
        known = evidence["statistics"]["known_denominator"]
    else:
        known = evidence["statistics"]["numeric_count"]
    if action.tool == "changes":
        known = any(s["features"]["count"] >= 2 * action.window for s in evidence["segments"])
    return "VERIFIED_FACTS" if known else "INDETERMINATE"
