"""Exact selected record-set summaries, verified against the original chart series."""

import re
from collections import defaultdict
from typing import Literal

import duckdb
import pyarrow as pa
from pydantic import Field

from srs_agent.agent.gate import load_evidence
from srs_agent.analysis.common import mean
from srs_agent.data.workspace import WorkspaceError
from srs_agent.schemas import Contract


class Selection(Contract):
    schema_version: Literal["srs-selection.v1"]
    artifact_id: str
    run_id: str
    metric: str
    mode: Literal["record_set"]
    record_ids: list[str] = Field(min_length=1, max_length=200000)
    windows: list[dict] = Field(default_factory=list, max_length=200000)


def summarize_selection(workspace, selection: Selection):
    manifest, digest, path = load_evidence(workspace, selection.artifact_id)
    if (
        manifest.get("tool_version") != "chart.v1"
        or manifest["scope"]["run_id"] != selection.run_id
        or manifest["scope"]["metric"] != selection.metric
    ):
        raise WorkspaceError("Selection does not match chart scope")
    ids = selection.record_ids
    if len(set(ids)) != len(ids) or any(
        not re.fullmatch(r"[0-9a-f]{64}:[1-9][0-9]*", r) for r in ids
    ):
        raise WorkspaceError("Selected record IDs must be unique valid identities")
    current = {
        m.file_id: m
        for _, _, m in workspace.sources(selection.run_id, manifest["scope"]["file_id"])
    }
    for source in manifest["sources"]:
        m = current.get(source["file_id"])
        if m is None or (m.profile.source_sha256, m.data_sha256, m.blocks_sha256) != (
            source["source_sha256"],
            source["data_sha256"],
            source["blocks_sha256"],
        ):
            raise WorkspaceError("Selection source changed")
    with duckdb.connect(config={"memory_limit": "256MB", "threads": "2"}) as connection:
        connection.register("selected", pa.table({"record_id": ids}))
        rows = (
            connection.execute(
                "SELECT s.* FROM read_parquet(?) s JOIN selected USING(record_id) ORDER BY s.record_id",
                [str(path.parent / "series.parquet")],
            )
            .fetch_arrow_table()
            .to_pylist()
        )
    if len(rows) != len(ids):
        raise WorkspaceError("Selection contains records not plotted in this chart")
    windows = defaultdict(list)
    for row in rows:
        windows[(row["file_id"], row["domain_id"], row["cell"], row["crnti"])].append(
            row["local_slot"]
        )
    values = [r["value"] for r in rows]
    return workspace.save_artifact(
        {
            "tool_version": "selection.v1",
            "grain": "record_set",
            "scope": manifest["scope"],
            "parent_artifact_id": selection.artifact_id,
            "parent_manifest_sha256": digest,
            "record_ids": sorted(ids),
            "statistics": {
                "selected_count": len(rows),
                "mean": mean(values),
                "minimum": min(values),
                "maximum": max(values),
            },
            "windows": [
                {
                    "file_id": k[0],
                    "domain_id": k[1],
                    "cell": k[2],
                    "crnti": k[3],
                    "start_slot": min(v),
                    "end_slot": max(v) + 1,
                }
                for k, v in sorted(windows.items())
            ],
            "coverage_status": manifest["coverage_status"],
            "unit": manifest["unit"],
            "sources": manifest["sources"],
            "limitations": [
                "Only exact selected plotted records are summarized; windows are recomputed, not trusted from the browser",
                "Selection is exploratory and does not establish population rates or causal effects",
            ],
        }
    )
