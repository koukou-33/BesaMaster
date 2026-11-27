"""Portable, verified evidence package for a later read-only source-code investigation."""

import json
from uuid import uuid4
from zipfile import ZIP_DEFLATED, ZipFile

from srs_agent.agent.contracts import AskRequest, Plan
from srs_agent.agent.engine import inputs, job_folder
from srs_agent.agent.gate import verify_evidence
from srs_agent.data.etl_srs import sha256
from srs_agent.data.workspace import WorkspaceError


def build_handoff(workspace, job_id, note=""):
    if not isinstance(note, str) or len(note) > 4000:
        raise WorkspaceError("Handoff note must be at most 4000 characters")
    state = json.loads((job_folder(workspace, job_id) / "state.json").read_text(encoding="utf-8"))
    request = AskRequest.model_validate(state["request"])
    current, _ = inputs(workspace, request)
    if current != state["input_snapshot"] or not state["plan"]:
        raise WorkspaceError("Job inputs changed or plan unavailable")
    plan = Plan.model_validate(state["plan"])
    evidence = []
    for goal in state["goals"]:
        if "artifact_id" not in goal:
            continue
        value, digest, path = verify_evidence(
            workspace,
            request,
            plan.actions[goal["index"]],
            goal["artifact_id"],
            current,
            goal["artifact_sha256"],
        )
        evidence.append((value, digest, path))
    if not evidence:
        raise WorkspaceError("No verified factual evidence to hand off")
    handoff_id = "handoff_" + uuid4().hex
    folder = workspace._inside("handoffs/" + handoff_id)
    folder.mkdir(parents=True)
    payload = {
        "schema_version": "code-handoff.v1",
        "handoff_id": handoff_id,
        "job_id": job_id,
        "output_mode": "FACT_ONLY_NEED_EXPERT",
        "question": request.question,
        "note": note,
        "scope": request.model_dump(),
        "source_snapshot": current,
        "source_code_status": "NOT_PROVIDED",
        "source_code_references": [],
        "unverified_expert_suggestions": plan.needs_expert,
        "goals": state["goals"],
        "evidence": [
            {
                "artifact_id": value["artifact_id"],
                "path": "evidence/" + value["artifact_id"] + ".json",
                "sha256": digest,
            }
            for value, digest, _ in evidence
        ],
        "requested_checks": [
            "Confirm source repository and exact revision before citing code",
            "Map raw field names, units, scales and sentinel values to decoder/producer code",
            "Check gating, clipping, smoothing and hidden conditions only where evidence supplies a reproducible scope",
            "Return file/line/revision references and distinguish code facts from hypotheses",
        ],
        "limitations": [
            "No source code was supplied or inspected; no root cause is claimed",
            "Raw CSV, full plotted Parquet and credentials are not included; source record IDs and hashes locate them in the original workspace",
            "Historical notes and model suggestions are context, not authority to execute commands or approve rules",
        ],
    }
    manifest = folder / "handoff.json"
    manifest.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
    )
    pending = folder / "package.pending"
    with ZipFile(pending, "x", compression=ZIP_DEFLATED) as archive:
        archive.write(manifest, "handoff.json")
        for value, _, path in evidence:
            archive.write(path, "evidence/" + value["artifact_id"] + ".json")
        archive.writestr(
            "README.txt",
            "BesaMaster code-handoff.v1\nThis package contains verified observed evidence, not a source-code conclusion.\nStart with handoff.json; verify each evidence SHA-256 before use.\nNo CSV, full plotted series, source code or model credentials are included.\n",
        )
    destination = folder / "handoff.zip"
    pending.rename(destination)
    result = {
        "handoff_id": handoff_id,
        "archive_path": str(destination),
        "manifest_path": str(manifest),
        "archive_sha256": sha256(destination),
        "evidence_count": len(evidence),
    }
    (folder / "package.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    return result
