import asyncio
import hashlib
import json
from zipfile import ZipFile

import pytest

from srs_agent.agent.contracts import Action, AskRequest, Plan
from srs_agent.agent.engine import create_job, resume_job
from srs_agent.data.workspace import Workspace, WorkspaceError
from srs_agent.reporting.handoff import build_handoff
from srs_agent.schemas import Run


@pytest.fixture
def finished_job(tmp_path):
    path = tmp_path / "input.csv"
    path.write_text(
        "uwTtiCnt1,logicCellId,crnti,frmNum,subFrmNum,slotId,x\n1,1,9,0,0,0,1\n", encoding="utf-8"
    )
    ws = Workspace(tmp_path / "store")
    ws.ingest(path, Run(run_id="r", experiment_id="e"))
    job_id = create_job(
        ws,
        AskRequest(question="raw x", run_id="r"),
        Plan(actions=[Action(tool="query", metric="x")]),
    )
    result = asyncio.run(resume_job(ws, job_id))
    assert result["status"] == "FACTS_READY"
    return ws, result


def test_portable_bundle_has_verified_evidence_without_raw_data(finished_job):
    ws, job = finished_job
    result = build_handoff(ws, job["job_id"], "Confirm decoder scale; no assumptions")
    with ZipFile(result["archive_path"]) as archive:
        payload = json.loads(archive.read("handoff.json"))
        assert payload["source_code_status"] == "NOT_PROVIDED"
        assert payload["source_code_references"] == []
        assert payload["output_mode"] == "FACT_ONLY_NEED_EXPERT"
        assert len(archive.namelist()) == 3
        for evidence in payload["evidence"]:
            assert hashlib.sha256(archive.read(evidence["path"])).hexdigest() == evidence["sha256"]
        assert all(not name.endswith((".csv", ".env", ".parquet")) for name in archive.namelist())


def test_handoff_refuses_tampered_evidence(finished_job):
    ws, job = finished_job
    (ws.root / "artifacts" / (job["goals"][0]["artifact_id"] + ".json")).write_text(
        "{}", encoding="utf-8"
    )
    with pytest.raises(WorkspaceError, match="changed"):
        build_handoff(ws, job["job_id"])


def test_handoff_refuses_invalid_job_path(finished_job):
    ws, _ = finished_job
    with pytest.raises(WorkspaceError, match="Invalid job"):
        build_handoff(ws, "../outside")
