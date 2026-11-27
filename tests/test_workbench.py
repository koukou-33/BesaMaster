import csv
import io
import threading
import time

import httpx
import pytest

from srs_agent.analysis.selection import Selection, summarize_selection
from srs_agent.app.workbench import Workbench
from srs_agent.data.workspace import Workspace, WorkspaceError
from srs_agent.reporting.chart_html import build_chart
from srs_agent.schemas import QueryScope, Run


@pytest.fixture
def service(tmp_path):
    ws = Workspace(tmp_path / "store")
    path = tmp_path / "input.csv"
    path.write_text(
        "uwTtiCnt1,logicCellId,crnti,frmNum,subFrmNum,slotId,x\n1,1,9,0,0,0,1\n2,1,9,0,0,1,3\n3,1,9,0,1,0,8\n",
        encoding="utf-8",
    )
    ws.ingest(path, Run(run_id="r", experiment_id="e"))
    server = Workbench(ws, port=0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    with httpx.Client(base_url=server.origin, trust_env=False, timeout=15) as client:
        yield server, client
    server.shutdown()
    server.server_close()
    thread.join(timeout=5)


def test_loopback_origin_token_and_path_guards(service):
    server, client = service
    assert server.server_address[0] == "127.0.0.1"
    root = client.get("/")
    assert root.status_code == 200 and server.token in root.text
    assert client.get("/api/runs", headers={"Host": "evil.test"}).status_code == 400
    assert client.post("/api/jobs", json={}).status_code == 400
    assert (
        client.post(
            "/api/jobs",
            json={},
            headers={"X-Besa-Token": server.token, "Origin": "http://evil.test"},
        ).status_code
        == 400
    )
    assert client.get("/content/artifact/../../.env").status_code in (400, 404)
    assert client.get("/api/fields?run=r").json()["fields"] == sorted(
        ["uwTtiCnt1", "logicCellId", "crnti", "frmNum", "subFrmNum", "slotId", "x"]
    )


def test_manual_job_report_and_hash_check(service):
    server, client = service
    response = client.post(
        "/api/jobs",
        json={
            "request": {"question": "nonzero x", "run_id": "r"},
            "plan": {"actions": [{"tool": "nonzero", "metric": "x"}]},
        },
        headers={"X-Besa-Token": server.token},
    )
    assert response.status_code == 202, response.text
    job_id = response.json()["job_id"]
    for _ in range(150):
        job = next(j for j in client.get("/api/jobs").json() if j["job_id"] == job_id)
        if job["status"] not in ("PLANNING", "ANALYZING"):
            break
        time.sleep(0.05)
    assert job["status"] == "FACTS_READY", job
    report = client.get("/content/job/" + job_id)
    assert report.status_code == 200
    assert "/content/artifact/" in report.text
    assert "file:///" not in report.text
    headers = {"X-Besa-Token": server.token}
    draft = client.post(
        "/api/case-draft",
        json={"job_id": job_id, "title": "synthetic x", "conclusion": "x nonzero facts only"},
        headers=headers,
    )
    assert draft.status_code == 200
    case_id = draft.json()["case_id"]
    assert client.get("/api/knowledge?query=synthetic").json() == []
    review = client.post(
        "/api/case-review",
        json={"case_id": case_id, "revision": 1, "decision": "approve", "reviewer": "test-only"},
        headers=headers,
    )
    assert review.status_code == 200
    assert client.get("/api/knowledge?query=synthetic").json()[0]["case_id"] == case_id
    assert len(client.get("/api/case-history", params={"case_id": case_id}).json()) == 2
    handoff = client.post("/api/handoff", json={"job_id": job_id}, headers=headers)
    assert handoff.status_code == 200
    package = client.get("/content/handoff/" + handoff.json()["handoff_id"])
    assert package.status_code == 200 and package.content.startswith(b"PK")
    (server.workspace.root / "jobs" / job_id / "report.html").write_text(
        "tampered", encoding="utf-8"
    )
    assert client.get("/content/job/" + job_id).status_code == 400


def test_browser_csv_upload_and_invalid_filename(service):
    server, client = service
    content = io.StringIO()
    writer = csv.writer(content)
    writer.writerow(["uwTtiCnt1", "logicCellId", "crnti", "frmNum", "subFrmNum", "slotId", "x"])
    writer.writerow([1, 2, 9, 0, 0, 0, 99])
    params = {"filename": "uploaded.csv", "run_id": "new", "experiment_id": "new"}
    response = client.post(
        "/api/ingest",
        params=params,
        content=content.getvalue().encode(),
        headers={"X-Besa-Token": server.token, "Content-Type": "text/csv"},
    )
    assert response.status_code == 200, response.text
    assert response.json()["record_count"] == 1
    assert len(client.get("/api/runs").json()) == 2
    params["filename"] = "../escape.csv"
    assert (
        client.post(
            "/api/ingest", params=params, content=b"bad", headers={"X-Besa-Token": server.token}
        ).status_code
        == 400
    )


def test_exact_selection_ignores_forged_windows_and_rejects_other_records(service):
    server, client = service
    chart = build_chart(server.workspace, QueryScope(run_id="r", metric="x"))
    file_id = server.workspace.sources("r")[0][2].file_id
    payload = {
        "schema_version": "srs-selection.v1",
        "artifact_id": chart["artifact_id"],
        "run_id": "r",
        "metric": "x",
        "mode": "record_set",
        "record_ids": [file_id + ":1", file_id + ":3"],
        "windows": [{"start_slot": -999, "end_slot": 999999}],
    }
    result = summarize_selection(server.workspace, Selection.model_validate(payload))
    assert result["statistics"]["selected_count"] == 2
    assert result["statistics"]["mean"] == 4.5
    assert result["windows"][0]["start_slot"] == 0 and result["windows"][0]["end_slot"] == 3
    response = client.post("/api/selection", json=payload, headers={"X-Besa-Token": server.token})
    assert response.status_code == 200
    assert "record_ids" not in response.json()
    assert (
        client.get("/content/artifact/" + chart["artifact_id"] + "/chart.html").status_code == 200
    )
    payload["record_ids"] = [file_id + ":100"]
    with pytest.raises(WorkspaceError, match="not plotted"):
        summarize_selection(server.workspace, Selection.model_validate(payload))
    payload["record_ids"] = [file_id + ":1", file_id + ":1"]
    with pytest.raises(WorkspaceError, match="unique"):
        summarize_selection(server.workspace, Selection.model_validate(payload))


def test_unknown_fields_or_scope_cannot_start_manual_job(service):
    server, client = service
    response = client.post(
        "/api/jobs",
        json={
            "request": {"question": "x", "run_id": "r"},
            "plan": {"actions": [{"tool": "query", "metric": "invented"}]},
        },
        headers={"X-Besa-Token": server.token},
    )
    assert response.status_code == 400
    assert not list((server.workspace.root / "jobs").glob("*/state.json"))
