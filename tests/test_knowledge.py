import asyncio
import json
from pathlib import Path

import pytest
from typer.testing import CliRunner

from srs_agent.agent.contracts import Action, AskRequest, Plan
from srs_agent.agent.engine import create_job, resume_job
from srs_agent.app.cli import app
from srs_agent.data.workspace import Workspace, WorkspaceError
from srs_agent.knowledge.store import CaseStore
from srs_agent.schemas import Run


@pytest.fixture
def case_store(tmp_path):
    path = tmp_path / "input.csv"
    path.write_text(
        "uwTtiCnt1,logicCellId,crnti,frmNum,subFrmNum,slotId,usrRsrp\n1,1,9,0,0,0,-90\n2,1,9,0,0,1,0\n",
        encoding="utf-8",
    )
    ws = Workspace(tmp_path / "store")
    ws.ingest(path, Run(run_id="r", experiment_id="e"))
    request = AskRequest(question="usrRsrp 的原始值非零占比", run_id="r")
    job_id = create_job(ws, request, Plan(actions=[Action(tool="nonzero", metric="usrRsrp")]))
    result = asyncio.run(resume_job(ws, job_id))
    assert result["status"] == "FACTS_READY"
    store = CaseStore(ws)
    draft = store.draft(job_id, "样例原始值", "usrRsrp 原始值统计不能解释成物理生效。")
    return store, draft, result


def test_draft_not_retrieved_until_review_and_source_isolation(case_store):
    store, draft, _ = case_store
    assert store.search("usrRsrp") == []
    approved = store.review(draft["case_id"], 1, "approve", "test-reviewer", "synthetic test only")
    assert approved["revision"] == 2 and approved["status"] == "APPROVED"
    assert store.search("usrRsrp")[0]["case_id"] == draft["case_id"]
    assert store.search("样例")[0]["revision"] == 2
    assert store.search("usrRsrp", source_type="L2_537") == []
    assert store.search("usrRsrp", source_version="srs-csv.v2") == []
    assert store.search('" OR *') == []


def test_review_history_conflicts_and_revoke(case_store):
    store, draft, _ = case_store
    case_id = draft["case_id"]
    store.review(case_id, 1, "approve", "tester")
    with pytest.raises(WorkspaceError, match="changed"):
        store.review(case_id, 1, "reject", "tester")
    store.review(case_id, 2, "revoke", "tester", "wrong assumptions")
    assert store.search("usrRsrp") == []
    history = store.history(case_id)
    assert [row["status"] for row in history] == ["DRAFT", "APPROVED", "REVOKED"]
    assert history[1]["reviewer"] == "tester"
    with pytest.raises(WorkspaceError, match="transition"):
        store.review(case_id, 3, "approve", "tester")


def test_reject_does_not_make_knowledge_available(case_store):
    store, draft, _ = case_store
    store.review(draft["case_id"], 1, "reject", "tester", "insufficient context")
    assert store.search("usrRsrp") == []


def test_tampered_evidence_blocks_approval(case_store):
    store, draft, result = case_store
    artifact = store.workspace.root / "artifacts" / (result["goals"][0]["artifact_id"] + ".json")
    artifact.write_text("{}", encoding="utf-8")
    with pytest.raises(WorkspaceError, match="changed"):
        store.review(draft["case_id"], 1, "approve", "tester")
    assert store.current(draft["case_id"])["status"] == "DRAFT"


def test_stale_source_removed_from_retrieval(case_store):
    store, draft, _ = case_store
    store.review(draft["case_id"], 1, "approve", "tester")
    folder = store.workspace.sources("r")[0][1]
    (folder / "raw.csv").write_text("corrupt", encoding="utf-8")
    assert store.search("usrRsrp") == []


def test_new_job_pins_reviewed_revision_without_approving_drafts(case_store):
    store, draft, _ = case_store
    store.review(draft["case_id"], 1, "approve", "tester")
    job_id = create_job(store.workspace, AskRequest(question="分析usrRsrp", run_id="r"))
    state = json.loads(
        (store.workspace.root / "jobs" / job_id / "state.json").read_text(encoding="utf-8")
    )
    examples = state["catalog"]["approved_examples"]
    assert len(examples) == 1 and examples[0]["revision"] == 2
    store.review(draft["case_id"], 2, "revoke", "tester")
    second = create_job(store.workspace, AskRequest(question="分析usrRsrp", run_id="r"))
    assert (
        json.loads(
            (store.workspace.root / "jobs" / second / "state.json").read_text(encoding="utf-8")
        )["catalog"]["approved_examples"]
        == []
    )


def test_cli_and_explicit_review_required(case_store):
    store, draft, _ = case_store
    with pytest.raises(WorkspaceError, match="reviewer"):
        store.review(draft["case_id"], 1, "approve", "")
    result = CliRunner().invoke(
        app, ["case-history", draft["case_id"], "--workspace", str(store.workspace.root)]
    )
    assert result.exit_code == 0 and "DRAFT" in result.output
    assert Path(store.path).exists()
