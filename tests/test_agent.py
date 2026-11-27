import asyncio
import csv
import json
from pathlib import Path

import pytest

from srs_agent.agent.contracts import Action, AskRequest, Plan
from srs_agent.agent.engine import cancel_job, inputs, resume_job, start_job, validate_plan
from srs_agent.agent.gate import verify_evidence
from srs_agent.agent.tools import execute_action
from srs_agent.data.workspace import Workspace, WorkspaceError
from srs_agent.schemas import Run


class Planner:
    def __init__(self, response, delay=0):
        self.response, self.delay, self.calls = response, delay, 0

    async def chat_json(self, messages):
        self.calls += 1
        assert "output_schema" in messages[-1]["content"]
        await asyncio.sleep(self.delay)
        return self.response


@pytest.fixture
def workspace(tmp_path):
    path = tmp_path / "data.csv"
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(
            ["uwTtiCnt1", "logicCellId", "crnti", "frmNum", "subFrmNum", "slotId", "x", "y"]
        )
        writer.writerows([[i, 1, 9, 0, i // 2, i % 2, i, i * 2] for i in range(10)])
    ws = Workspace(tmp_path / "store")
    ws.ingest(path, Run(run_id="r", experiment_id="e"))
    return ws


def request(**kwargs):
    return AskRequest(question="统计 x 的非零占比", run_id="r", **kwargs)


def test_real_worker_and_resume_reuse_evidence(workspace):
    planner = Planner(
        {"actions": [{"tool": "nonzero", "metric": "x"}, {"tool": "chart", "metric": "x"}]}
    )
    first = asyncio.run(start_job(workspace, request(), planner))
    assert first["status"] == "FACTS_READY", first
    assert len(first["goals"]) == 2
    assert all(goal["status"] == "VERIFIED_FACTS" for goal in first["goals"])
    assert "0.9" in Path(first["report_path"]).read_text(encoding="utf-8")
    second = asyncio.run(resume_job(workspace, first["job_id"]))
    assert second["status"] == "FACTS_READY"
    assert [g["artifact_id"] for g in first["goals"]] == [g["artifact_id"] for g in second["goals"]]
    assert planner.calls == 1


@pytest.mark.parametrize(
    "response",
    [
        {"actions": [{"tool": "shell", "metric": "x"}]},
        {"actions": [{"tool": "query", "metric": "x", "run_id": "other"}]},
        {"actions": [{"tool": "query", "metric": "invented"}]},
        {
            "actions": [
                {"tool": "query", "metric": "x"},
                {"tool": "query", "metric": "x", "window": 10},
            ]
        },
        {"actions": []},
    ],
)
def test_invalid_or_early_finish_plans_never_run(workspace, response):
    result = asyncio.run(start_job(workspace, request(), Planner(response)))
    assert result["status"] == "FAILED"
    assert not result["goals"]
    assert not (workspace.root / "artifacts").exists()


def test_no_progress_and_budget_are_not_verified(workspace):
    planner = Planner({"actions": []})
    first = asyncio.run(start_job(workspace, request(), planner))
    asyncio.run(resume_job(workspace, first["job_id"], planner))
    final = asyncio.run(resume_job(workspace, first["job_id"], planner))
    assert final["status"] == "NO_PROGRESS" and planner.calls == 2
    timeout = asyncio.run(
        start_job(
            workspace,
            request(budget_seconds=1),
            Planner({"actions": [{"tool": "query", "metric": "x"}]}, delay=2),
        )
    )
    assert timeout["status"] == "BUDGET_EXHAUSTED"
    assert not timeout["goals"]


def test_gate_rejects_wrong_scope_unit_parameters_and_tampering(workspace):
    req = request()
    action = Action(tool="nonzero", metric="x")
    value = execute_action(workspace, req, action)
    snapshot, _ = inputs(workspace, req)
    _, digest, path = verify_evidence(workspace, req, action, value["artifact_id"], snapshot)
    with pytest.raises(WorkspaceError, match="scope"):
        verify_evidence(workspace, request(cell="2"), action, value["artifact_id"], snapshot)
    value["unit"] = "invented"
    path.write_text(json.dumps(value), encoding="utf-8")
    with pytest.raises(WorkspaceError, match="unit"):
        verify_evidence(workspace, req, action, value["artifact_id"], snapshot)
    with pytest.raises(WorkspaceError, match="changed"):
        verify_evidence(workspace, req, action, value["artifact_id"], snapshot, digest)
    action = Action(tool="coupling", metric="x", metric_y="y", max_lag_slots=1)
    result = execute_action(workspace, req, action)
    with pytest.raises(WorkspaceError, match="parameter"):
        verify_evidence(
            workspace,
            req,
            action.model_copy(update={"max_lag_slots": 2}),
            result["artifact_id"],
            snapshot,
        )


def test_different_source_snapshot_rejected(workspace):
    req = request()
    action = Action(tool="query", metric="x")
    result = execute_action(workspace, req, action)
    snapshot, _ = inputs(workspace, req)
    snapshot[0]["data_sha256"] = "invalid"
    with pytest.raises(WorkspaceError, match="source"):
        verify_evidence(workspace, req, action, result["artifact_id"], snapshot)


def test_cancel_planning_and_resume(workspace):
    async def scenario():
        planner = Planner({"actions": [{"tool": "query", "metric": "x"}]}, delay=0.2)
        task = asyncio.create_task(start_job(workspace, request(), planner))
        while (
            not list((workspace.root / "jobs").glob("*/state.json"))
            if (workspace.root / "jobs").exists()
            else True
        ):
            await asyncio.sleep(0.01)
        folder = next((workspace.root / "jobs").iterdir())
        cancel_job(workspace, folder.name)
        result = await task
        assert result["status"] == "CANCELLED"
        resumed = await resume_job(
            workspace, result["job_id"], Planner({"actions": [{"tool": "query", "metric": "x"}]})
        )
        assert resumed["status"] == "FACTS_READY"

    asyncio.run(scenario())


def test_expert_notes_and_injection_are_escaped(workspace):
    req = request()
    plan = Planner({"actions": [], "needs_expert": ['<script>alert("bad")</script>请确认字段单位']})
    result = asyncio.run(start_job(workspace, req, plan))
    assert result["status"] == "NEEDS_EXPERT"
    report = Path(result["report_path"]).read_text(encoding="utf-8")
    assert "<script>" not in report and "&lt;script&gt;" in report


def test_ab_cannot_request_unbound_single_run_tools(workspace):
    req = AskRequest(question="compare", runs_a=["a"], runs_b=["b"])
    with pytest.raises(WorkspaceError, match="pinned"):
        validate_plan(Plan(actions=[Action(tool="query", metric="x")]), req, {"fields": ["x"]})


def test_missing_receipt_after_publication_reuses_same_artifact(workspace):
    from srs_agent.agent.engine import save_state

    result = asyncio.run(
        start_job(workspace, request(), Planner({"actions": [{"tool": "nonzero", "metric": "x"}]}))
    )
    checkpoint = Path(result["checkpoint_path"])
    state = json.loads(checkpoint.read_text(encoding="utf-8"))
    identity = state["goals"][0].pop("artifact_id")
    state["goals"][0].pop("artifact_sha256")
    state["goals"][0]["status"] = "PENDING"
    (checkpoint.parent / "result-0.json").unlink()
    save_state(checkpoint.parent, state)
    resumed = asyncio.run(resume_job(workspace, result["job_id"]))
    assert resumed["goals"][0]["artifact_id"] == identity
    assert len(list((workspace.root / "artifacts").glob("*.json"))) == 1


def test_changed_artifact_on_resume_is_unverified(workspace):
    result = asyncio.run(
        start_job(workspace, request(), Planner({"actions": [{"tool": "nonzero", "metric": "x"}]}))
    )
    artifact = workspace.root / "artifacts" / (result["goals"][0]["artifact_id"] + ".json")
    value = json.loads(artifact.read_text(encoding="utf-8"))
    value["statistics"]["true_count"] = 999
    artifact.write_text(json.dumps(value), encoding="utf-8")
    resumed = asyncio.run(resume_job(workspace, result["job_id"]))
    assert resumed["status"] == "FAILED"
    assert resumed["goals"][0]["status"] == "UNVERIFIED"


def test_cancel_tool_then_resume_without_replanning(workspace):
    async def scenario():
        task = asyncio.create_task(
            start_job(
                workspace, request(), Planner({"actions": [{"tool": "nonzero", "metric": "x"}]})
            )
        )
        while True:
            paths = list((workspace.root / "jobs").glob("*/state.json"))
            if paths:
                state = json.loads(paths[0].read_text(encoding="utf-8"))
                if state["goals"] and state["goals"][0]["status"] == "RUNNING":
                    cancel_job(workspace, state["job_id"])
                    break
            await asyncio.sleep(0.01)
        result = await task
        assert result["status"] == "CANCELLED"
        resumed = await resume_job(workspace, result["job_id"])
        assert resumed["status"] == "FACTS_READY"
        assert resumed["model_calls"] == 1

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "action",
    [
        {"tool": "query", "metric": "x"},
        {"tool": "changes", "metric": "x", "window": 2},
        {"tool": "coupling", "metric": "x", "metric_y": "y", "max_lag_slots": 1},
    ],
)
def test_analysis_registry_worker_gate_roundtrip(workspace, action):
    result = asyncio.run(start_job(workspace, request(), Planner({"actions": [action]})))
    assert result["status"] == "FACTS_READY", result


def test_ab_registry_and_default_float_fingerprint_roundtrip(workspace, tmp_path):
    for name, shift in (("A", 0), ("B", 10)):
        path = tmp_path / f"{name}.csv"
        with path.open("w", newline="", encoding="utf-8") as stream:
            writer = csv.writer(stream)
            writer.writerow(
                ["uwTtiCnt1", "logicCellId", "crnti", "frmNum", "subFrmNum", "slotId", "x"]
            )
            writer.writerows([[i, 1, 9, 0, i // 2, i % 2, i + shift] for i in range(10)])
        workspace.ingest(path, Run(run_id=name, experiment_id="ab", arm=name))
    req = AskRequest(question="Compare x", runs_a=["A"], runs_b=["B"])
    result = asyncio.run(
        start_job(workspace, req, Planner({"actions": [{"tool": "compare", "metric": "x"}]}))
    )
    assert result["status"] == "FACTS_READY", result
    assert asyncio.run(resume_job(workspace, result["job_id"]))["status"] == "FACTS_READY"
