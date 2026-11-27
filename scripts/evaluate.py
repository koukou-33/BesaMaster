"""Run synthetic golden cases through persisted plans, real workers, gates and reports.

python scripts/evaluate.py --output workspace_storage/eval-new
No model API is called. A new output directory is required.
"""

import argparse
import asyncio
import csv
import json
import math
import platform
import sys
import time
from pathlib import Path

from srs_agent.agent.contracts import Action, AskRequest, Plan
from srs_agent.agent.engine import create_job, resume_job
from srs_agent.agent.gate import load_evidence
from srs_agent.data.workspace import Workspace, WorkspaceError
from srs_agent.schemas import Run


def fixture(workspace, folder, case, name, values, arm, cells=None):
    path = folder / f"{name}.csv"
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(
            ["uwTtiCnt1", "logicCellId", "crnti", "frmNum", "subFrmNum", "slotId", "x", "y"]
        )
        for i, value in enumerate(values):
            slot = case.get("slots", list(range(len(values))))[i]
            other = case.get("other_values", values)[i]
            writer.writerow(
                [
                    str(case.get("blocks", list(range(len(values))))[i]) + name,
                    (cells or [1] * len(values))[i],
                    case.get("crntis", [9] * len(values))[i],
                    slot // 20,
                    slot % 20 // 2,
                    slot % 2,
                    value,
                    other,
                ]
            )
    workspace.ingest(path, Run(run_id=name, experiment_id="golden", arm=arm))


def value_at(value, path):
    for part in path.split("."):
        value = value[int(part)] if isinstance(value, list) else value[part]
    return value


async def evaluate(output):
    cases_path = Path(__file__).resolve().parents[1] / "tests/golden/cases.json"
    cases = json.loads(cases_path.read_text(encoding="utf-8"))
    output.mkdir(parents=True, exist_ok=False)
    results = []
    started = time.perf_counter()
    for case in cases:
        folder = output / case["id"]
        folder.mkdir()
        workspace = Workspace(folder / "store")
        tick = time.perf_counter()
        try:
            ab = case["tool"] == "compare"
            fixture(
                workspace,
                folder,
                case,
                "A" if ab else "run",
                case["values"],
                "A" if ab else "SINGLE",
                case.get("cells"),
            )
            if ab:
                fixture(workspace, folder, case, "B", case["values_b"], "B", case.get("cells_b"))
            request = AskRequest(
                question="Synthetic golden: " + case["id"],
                run_id=None if ab else "run",
                runs_a=["A"] if ab else [],
                runs_b=["B"] if ab else [],
                cell=case.get("cell_filter"),
            )
            action = Action(
                tool=case["tool"], metric=case.get("metric", "x"), **case.get("parameters", {})
            )
            try:
                job_id = create_job(workspace, request, Plan(actions=[action]))
            except WorkspaceError:
                if not case.get("reject_plan"):
                    raise
                result = {"status": "REJECTED_AS_EXPECTED"}
            else:
                assert not case.get("reject_plan"), "Invalid plan was accepted"
                result = await resume_job(workspace, job_id)
                assert result["status"] == case.get("status", "FACTS_READY"), result["status"]
                goal = result["goals"][0]
                value, _, _ = load_evidence(workspace, goal["artifact_id"], goal["artifact_sha256"])
                for path, expected in case["expected"].items():
                    actual = value_at(value, path)
                    assert (
                        math.isclose(actual, expected, rel_tol=1e-9, abs_tol=1e-12)
                        if isinstance(expected, float)
                        else actual == expected
                    ), f"{path}: {actual!r} != {expected!r}"
                assert Path(result["report_path"]).is_file()
                assert result["model_calls"] == 0
            entry = {
                "id": case["id"],
                "passed": True,
                "stop_status": result["status"],
                "seconds": time.perf_counter() - tick,
            }
        except (
            ValueError,
            OSError,
            RuntimeError,
            AssertionError,
            KeyError,
            IndexError,
            TypeError,
        ) as error:
            entry = {
                "id": case["id"],
                "passed": False,
                "error": str(error),
                "seconds": time.perf_counter() - tick,
            }
        results.append(entry)
        print(f"{case['id']}: {'PASS' if entry['passed'] else 'FAIL'}", flush=True)
    report = {
        "suite": "synthetic-golden.v1",
        "case_count": len(results),
        "passed": sum(r["passed"] for r in results),
        "seconds": time.perf_counter() - started,
        "python": platform.python_version(),
        "platform": platform.platform(),
        "model_calls": 0,
        "cases": results,
        "limitations": [
            "Synthetic correctness checks are not real baseband business validation",
            "No causal or physical accuracy claim; unresolved domain rules remain pending",
            "Model planning quality is tested separately; this suite pins deterministic plans",
        ],
    }
    (output / "results.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps({k: v for k, v in report.items() if k != "cases"}, ensure_ascii=False))
    return report["passed"] == report["case_count"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()
    sys.exit(0 if asyncio.run(evaluate(arguments.output.resolve())) else 1)
