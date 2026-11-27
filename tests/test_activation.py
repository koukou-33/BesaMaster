import csv

import pytest
from typer.testing import CliRunner

from srs_agent.analysis.activation import analyze_nonzero
from srs_agent.app.cli import app
from srs_agent.data.workspace import Workspace
from srs_agent.schemas import QueryScope, Run


def workspace_with_values(tmp_path, values, *, empty_crnti=None, metric="metric"):
    path = tmp_path / "input.csv"
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(
            ["uwTtiCnt1", "logicCellId", "crnti", "frmNum", "subFrmNum", "slotId", metric]
        )
        writer.writerows(
            [
                [
                    0 if empty_crnti is not None else i,
                    1,
                    "" if i == empty_crnti else 9,
                    0,
                    i // 2,
                    i % 2,
                    v,
                ]
                for i, v in enumerate(values)
            ]
        )
    workspace = Workspace(tmp_path / "store")
    workspace.ingest(path, Run(run_id="r", experiment_id="e"))
    return workspace


def test_three_values_and_exact_tiny_nonzero(tmp_path):
    ws = workspace_with_values(tmp_path, [0, "-0", 2, "1e-400", "", "bad", "NaN", "inf"])
    result = analyze_nonzero(ws, QueryScope(run_id="r", metric="metric"))
    stats = result["statistics"]
    assert (stats["true_count"], stats["false_count"], stats["unknown_count"]) == (2, 2, 4)
    assert stats["observed_count"] == 8
    assert stats["observed_nonzero_fraction"] == 0.5
    assert stats["observed_scope_fraction"] is None
    assert result["reason_counts"] == {
        "ZERO": 2,
        "NONZERO": 2,
        "NULL": 1,
        "PARSE_FAILURE": 1,
        "NONFINITE": 2,
    }


@pytest.mark.parametrize("values", [[], ["", ""], ["bad", "NaN"]])
def test_no_known_denominator_does_not_return_zero(tmp_path, values):
    result = analyze_nonzero(
        workspace_with_values(tmp_path, values), QueryScope(run_id="r", metric="metric")
    )
    assert result["statistics"]["observed_nonzero_fraction"] is None
    assert result["statistics"]["determination_status"] == "UNKNOWN"


def test_absent_field_is_unknown(tmp_path):
    result = analyze_nonzero(
        workspace_with_values(tmp_path, [1, 2]), QueryScope(run_id="r", metric="absent")
    )
    assert result["statistics"]["unknown_count"] == 2
    assert result["reason_counts"] == {"FIELD_ABSENT": 2}


def test_flow_removes_last_nonempty_from_denominator(tmp_path):
    ws = workspace_with_values(tmp_path, [0, 1, 2], empty_crnti=2)
    stats = analyze_nonzero(ws, QueryScope(run_id="r", metric="metric"))["statistics"]
    assert (stats["false_count"], stats["true_count"], stats["excluded_flow_count"]) == (1, 0, 2)
    assert stats["observed_nonzero_fraction"] == 0
    assert stats["observed_scope_fraction"] is None
    assert stats["coverage_status"] == "partial"


def test_scope_and_cli(tmp_path):
    ws = workspace_with_values(tmp_path, [0, 1])
    stats = analyze_nonzero(ws, QueryScope(run_id="r", metric="metric", cell="other"))["statistics"]
    assert stats["observed_count"] == 0
    result = CliRunner().invoke(
        app, ["nonzero", "--run", "r", "--metric", "metric", "--workspace", str(ws.root)]
    )
    assert result.exit_code == 0, result.output
    assert '"observed_scope_fraction": 0.5' in result.output
