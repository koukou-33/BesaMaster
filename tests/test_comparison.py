import csv

import pytest
from typer.testing import CliRunner

from srs_agent.analysis.comparison import compare_runs
from srs_agent.app.cli import app
from srs_agent.data.workspace import Workspace, WorkspaceError
from srs_agent.schemas import Run


def mount(ws, tmp_path, name, arm, values, *, repetition=1, experiment="e"):
    path = tmp_path / f"{name}.csv"
    with path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(
            ["uwTtiCnt1", "logicCellId", "crnti", "frmNum", "subFrmNum", "slotId", "metric", "rsrp"]
        )
        writer.writerows(
            [
                [f"{name}{i}", cell, 9, i // 20, i % 20 // 2, i % 2, value, rsrp]
                for i, (cell, value, rsrp) in enumerate(values)
            ]
        )
    ws.ingest(path, Run(run_id=name, experiment_id=experiment, arm=arm, repetition=repetition))
    return path


def test_common_support_removes_composition_bias(tmp_path):
    ws = Workspace(tmp_path / "store")
    mount(ws, tmp_path, "a", "A", [(1, 0, -100)] * 9 + [(2, 100, -80)] * 3)
    mount(ws, tmp_path, "b", "B", [(1, 0, -100)] * 3 + [(2, 100, -80)] * 9)
    result = compare_runs(ws, ["a"], ["b"], "metric", min_samples=2, stratify_metric="rsrp")
    assert result["pooled_difference_b_minus_a"] == 50
    assert result["common_support_difference_b_minus_a"] == 0
    assert result["common_support_group_count"] == 2
    assert result["interpretation"] == "DESCRIPTIVE_ONLY"


def test_local_difference_ranks_above_stable_group(tmp_path):
    ws = Workspace(tmp_path / "store")
    mount(ws, tmp_path, "a", "A", [(1, 10, -100)] * 5 + [(2, 10, -80)] * 5)
    mount(ws, tmp_path, "b", "B", [(1, 10, -100)] * 5 + [(2, 30, -80)] * 5)
    result = compare_runs(ws, ["a"], ["b"], "metric")
    assert result["exploratory_ranking"][0]["cell"] == "2"
    assert result["exploratory_ranking"][0]["absolute_mean_difference"] == 20
    assert result["arms"]["A"]["p50"] == 10


def test_repetition_weight_is_explicit(tmp_path):
    ws = Workspace(tmp_path / "store")
    mount(ws, tmp_path, "a1", "A", [(1, 0, 0)] * 2)
    mount(ws, tmp_path, "a2", "A", [(1, 100, 0)] * 8, repetition=2)
    mount(ws, tmp_path, "b", "B", [(1, 50, 0)] * 4)
    result = compare_runs(ws, ["a1", "a2"], ["b"], "metric", min_samples=2)
    assert result["arms"]["A"]["mean"] == 80
    assert result["equal_run_means"]["A"] == 50
    assert result["equal_run_means"]["B"] == 50


def test_sparse_unknown_strata_and_missing_metric_are_not_zero(tmp_path):
    ws = Workspace(tmp_path / "store")
    mount(ws, tmp_path, "a", "A", [(1, "", "")] * 5)
    mount(ws, tmp_path, "b", "B", [(2, 10, "")] * 5)
    result = compare_runs(ws, ["a"], ["b"], "metric", stratify_metric="rsrp")
    assert result["pooled_difference_b_minus_a"] is None
    assert result["common_support_difference_b_minus_a"] is None
    assert result["arms"]["A"]["unknown_metric_count"] == 5
    assert result["composition"]["B"]["unknown_stratum_count"] == 5
    assert compare_runs(ws, ["a"], ["b"], "missing")["arms"]["B"]["mean"] is None


def test_rejects_mixed_experiments_and_wrong_arm(tmp_path):
    ws = Workspace(tmp_path / "store")
    mount(ws, tmp_path, "a", "A", [(1, 1, 0)])
    mount(ws, tmp_path, "b", "B", [(1, 2, 0)], experiment="other")
    with pytest.raises(WorkspaceError, match="same experiment"):
        compare_runs(ws, ["a"], ["b"], "metric")
    with pytest.raises(WorkspaceError, match="distinct"):
        compare_runs(ws, ["a"], ["a"], "metric")


def test_rejects_shared_sources_and_duplicate_repetitions(tmp_path):
    ws = Workspace(tmp_path / "store")
    path = mount(ws, tmp_path, "a", "A", [(1, 1, 0)])
    ws.ingest(path, Run(run_id="b", experiment_id="e", arm="B"))
    with pytest.raises(WorkspaceError, match="duplicated"):
        compare_runs(ws, ["a"], ["b"], "metric")
    mount(ws, tmp_path, "a2", "A", [(1, 2, 0)])
    with pytest.raises(WorkspaceError, match="Repetition"):
        compare_runs(ws, ["a", "a2"], ["b"], "metric")


def test_compare_cli_and_numeric_overflow(tmp_path):
    ws = Workspace(tmp_path / "store")
    mount(ws, tmp_path, "a", "A", [(1, -1e308, 0)] * 5)
    mount(ws, tmp_path, "b", "B", [(1, 1e308, 0)] * 5)
    result = compare_runs(ws, ["a"], ["b"], "metric")
    assert result["pooled_difference_b_minus_a"] is None
    assert result["common_support_difference_b_minus_a"] is None
    cli = CliRunner().invoke(
        app,
        [
            "compare",
            "--run-a",
            "a",
            "--run-b",
            "b",
            "--metric",
            "metric",
            "--workspace",
            str(ws.root),
        ],
    )
    assert cli.exit_code == 0, cli.output
