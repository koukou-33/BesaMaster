import csv
import random

import pytest
from typer.testing import CliRunner

from srs_agent.analysis.changes import detect_changes
from srs_agent.analysis.coupling import analyze_coupling, correlation
from srs_agent.app.cli import app
from srs_agent.data.workspace import Workspace, WorkspaceError
from srs_agent.schemas import QueryScope, Run


def fixture(tmp_path, values, ys=None, *, slots=None, cells=None, crntis=None, ttis=None):
    path = tmp_path / "input.csv"
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(
            ["uwTtiCnt1", "logicCellId", "crnti", "frmNum", "subFrmNum", "slotId", "x", "y", "z"]
        )
        for i, value in enumerate(values):
            slot = slots[i] if slots is not None else i
            writer.writerow(
                [
                    ttis[i] if ttis else i,
                    cells[i] if cells else 1,
                    crntis[i] if crntis else 9,
                    slot // 20,
                    slot % 20 // 2,
                    slot % 2,
                    value,
                    ys[i] if ys is not None else value,
                    i,
                ]
            )
    ws = Workspace(tmp_path / "store")
    ws.ingest(path, Run(run_id="r", experiment_id="e"))
    return ws, QueryScope(run_id="r", metric="x")


def test_known_step_has_traceable_boundary(tmp_path):
    ws, scope = fixture(tmp_path, [0] * 10 + [10] * 10)
    result = detect_changes(ws, scope, window=5, min_delta=8)
    events = result["events"]
    assert len(events) == 1
    assert events[0]["kind"] == "WINDOW_MEAN_SHIFT"
    assert events[0]["slot"] == 10
    assert events[0]["record_id"].endswith(":11")
    assert events[0]["delta"] == 10


def test_constant_and_spike(tmp_path):
    ws, scope = fixture(tmp_path, [0] * 10 + [20] + [0] * 10)
    result = detect_changes(ws, scope, min_delta=10)
    assert len(result["events"]) == 1
    assert result["events"][0]["kind"] == "ISOLATED_SPIKE"
    scope = scope.model_copy(update={"metric": "missing"})
    assert detect_changes(ws, scope)["segments"] == []


def test_no_step_across_gap_or_entity_and_irregular_slope(tmp_path):
    ws, scope = fixture(tmp_path, [0] * 5 + [100] * 5, slots=list(range(5)) + list(range(100, 105)))
    assert detect_changes(ws, scope, window=3)["events"] == []
    second = tmp_path / "second"
    second.mkdir()
    ws, scope = fixture(second, [0, 4, 8, 12], slots=[0, 2, 4, 6])
    result = detect_changes(ws, scope, max_gap_slots=2)
    assert result["segments"][0]["features"]["trend"]["slope_per_slot"] == pytest.approx(2)


def test_entities_and_missing_points_break_series(tmp_path):
    ws, scope = fixture(tmp_path, [1, 1, 1, 100, 100, 100], cells=[1, 1, 1, 2, 2, 2])
    assert detect_changes(ws, scope, window=2)["events"] == []
    assert len(detect_changes(ws, scope)["segments"]) == 2


def test_known_lag_and_third_metric(tmp_path):
    rng = random.Random(42)
    x = [rng.randrange(1000) for _ in range(40)]
    y = [-7, -3] + x[:-2]
    ws, scope = fixture(tmp_path, x, y)
    result = analyze_coupling(ws, scope, "y", third_metric="z", max_lag_slots=4)
    best = result["segments"][0]["best_exploratory_lag"]
    assert best["lag_slots"] == 2
    assert best["spearman"] == pytest.approx(1)
    assert best["pair_count"] == 38
    assert result["segments"][0]["third_metric_same_time"]["x_z"]["pair_count"] == 40


def test_constant_ties_and_negative_correlation():
    assert correlation([1] * 5, [1, 2, 3, 4, 5], 3)["status"] == "CONSTANT_INPUT"
    assert correlation([1, 1, 2, 3], [3, 3, 2, 1], 3)["spearman"] == pytest.approx(-1)
    assert correlation([1, 2], [1, 2], 3)["spearman"] is None


def test_duplicate_times_are_not_cartesian_joined(tmp_path):
    ws, scope = fixture(tmp_path, list(range(8)), slots=[0, 1, 1, 2, 3, 4, 5, 6])
    result = analyze_coupling(ws, scope, "y", min_pairs=3)
    assert result["counts"]["duplicate_time_records_excluded"] == 2
    assert result["counts"]["aligned_count"] == 6
    assert result["segments"][0]["start_slot"] == 2


def test_gaps_and_unknown_y_prevent_cross_gap_lag(tmp_path):
    ws, scope = fixture(
        tmp_path,
        list(range(10)),
        [0, 1, 2, "", 4, 5, 6, 7, 8, 9],
        slots=[0, 1, 2, 3, 4, 100, 101, 102, 103, 104],
    )
    result = analyze_coupling(ws, scope, "y", min_pairs=3)
    assert len(result["segments"]) == 2
    assert result["counts"]["invalid_or_flow_records_excluded"] == 1
    assert analyze_coupling(ws, scope, "missing")["segments"] == []


def test_parameters_and_cli(tmp_path):
    ws, scope = fixture(tmp_path, [1] * 10)
    assert detect_changes(ws, scope)["events"] == []
    with pytest.raises(WorkspaceError):
        detect_changes(ws, scope, min_delta=0)
    with pytest.raises(WorkspaceError):
        analyze_coupling(ws, scope, "x")
    for args in (["changes"], ["coupling", "--metric-y", "y"]):
        result = CliRunner().invoke(
            app, args + ["--run", "r", "--metric", "x", "--workspace", str(ws.root)]
        )
        assert result.exit_code == 0, result.output


def test_flow_affected_retained_row_does_not_enter_temporal_pairs(tmp_path):
    ws, scope = fixture(
        tmp_path,
        [1, 2, 3, 4, 5, 6, 7, 8],
        crntis=[9, 9, "", 9, 9, 9, 9, 9],
        ttis=[0, 0, 0, 1, 2, 3, 4, 5],
    )
    result = analyze_coupling(ws, scope, "y")
    assert result["counts"]["invalid_or_flow_records_excluded"] == 3
    assert result["segments"][0]["start_slot"] == 3
    changes = detect_changes(ws, scope)
    assert changes["segments"][0]["features"]["count"] == 1
    assert changes["statistics"]["flow_excluded_count"] == 2
