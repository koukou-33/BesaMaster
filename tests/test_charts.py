import csv
import json
import re
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from typer.testing import CliRunner

from srs_agent.app.cli import app
from srs_agent.data.etl_srs import sha256
from srs_agent.data.query import explain_record, query_metric
from srs_agent.data.workspace import Workspace, WorkspaceError
from srs_agent.reporting.chart_html import build_chart
from srs_agent.schemas import QueryScope, Run

HEAD = ["uwTtiCnt1", "logicCellId", "crnti", "frmNum", "subFrmNum", "slotId", "metric"]


def setup(tmp_path, rows, metric="metric"):
    path = tmp_path / "input.csv"
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(HEAD[:-1] + [metric])
        writer.writerows(rows)
    workspace = Workspace(tmp_path / "store")
    workspace.ingest(path, Run(run_id="r1", experiment_id="e1"))
    return workspace


def payload(result):
    document = Path(result["html_path"]).read_text(encoding="utf-8")
    match = re.search(
        r'<script type="application/json" id="chart-data">(.*?)</script>', document, re.DOTALL
    )
    return json.loads(match[1]), document


def test_full_points_parquet_identity_and_manifest(tmp_path):
    workspace = setup(tmp_path, [[i, 1, 9, 0, i // 2, i % 2, i * 2] for i in range(8)])
    result = build_chart(workspace, QueryScope(run_id="r1", metric="metric"))
    p, document = payload(result)
    assert result["point_count"] == 8
    rows = pq.read_table(result["series_path"]).to_pylist()
    assert [row["value"] for row in rows] == list(range(0, 16, 2))
    assert p["traces"][0]["type"] == "scattergl"
    assert p["traces"][0]["x"] == list(range(8))
    manifest = json.loads(Path(result["manifest_path"]).read_text())
    assert manifest["html_sha256"] == sha256(Path(result["html_path"]))
    assert manifest["series_sha256"] == sha256(Path(result["series_path"]))
    assert not manifest["downsampled"]
    for row in rows:
        assert (
            explain_record(workspace, "r1", row["record_id"])["coordinates"]["local_slot"]
            == row["local_slot"]
        )
    assert not re.search(r"<script[^>]+src\s*=", document, re.IGNORECASE)
    assert "Plotly.newPlot" in document and "plotly_selected" in document


def test_gaps_invalid_values_and_entities_are_not_connected(tmp_path):
    rows = [
        [1, 1, 9, 0, 0, 0, 1],
        [2, 1, 9, 0, 0, 1, "bad"],
        [3, 1, 9, 0, 1, 0, 3],
        [4, 1, 9, 0, 4, 0, 4],
        [5, 1, 8, 0, 4, 1, 5],
        [6, 2, 9, 0, 4, 1, 6],
    ]
    workspace = setup(tmp_path, rows)
    result = build_chart(workspace, QueryScope(run_id="r1", metric="metric"), max_gap_slots=3)
    p, _ = payload(result)
    assert result["counts"]["excluded_metric"] == 1
    assert len(p["traces"]) == 3
    trace = next(t for t in p["traces"] if t["meta"]["cell"] == "1" and t["meta"]["crnti"] == "9")
    assert trace["x"] == [0, None, 2, None, 8]
    assert trace["customdata"][1] is None


def test_tlv_filter_and_denominator_partition(tmp_path):
    workspace = setup(
        tmp_path,
        [
            [1, 1, 9, 0, 0, 0, 1],
            [1, 1, 9, 0, 0, 1, 2],
            [1, 1, "", 0, 1, 0, 3],
            [2, 1, 9, "bad", 0, 0, 4],
            [3, 1, 9, 0, 2, 0, "NaN"],
        ],
    )
    result = build_chart(workspace, QueryScope(run_id="r1", metric="metric"))
    c = result["counts"]
    assert (
        c["observed_count"],
        c["point_count"],
        c["excluded_flow"],
        c["excluded_time"],
        c["excluded_metric"],
    ) == (5, 1, 2, 1, 1)
    assert payload(result)[0]["manifest"]["coverage_status"] == "partial"


def test_ue_scope_matches_statistics(tmp_path):
    workspace = setup(tmp_path, [[1, 1, 9, 0, 0, 0, 10], [2, 1, 8, 0, 0, 1, 20]])
    scope = QueryScope(run_id="r1", metric="metric", crnti="9")
    result = build_chart(workspace, scope)
    assert result["point_count"] == 1
    assert query_metric(workspace, scope)["statistics"]["arithmetic_mean"] == 10


def test_point_budget_rejects_without_sampling_or_publishing(tmp_path):
    workspace = setup(tmp_path, [[1, 1, 9, 0, 0, 0, 1], [2, 1, 9, 0, 0, 1, 2]])
    with pytest.raises(WorkspaceError, match="no sampling"):
        build_chart(workspace, QueryScope(run_id="r1", metric="metric"), max_points=1)
    assert not (workspace.root / "artifacts").exists()


def test_empty_chart_and_hostile_metric_are_safe(tmp_path):
    metric = '</script><script>alert("injected")</script>'
    workspace = setup(tmp_path, [[1, 1, 9, 0, 0, 0, ""]], metric)
    result = build_chart(workspace, QueryScope(run_id="r1", metric=metric))
    p, document = payload(result)
    assert result["point_count"] == 0 and p["traces"] == []
    assert p["manifest"]["scope"]["metric"] == metric
    assert metric not in document


def test_chart_cli(tmp_path):
    workspace = setup(tmp_path, [[1, 1, 9, 0, 0, 0, 1]])
    result = CliRunner().invoke(
        app, ["chart", "--run", "r1", "--metric", "metric", "--workspace", str(workspace.root)]
    )
    assert result.exit_code == 0, result.output
    assert Path(json.loads(result.output)["html_path"]).is_file()
