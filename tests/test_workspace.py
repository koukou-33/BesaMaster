import csv
import json
import sqlite3
from contextlib import closing
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from typer.testing import CliRunner

from srs_agent.app.cli import app
from srs_agent.data.query import explain_record, query_metric
from srs_agent.data.workspace import Workspace, WorkspaceError
from srs_agent.schemas import QueryScope, Run

HEAD = ["uwTtiCnt1", "logicCellId", "crnti", "frmNum", "subFrmNum", "slotId"]
SAMPLE = Path(__file__).resolve().parents[1] / "NR_SRS_05-26_17-22-05.csv"


def source(tmp_path, rows, metrics=("metric",), name="input.csv", encoding="utf-8-sig"):
    path = tmp_path / name
    with path.open("w", encoding=encoding, newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(HEAD + list(metrics))
        writer.writerows(rows)
    return path


def run(name="r1"):
    return Run(run_id=name, experiment_id="e1")


def counts(workspace):
    with closing(sqlite3.connect(workspace.database)) as db:
        return [
            db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            for table in ("runs", "source_files", "run_files")
        ]


def test_sample_full_roundtrip_and_reuse(tmp_path):
    workspace = Workspace(tmp_path / "store")
    result = workspace.ingest(SAMPLE, run())
    assert result.record_count == 97 and not result.reused_source
    repeated = workspace.ingest(SAMPLE, run())
    other_run = workspace.ingest(SAMPLE, run("r2"))
    assert repeated.reused_source and repeated.reused_mount
    assert other_run.reused_source and not other_run.reused_mount
    assert counts(workspace) == [2, 1, 2]
    q = query_metric(workspace, QueryScope(run_id="r1", cell="2", metric="usrRsrp"))
    assert q["statistics"]["observed_count"] == 48
    assert q["statistics"]["arithmetic_mean"] == -90
    assert q["statistics"]["numeric_count"] == 48
    cell1 = query_metric(workspace, QueryScope(run_id="r1", cell="1", metric="usrRsrp"))
    assert cell1["statistics"]["observed_count"] == 49
    assert cell1["statistics"]["arithmetic_mean"] == -120
    explanation = explain_record(workspace, "r1", f"{result.file_id}:49", include_empty=True)
    assert len(explanation["raw_cells"]) == 4186
    assert explanation["coordinates"]["text_line_start"] == 50
    assert explanation["coordinates"]["cell"] == "1"
    with SAMPLE.open(encoding="utf-8-sig", newline="") as stream:
        raw = list(csv.reader(stream))[49]
    assert [c["value"] for c in explanation["raw_cells"]] == raw
    original = workspace.sources("r1")[0][1] / "raw.csv"
    assert original.read_bytes() == SAMPLE.read_bytes()
    saved = json.loads((workspace.root / "artifacts" / (q["artifact_id"] + ".json")).read_text())
    assert saved == q
    # All handles are released, including SQLite and the Parquet reader.
    renamed = tmp_path / "renamed"
    workspace.root.rename(renamed)
    assert Workspace(renamed).describe("r1")["sources"][0]["file_id"] == result.file_id


def test_first_empty_duplicate_is_dropped_without_fallback(tmp_path):
    workspace = Workspace(tmp_path / "store")
    path = source(tmp_path, [[1, 1, 9, 0, 0, 0, "", "123"]], ("metric", "metric"))
    ingest = workspace.ingest(path, run())
    folder = workspace.sources("r1")[0][1]
    assert "c_7" not in pq.read_schema(folder / "data.parquet").names
    assert "c_8" not in pq.read_schema(folder / "data.parquet").names
    q = query_metric(workspace, QueryScope(run_id="r1", metric="metric"))
    assert q["sources"][0]["field_status"] == "ALL_NULL"
    assert q["statistics"]["numeric_count"] == 0
    assert q["statistics"]["null_count"] == 1
    assert q["statistics"]["arithmetic_mean"] is None
    cells = explain_record(workspace, "r1", f"{ingest.file_id}:1", True)["raw_cells"]
    assert cells[-1]["value"] == "123" and not cells[-1]["selected"]


def test_numeric_denominator_and_flow_exclusion(tmp_path):
    workspace = Workspace(tmp_path / "store")
    rows = [
        [1, 1, 9, 0, 0, 0, 10],
        [1, 1, "", 0, 0, 1, 20],
        [2, 1, 9, 0, 1, 0, ""],
        [3, 1, 9, 0, 1, 1, "bad"],
        [4, 1, 9, 0, 2, 0, "NaN"],
        [5, 1, 0, 0, 2, 1, 5],
    ]
    imported = workspace.ingest(source(tmp_path, rows), run())
    q = query_metric(workspace, QueryScope(run_id="r1", metric="metric"))
    s = q["statistics"]
    assert s["observed_count"] == s["eligible_count"] + s["flow_excluded_count"] == 6
    assert s["eligible_count"] == sum(
        s[k]
        for k in [
            "field_absent_count",
            "null_count",
            "parse_failure_count",
            "nonfinite_count",
            "numeric_count",
        ]
    )
    assert s["flow_excluded_count"] == 2 and s["arithmetic_mean"] == 5
    assert q["coverage_status"] == "partial"
    explanation = explain_record(workspace, "r1", f"{imported.file_id}:1")
    assert not explanation["query_eligible"]
    assert explanation["coordinates"]["last_nonempty_row"] == 1
    assert explanation["coordinates"]["block_empty_crnti_count"] == 1


@pytest.mark.parametrize(
    "crntis,kept",
    [
        (["1", "2", ""], [1]),
        (["1", "2", "3", "", ""], [1, 2]),
        (["", ""], []),
        (["1", "", "2", ""], [1]),
        (["1", "2", "3"], [1, 2, 3]),
    ],
)
def test_tlv_trims_last_nonempty_record_inclusive(tmp_path, crntis, kept):
    workspace = Workspace(tmp_path / "store")
    rows = [[1, 1, value, 0, i // 2, i % 2, i + 1] for i, value in enumerate(crntis)]
    imported = workspace.ingest(source(tmp_path, rows), run())
    result = query_metric(workspace, QueryScope(run_id="r1", metric="metric"))
    assert result["flow_policy"] == "tlv_trim_last_nonempty.v1"
    assert result["statistics"]["eligible_count"] == len(kept)
    assert result["statistics"]["flow_excluded_count"] == len(crntis) - len(kept)
    assert result["statistics"]["arithmetic_mean"] == (sum(kept) / len(kept) if kept else None)
    for row_id in range(1, len(crntis) + 1):
        explanation = explain_record(workspace, "r1", f"{imported.file_id}:{row_id}")
        assert explanation["query_eligible"] == (row_id in kept)
    if "" in crntis and kept:
        domain = result["sample_rows"][0]["domain_id"]
        selected = query_metric(
            workspace,
            QueryScope(run_id="r1", metric="metric", domain_id=domain, start_slot=0, end_slot=1),
        )
        assert selected["statistics"]["eligible_count"] == 1
        assert selected["coverage_status"] == "partial"


def test_multifile_column_mapping_and_absence(tmp_path):
    workspace = Workspace(tmp_path / "store")
    workspace.ingest(source(tmp_path, [[1, 1, 1, 0, 0, 0, 2]]), run())
    workspace.ingest(
        source(tmp_path, [[2, 1, 1, 0, 0, 1, 100, 4]], ("other", "metric"), "second.csv"), run()
    )
    workspace.ingest(source(tmp_path, [[3, 1, 1, 0, 1, 0, 8]], ("other",), "third.csv"), run())
    q = query_metric(workspace, QueryScope(run_id="r1", metric="metric"))
    assert q["statistics"]["field_absent_count"] == 1
    assert q["statistics"]["arithmetic_mean"] == 3
    with pytest.raises(WorkspaceError, match="absent"):
        query_metric(workspace, QueryScope(run_id="r1", metric="missing"))


def test_tlv_block_crosses_batch_boundaries(tmp_path):
    workspace = Workspace(tmp_path / "store")
    rows = [[1, 1, 9, i // 20, (i % 20) // 2, i % 2, i] for i in range(1025)]
    rows.append([1, 1, "", 51, 2, 1, 99999])
    workspace.ingest(source(tmp_path, rows), run())
    stats = query_metric(workspace, QueryScope(run_id="r1", metric="metric"))["statistics"]
    assert stats["observed_count"] == 1026
    assert stats["eligible_count"] == 1024
    assert stats["maximum"] == 1023
    assert stats["arithmetic_mean"] == 511.5


def test_time_domains_and_half_open_selection(tmp_path):
    workspace = Workspace(tmp_path / "store")
    path = source(
        tmp_path,
        [
            [1, 1, 1, 1023, 9, 1, 1],
            [2, 1, 1, 0, 0, 0, 2],
            [3, 1, 1, 0, 0, 1, 3],
            [4, 1, 1, "bad", 0, 0, 4],
        ],
    )
    workspace.ingest(path, run())
    q = query_metric(workspace, QueryScope(run_id="r1", metric="metric"))
    rows = q["sample_rows"]
    assert rows[0]["domain_id"] != rows[1]["domain_id"]
    assert rows[1]["domain_id"] == rows[2]["domain_id"]
    assert rows[1]["time_status"] == "ambiguous"
    assert rows[3]["local_slot"] is None
    filtered = query_metric(
        workspace,
        QueryScope(
            run_id="r1", metric="metric", domain_id=rows[1]["domain_id"], start_slot=0, end_slot=1
        ),
    )
    assert filtered["statistics"]["observed_count"] == 1
    assert filtered["statistics"]["arithmetic_mean"] == 2
    with pytest.raises(WorkspaceError, match="domain"):
        query_metric(workspace, QueryScope(run_id="r1", metric="metric", start_slot=0))


def test_empty_selection_and_empty_file(tmp_path):
    workspace = Workspace(tmp_path / "store")
    workspace.ingest(source(tmp_path, []), run())
    result = query_metric(workspace, QueryScope(run_id="r1", metric="metric"))
    assert result["coverage_status"] == "unknown"
    assert result["statistics"]["numeric_count"] == 0
    assert result["statistics"]["arithmetic_mean"] is None


def test_quoted_multiline_gbk_and_header_positions(tmp_path):
    workspace = Workspace(tmp_path / "store")
    path = source(
        tmp_path,
        [[1, 1, 9, 0, 0, 0, "中文\n第二行"], [2, 1, 9, 0, 0, 1, "值"]],
        ("备注\n字段",),
        encoding="gbk",
    )
    result = workspace.ingest(path, run())
    first = explain_record(workspace, "r1", f"{result.file_id}:1")
    second = explain_record(workspace, "r1", f"{result.file_id}:2")
    assert first["coordinates"]["text_line_start"] == 3
    assert first["coordinates"]["text_line_end"] == 4
    assert second["coordinates"]["text_line_start"] == 5
    assert first["raw_cells"][-1]["value"] == "中文\n第二行"


def test_untrusted_names_are_values_not_sql(tmp_path):
    workspace = Workspace(tmp_path / "store")
    metric = 'value"; DROP TABLE runs;--'
    workspace.ingest(source(tmp_path, [[1, "a' OR 1=1--", 9, 0, 0, 0, 3]], (metric,)), run())
    q = query_metric(workspace, QueryScope(run_id="r1", metric=metric, cell="a' OR 1=1--"))
    assert q["statistics"]["numeric_count"] == 1
    assert counts(workspace) == [1, 1, 1]


def test_failed_export_does_not_publish_and_retry_recovers(tmp_path, monkeypatch):
    import srs_agent.data.workspace as module

    workspace = Workspace(tmp_path / "store")
    path = source(tmp_path, [[1, 1, 9, 0, 0, 0, 2]])
    real = module.export_source

    def fail(*args):
        raise OSError("simulated disk failure")

    monkeypatch.setattr(module, "export_source", fail)
    with pytest.raises(OSError, match="simulated"):
        workspace.ingest(path, run())
    assert counts(workspace) == [0, 0, 0]
    monkeypatch.setattr(module, "export_source", real)
    assert workspace.ingest(path, run()).record_count == 1
    assert counts(workspace) == [1, 1, 1]


def test_crash_after_asset_rename_is_not_registered(tmp_path, monkeypatch):
    import srs_agent.data.workspace as module

    workspace = Workspace(tmp_path / "store")
    path = source(tmp_path, [[1, 1, 9, 0, 0, 0, 2]])
    real = module.os.replace

    def crash(source, target):
        real(source, target)
        raise OSError("simulated interruption")

    monkeypatch.setattr(module.os, "replace", crash)
    with pytest.raises(OSError, match="interruption"):
        workspace.ingest(path, run())
    assert counts(workspace) == [0, 0, 0]
    monkeypatch.setattr(module.os, "replace", real)
    workspace.ingest(path, run())
    assert counts(workspace) == [1, 1, 1]
    assert (
        query_metric(workspace, QueryScope(run_id="r1", metric="metric"))["statistics"][
            "observed_count"
        ]
        == 1
    )


def test_scope_conflict_and_corruption_are_detected(tmp_path):
    workspace = Workspace(tmp_path / "store")
    path = source(tmp_path, [[1, 1, 9, 0, 0, 0, 2]])
    ingested = workspace.ingest(path, run())
    with pytest.raises(WorkspaceError, match="different"):
        workspace.ingest(path, Run(run_id="r1", experiment_id="other"))
    with pytest.raises(WorkspaceError, match="Unknown run"):
        explain_record(workspace, "unknown", f"{ingested.file_id}:1")
    folder = workspace.sources("r1")[0][1]
    explain_record(workspace, "r1", f"{ingested.file_id}:1")
    (folder / "raw.csv").write_text("corrupt", encoding="utf-8")
    with pytest.raises(WorkspaceError, match="integrity"):
        explain_record(workspace, "r1", f"{ingested.file_id}:1")
    with pytest.raises(WorkspaceError, match="integrity"):
        query_metric(workspace, QueryScope(run_id="r1", metric="metric"))


def test_cli_pipeline_ignores_bad_model_configuration(tmp_path, monkeypatch):
    monkeypatch.setenv("LLM_TIMEOUT_SECONDS", "invalid")
    runner = CliRunner()
    workspace = tmp_path / "store"
    path = source(tmp_path, [[1, 1, 9, 0, 0, 0, 2]])
    result = runner.invoke(
        app,
        ["ingest", str(path), "--run", "r1", "--experiment", "e1", "--workspace", str(workspace)],
    )
    assert result.exit_code == 0, result.output
    file_id = json.loads(result.output)["file_id"]
    for arguments in [
        ["inspect", "--run", "r1"],
        ["query", "--run", "r1", "--metric", "metric"],
        ["explain", "--run", "r1", "--record-id", file_id + ":1"],
    ]:
        result = runner.invoke(app, arguments + ["--workspace", str(workspace)])
        assert result.exit_code == 0, result.output
