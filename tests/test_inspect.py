import csv
from pathlib import Path

import pytest
from typer.testing import CliRunner

from srs_agent.app.cli import app
from srs_agent.data.inspect_csv import CsvInputError, inspect_csv

HEAD = ["uwTtiCnt1", "logicCellId", "crnti", "frmNum", "subFrmNum", "slotId"]
SAMPLE = Path(__file__).resolve().parents[1] / "NR_SRS_05-26_17-22-05.csv"


def make_csv(tmp_path, rows, extra=(), encoding="utf-8-sig"):
    path = tmp_path / "input.csv"
    with path.open("w", encoding=encoding, newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(HEAD + list(extra))
        writer.writerows(rows)
    return path


def test_authorized_sample_regression():
    p = inspect_csv(SAMPLE)
    assert (p.record_count, p.raw_column_count, p.raw_all_empty_columns) == (97, 4186, 4075)
    assert p.duplicate_name_count == 144
    assert p.source_sha256 == "45d03662ac38b45af44d1de7c35cab308ffa8c09541be3bd053fd0c1c090a37f"
    assert p.cells == {"2": 48, "1": 49}
    assert p.coverage_status == "complete" and p.crnti_empty_records == 0
    assert p.time.file_order_backward_steps == 1
    assert p.time.within_cell_backward_steps == 0
    assert p.time.alignment_status == "local_only"
    assert [(c.position, c.selected) for c in p.columns if c.name == "preSinr"] == [
        (109, True),
        (1806, False),
    ]


def test_first_column_wins_even_when_empty(tmp_path):
    p = inspect_csv(
        make_csv(tmp_path, [[1, 1, "", 0, 0, 0, 99, "", 3]], extra=["crnti", "metric", "metric"])
    )
    assert p.crnti_empty_records == 1 and p.flow_affected_blocks == 1
    assert p.coverage_status == "partial"
    assert [c.selected_position for c in p.columns if c.name == "crnti"] == [3, 3]
    assert p.columns[7].selected and p.columns[7].status == "ALL_NULL"
    assert not p.columns[8].selected


def test_flow_blocks_and_zero_is_not_empty(tmp_path):
    rows = [[1, 1, " ", 0, 0, 0], [1, 1, "", 0, 0, 1], [2, 1, "0", 0, 1, 0], [1, 1, "", 0, 1, 1]]
    p = inspect_csv(make_csv(tmp_path, rows))
    assert (p.crnti_empty_records, p.flow_affected_blocks, p.contiguous_tti_blocks) == (3, 2, 3)


def test_non_crnti_null_does_not_trigger_flow(tmp_path):
    p = inspect_csv(make_csv(tmp_path, [[1, 1, 0, 0, 0, 0, ""]], extra=["metric"]))
    assert p.flow_status == "not_observed"


@pytest.mark.parametrize("encoding", ["gbk", "utf-8-sig"])
def test_encoding_and_quoted_multiline(tmp_path, encoding):
    p = inspect_csv(
        make_csv(tmp_path, [[1, 1, 2, 0, 0, 0, "中文,\n内容"]], extra=["note"], encoding=encoding)
    )
    assert p.record_count == 1 and p.encoding == encoding


def test_width_error_reports_logical_record(tmp_path):
    path = make_csv(tmp_path, [[1, 1, 2, 0, 0, 0], [1, 1]])
    with pytest.raises(CsvInputError, match="Record 2"):
        inspect_csv(path)


def test_empty_data_is_unknown(tmp_path):
    p = inspect_csv(make_csv(tmp_path, []))
    assert p.record_count == 0 and p.coverage_status == "unknown"
    assert all(c.status == "NO_RECORDS" for c in p.columns)


def test_time_reversal_is_not_blindly_unwrapped(tmp_path):
    p = inspect_csv(make_csv(tmp_path, [[1, 1, 2, 1023, 9, 1], [2, 1, 2, 0, 0, 0]]))
    assert p.time.within_cell_backward_steps == 1
    assert p.time.alignment_status == "ambiguous"


def test_invalid_time_preserves_record(tmp_path):
    p = inspect_csv(make_csv(tmp_path, [[1, 1, 2, "bad", 0, 0], [2, 1, 2, 0, 0, 2]]))
    assert p.record_count == 2 and p.time.invalid_records == 2
    assert p.time.alignment_status == "invalid"


def test_scs_conflict_rejected(tmp_path):
    with pytest.raises(CsvInputError, match="30 kHz"):
        inspect_csv(make_csv(tmp_path, []), scs_khz=60)


def test_missing_header(tmp_path):
    path = tmp_path / "bad.csv"
    path.write_text("metric\n1\n", encoding="utf-8")
    with pytest.raises(CsvInputError, match="Required columns"):
        inspect_csv(path)


def test_cli_output_and_source_protection(tmp_path):
    path = make_csv(tmp_path, [[1, 1, 2, 0, 0, 0]])
    original = path.read_bytes()
    runner = CliRunner()
    assert runner.invoke(app, ["--version"]).exit_code == 0
    assert runner.invoke(app, ["inspect", str(path), "--output", str(path)]).exit_code == 1
    assert path.read_bytes() == original
    output = tmp_path / "profile.json"
    result = runner.invoke(app, ["inspect", str(path), "--output", str(output)])
    assert result.exit_code == 0, result.output
    assert '"record_count": 1' in output.read_text()
    assert runner.invoke(app, ["inspect", str(path), "--output", str(output)]).exit_code == 1
