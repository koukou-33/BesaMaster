import csv
import io

import pytest

from srs_agent.data.raw_lookup import RawLookup


@pytest.mark.parametrize("encoding", ["utf-8-sig", "gbk"])
def test_random_access_multiline_mixed_newlines_and_encodings(tmp_path, encoding):
    path = tmp_path / "raw.csv"
    expected, starts, parts = [], [], []
    line = 1
    for i in range(600):
        row = [str(i), f'中文\r\n段 {i}\n"引号"\r尾']
        stream = io.StringIO(newline="")
        csv.writer(stream, lineterminator="\r\n").writerow(row)
        value = stream.getvalue()
        expected.append(row)
        starts.append(line)
        line += 4
        parts.append(value)
    path.write_bytes("".join(parts).encode(encoding))
    lookup = RawLookup()
    for index in (0, 599, 128, 127, 1, 512, 598, 0):
        assert lookup.read(path, encoding, "verified-content", starts[index]) == expected[index]
    # No open stream remains (Windows permits rename only once handles are closed).
    path.rename(tmp_path / "moved.csv")


def test_source_index_eviction_and_invalid_coordinates(tmp_path):
    lookup = RawLookup()
    for i in range(6):
        path = tmp_path / f"{i}.csv"
        path.write_text("x\n", encoding="utf-8")
        assert lookup.read(path, "utf-8", str(i), 1) == ["x"]
    assert len(lookup._positions) == lookup.max_sources
    with pytest.raises(ValueError, match="coordinate"):
        lookup.read(path, "utf-8", "5", 0)
    with pytest.raises(ValueError, match="missing"):
        lookup.read(path, "utf-8", "5", 8)
