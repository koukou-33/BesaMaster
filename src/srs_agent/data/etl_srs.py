"""Bounded wide-table export with source-position names and separate block audit."""

import csv
import hashlib
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from srs_agent.schemas import CsvProfile

CORE = {
    "uwTtiCnt1",
    "logicCellId",
    "crnti",
    "uwDate",
    "uwTime",
    "frmNum",
    "subFrmNum",
    "slotId",
    "ueLayerNum",
}
SYSTEM = [
    ("_record_id", pa.string()),
    ("_row_id", pa.int64()),
    ("_text_start", pa.int64()),
    ("_text_end", pa.int64()),
    ("_cell", pa.string()),
    ("_crnti", pa.string()),
    ("_domain", pa.string()),
    ("_slot", pa.int64()),
    ("_time_status", pa.string()),
    ("_block", pa.int64()),
]
BLOCK_SCHEMA = pa.schema(
    [
        ("_block", pa.int64()),
        ("start_row", pa.int64()),
        ("end_row", pa.int64()),
        ("last_nonempty_row", pa.int64()),
        ("empty_count", pa.int64()),
    ]
)


def sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


class BatchWriter:
    """Buffer at most 65536 cells or 1024 rows, then write a Parquet row group."""

    def __init__(self, path: Path, schema: pa.Schema):
        self.writer = pq.ParquetWriter(path, schema, compression="zstd")
        self.schema = schema
        self.capacity = max(1, min(1024, 65536 // len(schema)))
        self.rows = []

    def append(self, row: dict) -> None:
        self.rows.append(row)
        if len(self.rows) >= self.capacity:
            self.flush()

    def flush(self) -> None:
        if self.rows:
            self.writer.write_table(pa.Table.from_pylist(self.rows, schema=self.schema))
            self.rows.clear()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        try:
            if exc_type is None:
                self.flush()
        finally:
            self.writer.close()


def export_source(folder: Path, profile: CsvProfile, file_id: str) -> list[int]:
    selected = [c for c in profile.columns if c.selected]
    retained = [c for c in selected if c.nonempty_count or c.name in CORE]
    positions = [c.position for c in retained]
    schema = pa.schema(SYSTEM + [(f"c_{c.position}", pa.string()) for c in retained])
    indices = {c.name: c.position - 1 for c in selected}
    # Each file/cell starts on a local axis; backwards jumps start another domain.
    # A negative jump is never silently assumed to be an SFN wrap.
    clocks: dict[str, dict] = {}
    with (
        (folder / "raw.csv").open(encoding=profile.encoding, newline="") as stream,
        BatchWriter(folder / "unsorted.parquet", schema) as data,
        BatchWriter(folder / "blocks.parquet", BLOCK_SCHEMA) as blocks,
    ):
        reader = csv.reader(stream, strict=True)
        next(reader)
        previous_line = reader.line_num
        previous_tti = None
        block = None
        for row_id, row in enumerate(reader, 1):
            start_line = previous_line + 1
            previous_line = reader.line_num
            cell = row[indices["logicCellId"]].strip()
            crnti = row[indices["crnti"]].strip()
            tti = row[indices["uwTtiCnt1"]].strip()
            if block is None or tti != previous_tti:
                if block is not None:
                    blocks.append(block)
                block = {
                    "_block": row_id,
                    "start_row": row_id,
                    "end_row": row_id,
                    "last_nonempty_row": None,
                    "empty_count": 0,
                }
            block["end_row"] = row_id
            if crnti:
                block["last_nonempty_row"] = row_id
            else:
                block["empty_count"] += 1
            previous_tti = tti
            if cell not in clocks:
                clocks[cell] = {
                    "index": len(clocks) + 1,
                    "epoch": 0,
                    "previous": None,
                    "status": "local_only",
                }
            clock = clocks[cell]
            try:
                frame, subframe, slot = (
                    int(row[indices[name]]) for name in ("frmNum", "subFrmNum", "slotId")
                )
                if not (0 <= frame < 1024 and 0 <= subframe < 10 and 0 <= slot < 2):
                    raise ValueError
                local_slot = frame * 20 + subframe * 2 + slot
                if clock["previous"] is not None and local_slot < clock["previous"]:
                    clock["epoch"] += 1
                    clock["status"] = "ambiguous"
                elif clock["status"] == "invalid":
                    clock["epoch"] += 1
                    clock["status"] = "local_only"
                clock["previous"] = local_slot
            except ValueError:
                local_slot = None
                clock["epoch"] += 1
                clock["previous"] = None
                clock["status"] = "invalid"
            record = {
                "_record_id": f"{file_id}:{row_id}",
                "_row_id": row_id,
                "_text_start": start_line,
                "_text_end": reader.line_num,
                "_cell": cell,
                "_crnti": crnti,
                "_domain": f"{file_id}:{clock['index']}:{clock['epoch']}",
                "_slot": local_slot,
                "_time_status": clock["status"],
                "_block": block["_block"],
            }
            record.update(
                {
                    f"c_{c.position}": row[c.position - 1] if row[c.position - 1].strip() else None
                    for c in retained
                }
            )
            data.append(record)
        if block is not None:
            blocks.append(block)
    with duckdb.connect(
        config={"memory_limit": "256MB", "threads": "2", "temp_directory": str(folder / "sort_tmp")}
    ) as connection:
        connection.sql(
            "SELECT * FROM read_parquet(?) ORDER BY _domain, _slot, _row_id",
            params=[str(folder / "unsorted.parquet")],
        ).write_parquet(str(folder / "data.parquet"), compression="zstd")
    (folder / "unsorted.parquet").unlink()
    return positions
