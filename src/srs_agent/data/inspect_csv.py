"""Streaming CSV preflight; no inferred field semantics or destructive cleaning."""

import csv
import hashlib
from collections import Counter
from pathlib import Path

from srs_agent.schemas import ColumnProfile, CsvProfile, TimeProfile

REQUIRED = ("uwTtiCnt1", "logicCellId", "crnti", "frmNum", "subFrmNum", "slotId")


class CsvInputError(ValueError):
    """Structural error without dumping source row contents."""


def inspect_csv(path: Path, encoding: str = "auto", scs_khz: int | None = None) -> CsvProfile:
    if scs_khz not in (None, 30):
        raise CsvInputError("Only 30 kHz is supported; explicit conflicting SCS is not ignored")
    if encoding not in {"auto", "utf-8-sig", "utf-8", "gbk"}:
        raise CsvInputError("Encoding must be auto, utf-8-sig, utf-8 or gbk")
    candidates = ("utf-8-sig", "gbk") if encoding == "auto" else (encoding,)
    for candidate in candidates:
        try:
            return _scan(path, candidate, scs_khz)
        except UnicodeError:
            continue
    raise CsvInputError("CSV cannot be decoded using the requested encoding")


def _scan(path: Path, encoding: str, scs_khz: int | None) -> CsvProfile:
    before = path.stat()
    with path.open("rb") as raw:
        digest = hashlib.file_digest(raw, "sha256").hexdigest()
    with path.open(encoding=encoding, newline="") as stream:
        reader = csv.reader(stream, strict=True)
        try:
            header = next(reader, None)
            if not header or any(not name.strip() for name in header):
                raise CsvInputError("CSV requires a nonempty header for every column")
            first: dict[str, int] = {}
            for index, name in enumerate(header):
                first.setdefault(name, index)
            missing = [name for name in REQUIRED if name not in first]
            if missing:
                raise CsvInputError("Required columns missing: " + ", ".join(missing))
            nonempty = [0] * len(header)
            count = crnti_empty = blocks = affected = 0
            invalid_time = backwards = cell_backwards = cell_duplicates = 0
            previous_tti = previous_slot = None
            block_affected = False
            cell_slots: dict[str, int] = {}
            cells: Counter[str] = Counter()
            for count, row in enumerate(reader, start=1):
                if len(row) != len(header):
                    raise CsvInputError(
                        f"Record {count} (ending at text line {reader.line_num}): "
                        f"expected {len(header)} columns, found {len(row)}"
                    )
                for index, value in enumerate(row):
                    nonempty[index] += bool(value.strip())
                tti = row[first["uwTtiCnt1"]].strip()
                cell = row[first["logicCellId"]].strip()
                cells[cell] += 1
                if count == 1 or tti != previous_tti:
                    blocks += 1
                    block_affected = False
                previous_tti = tti
                if not row[first["crnti"]].strip():
                    crnti_empty += 1
                    if not block_affected:
                        affected += 1
                        block_affected = True
                try:
                    frame, subframe, slot = (
                        int(row[first[name]]) for name in ("frmNum", "subFrmNum", "slotId")
                    )
                    if not (0 <= frame < 1024 and 0 <= subframe < 10 and 0 <= slot < 2):
                        raise ValueError
                    current = frame * 20 + subframe * 2 + slot
                except ValueError:
                    invalid_time += 1
                    previous_slot = None
                    cell_slots.pop(cell, None)
                    continue
                backwards += previous_slot is not None and current < previous_slot
                if cell in cell_slots:
                    cell_backwards += current < cell_slots[cell]
                    cell_duplicates += current == cell_slots[cell]
                previous_slot = current
                cell_slots[cell] = current
        except csv.Error:
            raise CsvInputError(f"Malformed CSV near text line {reader.line_num}") from None
    after = path.stat()
    if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
        raise CsvInputError("Source changed during inspection; retry with a stable file")
    columns = [
        ColumnProfile(
            name=name,
            position=i + 1,
            selected=first[name] == i,
            selected_position=first[name] + 1,
            nonempty_count=nonempty[i],
            status=(
                "NO_RECORDS"
                if count == 0
                else "ALL_NULL"
                if nonempty[i] == 0
                else "AVAILABLE"
                if nonempty[i] == count
                else "PARTIAL_NULL"
            ),
        )
        for i, name in enumerate(header)
    ]
    return CsvProfile(
        source_name=path.name,
        source_sha256=digest,
        byte_size=after.st_size,
        encoding=encoding,
        record_count=count,
        raw_column_count=len(header),
        selected_column_count=len(first),
        duplicate_name_count=sum(n > 1 for n in Counter(header).values()),
        raw_all_empty_columns=sum(c.status == "ALL_NULL" for c in columns),
        selected_all_empty_columns=sum(c.selected and c.status == "ALL_NULL" for c in columns),
        crnti_empty_records=crnti_empty,
        flow_affected_blocks=affected,
        contiguous_tti_blocks=blocks,
        flow_status="no_records" if not count else "observed" if crnti_empty else "not_observed",
        coverage_status="unknown" if not count else "partial" if crnti_empty else "complete",
        coverage_basis="User policy: no flow control unless an empty crnti is observed; file scope only",
        cells=dict(cells),
        time=TimeProfile(
            scs_source="default" if scs_khz is None else "explicit",
            invalid_records=invalid_time,
            file_order_backward_steps=backwards,
            within_cell_backward_steps=cell_backwards,
            within_cell_duplicate_slots=cell_duplicates,
            alignment_status="invalid"
            if invalid_time
            else "ambiguous"
            if cell_backwards
            else "local_only",
        ),
        columns=columns,
        limitations=[
            "Preflight only: no row deletion, sentinel conversion or unit inference",
            "Time is cycle-local; no SFN unwrapping or cross-cell/file alignment is performed",
            "Cell ID is a preflight grouping key, not proof of a shared hardware clock",
            "Duplicate names use exact case-sensitive matching; first position always wins",
        ],
    )
