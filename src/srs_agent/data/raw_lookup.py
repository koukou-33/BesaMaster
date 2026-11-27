"""Bounded, process-local sparse positions in already verified CSV snapshots.

Positions are TextIO seek cookies, not byte offsets: multibyte encodings and
CR/LF/CRLF remain correct. No file handles or raw record values are cached.
"""

import csv
from collections import OrderedDict
from pathlib import Path


class RawLookup:
    stride = 128
    max_sources = 4

    def __init__(self):
        self._positions = OrderedDict()

    def read(self, path: Path, encoding: str, source_sha256: str, start_line: int) -> list[str]:
        """Caller must verify the entire source hash before every call."""
        if start_line < 1:
            raise ValueError("Invalid source line coordinate")
        key = (path.resolve(), encoding, source_sha256)
        positions = self._positions.setdefault(key, [0])
        self._positions.move_to_end(key)
        while len(self._positions) > self.max_sources:
            self._positions.popitem(last=False)
        target = (start_line - 1) // self.stride
        checkpoint = min(target, len(positions) - 1)
        line = checkpoint * self.stride + 1
        with path.open(encoding=encoding, newline="") as stream:
            stream.seek(positions[checkpoint])
            while line < start_line:
                if not stream.readline():
                    raise ValueError("Record missing from archived CSV")
                line += 1
                if (line - 1) % self.stride == 0:
                    index = (line - 1) // self.stride
                    if index == len(positions):
                        positions.append(stream.tell())
            try:
                return next(csv.reader(stream, strict=True))
            except StopIteration:
                raise ValueError("Record missing from archived CSV") from None
