"""测试公共夹具：提取实测 4,186 列表头并提供可编程合成宽表 CSV 生成器。"""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any

import pytest

from srs_agent.config import Settings
from srs_agent.data.workspace import Workspace

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_CSV_PATH = PROJECT_ROOT / "NR_SRS_05-26_17-22-05.csv"


@pytest.fixture(scope="session")
def real_4186_headers() -> list[str]:
    with SAMPLE_CSV_PATH.open("r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.reader(fh)
        headers = next(reader)
    assert len(headers) == 4186
    return headers


@pytest.fixture()
def temp_workspace(tmp_path: Path) -> Workspace:
    ws_dir = tmp_path / "ws"
    settings = Settings(
        SRS_WORKSPACE_DIR=ws_dir,
        SRS_DUCKDB_TEMP_DIR=ws_dir / "tmp",
        SRS_KNOWLEDGE_DIR=PROJECT_ROOT / "knowledge_assets",
    )
    return Workspace(settings)


def write_synthetic_4186_csv(
    csv_path: Path,
    headers: list[str],
    rows_spec: list[dict[int | str, Any]],
) -> Path:
    """按首次出现列名或精确 0-based 列号写入标准 4,186 列测试 CSV。"""
    first_col_idx: dict[str, int] = {}
    for idx, h in enumerate(headers):
        if h not in first_col_idx:
            first_col_idx[h] = idx

    n_cols = len(headers)
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    with csv_path.open("w", encoding="utf-8-sig", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(headers)
        for spec in rows_spec:
            row = [""] * n_cols
            # 默认基础合法头字段（可被 spec 覆盖）
            defaults: dict[int, Any] = {
                0: 1000,
                1: "0xabab2112",
                2: 280,
                3: 1,
                4: "2026/10/11",
                5: "10:00:00",
                6: 1,
                7: 101,
                8: 0,
                9: 0,
                10: 0,
                11: 0,
                14: 5001,
                16: 1,
                23: 0,
                24: 12,
                27: 2,
                40: 2,
                41: 0,
            }
            for c_idx, val in defaults.items():
                row[c_idx] = "" if val is None else str(val)
            for key, val in spec.items():
                c_idx = key if isinstance(key, int) else first_col_idx[key]
                row[c_idx] = "" if val is None else str(val)
            writer.writerow(row)
    return csv_path
