"""测试 Layer 1 极速向量化 ETL（v5.1）：
1. 实测样例导入、幂等去重、TLV 2/3 全空裁剪；
2. 重复列首次为主 + 前缀隔离、长数组保留至最大非空下标（防前移错位）；
3. 复合流控块键 (uwTtiCnt1, logicCellId, symIdx) 独立分块防误杀 + 严格 first_bad_idx - 1 截断；
4. ProcessPoolExecutor 多进程并发入库与 Windows 句柄即时释放。
"""

from __future__ import annotations

import shutil
from pathlib import Path

from srs_agent.config import Settings
from srs_agent.data.etl_srs import ingest_srs_csv, ingest_srs_inputs
from srs_agent.data.workspace import Workspace, make_run_mount
from tests.conftest import PROJECT_ROOT, SAMPLE_CSV_PATH, write_synthetic_4186_csv


def test_real_sample_ingest_idempotency_and_null_pruning(temp_workspace: Workspace) -> None:
    mount = make_run_mount(run_id="sample_01", experiment_id="exp_real")
    s1 = ingest_srs_csv(SAMPLE_CSV_PATH, mount, temp_workspace)
    assert s1.deduplicated is False
    assert s1.total_rows == 97
    assert s1.valid_rows == 97
    assert s1.flow_dropped_rows == 0
    assert s1.dropped_null_columns > 3800
    assert s1.coverage_status == "complete"
    assert s1.arrays_parquet_path is None

    s2 = ingest_srs_csv(SAMPLE_CSV_PATH, mount, temp_workspace)
    assert s2.deduplicated is True
    assert s2.file_id == s1.file_id


def test_duplicate_first_wins_and_long_array_no_index_shift(
    tmp_path: Path,
    temp_workspace: Workspace,
    real_4186_headers: list[str],
) -> None:
    csv_file = tmp_path / "dup_and_array.csv"
    # 列 108 为主 preSinr (= 14.5)，列 1805 为 TLV2 同名 preSinr (= -99.0)；
    # 开启 TLV3 长数组 taPdp：故意空出下标 1 (列 3291)，给下标 0 (3290=1.25) 与下标 4 (3294=9.5) 赋值，
    # 验证折叠 LIST<FLOAT> 精确保留下标 0..4（长度=5，绝不把下标 4 前移到下标 1！）
    write_synthetic_4186_csv(
        csv_file,
        real_4186_headers,
        [
            {
                108: 14.5,
                1805: -99.0,
                3290: 1.25,
                3294: 9.5,
            }
        ],
    )
    mount = make_run_mount(run_id="run_arr", experiment_id="exp_arr")
    res = ingest_srs_csv(csv_file, mount, temp_workspace)
    assert "taPdp" in res.kept_array_families
    assert res.arrays_parquet_path is not None

    with temp_workspace.connect_duckdb(run_ids=["run_arr"]) as con:
        row = con.execute('SELECT preSinr, "tlv2_dup1_preSinr" FROM v_l1_srs_valid').fetchone()
        assert row is not None
        assert float(row[0]) == 14.5
        assert float(row[1]) == -99.0

        arr_row = con.execute(
            "SELECT list_extract(taPdp, 1), list_extract(taPdp, 2), list_extract(taPdp, 5), len(taPdp) FROM v_l1_srs_arrays"
        ).fetchone()
        assert arr_row is not None
        assert abs(float(arr_row[0]) - 1.25) < 1e-5
        assert arr_row[1] is None  # 下标 1 保持 NULL，未发生前移错位
        assert abs(float(arr_row[2]) - 9.5) < 1e-5
        assert int(arr_row[3]) == 5


def test_composite_block_key_strict_flow_control_and_multiprocess_ingest(
    tmp_path: Path,
    real_4186_headers: list[str],
) -> None:
    ws_root = tmp_path / "isolated_ws"
    ws = Workspace(
        Settings(
            SRS_WORKSPACE_DIR=ws_root,
            SRS_DUCKDB_TEMP_DIR=ws_root / "tmp",
            SRS_KNOWLEDGE_DIR=PROJECT_ROOT / "knowledge_assets",
        )
    )

    csv_file = tmp_path / "NR_SRS_flow_v51.csv"
    rows = [
        # 块 1: (uwTtiCnt1=10, logicCellId=101, symIdx=12) -> 完整有效，含哨兵 -32768 与极端值 -55.0
        {"uwTtiCnt1": 10, "logicCellId": 101, "symIdx": 12, "frmNum": 1, "crnti": 6001, "usrRsrp": -32768, "preSinr": 8.0},
        {"uwTtiCnt1": 10, "logicCellId": 101, "symIdx": 12, "frmNum": 2, "crnti": 6002, "usrRsrp": -55.0, "preSinr": 22.0},
        # 块 2: 同 uwTtiCnt1=10, logicCellId=101，但不同 OFDM 符号 symIdx=13！
        # 含 [非空(row 3), 非空(row 4), 空(row 5), 非空(row 6)]：
        # 按严格 first_bad_idx - 1 规则，first_bad_idx=2 (row 5)，故 idx=0 (row 3) 保留 VALID_FLOW，
        # 而 idx>=1 (row 4, row 5, row 6) 整段全部截断为 INVALID_FLOW_CTRL！且绝不连坐上方 symIdx=12 的块 1！
        {"uwTtiCnt1": 10, "logicCellId": 101, "symIdx": 13, "frmNum": 2, "crnti": 6010, "usrRsrp": -88.0, "preSinr": 12.0},
        {"uwTtiCnt1": 10, "logicCellId": 101, "symIdx": 13, "frmNum": 2, "crnti": 6011, "usrRsrp": -89.0, "preSinr": 11.0},
        {"uwTtiCnt1": 10, "logicCellId": 101, "symIdx": 13, "frmNum": 2, "crnti": "", "usrRsrp": -90.0, "preSinr": 10.0},
        {"uwTtiCnt1": 10, "logicCellId": 101, "symIdx": 13, "frmNum": 2, "crnti": 6012, "usrRsrp": -91.0, "preSinr": 9.0},
        # 块 3: 同 uwTtiCnt1=10, symIdx=13，但不同小区 logicCellId=102 -> 独立分块，正常保留！
        {"uwTtiCnt1": 10, "logicCellId": 102, "symIdx": 13, "frmNum": 2, "crnti": 7001, "usrRsrp": -84.0, "preSinr": 15.0},
    ]
    write_synthetic_4186_csv(csv_file, real_4186_headers, rows)

    # 再造第 2 份分片文件验证 ProcessPoolExecutor(workers=2) 多进程并发入库
    csv_file2 = tmp_path / "NR_SRS_shard2_v51.csv"
    write_synthetic_4186_csv(
        csv_file2,
        real_4186_headers,
        [{"uwTtiCnt1": 20 + k, "logicCellId": 101, "symIdx": 12, "frmNum": 5 + k, "crnti": 8001, "usrRsrp": -86.0} for k in range(4)],
    )

    mount = make_run_mount(run_id="run_flow_mp", experiment_id="exp_flow")
    batch = ingest_srs_inputs([csv_file, csv_file2], mount, ws, workers=2)
    assert batch.run_status == "READY"
    assert len(batch.ingested_files) == 2

    s_flow = next(s for s in batch.ingested_files if s.total_rows == 7)
    assert s_flow.flow_dropped_rows == 3  # row 4, 5, 6
    assert s_flow.valid_rows == 4         # row 1, 2, 3, 7
    assert s_flow.coverage_status == "partial"

    with ws.connect_duckdb(run_ids=["run_flow_mp"]) as con:
        valid_rows = con.execute(
            "SELECT file_row_id, crnti, usrRsrp, has_sentinel_value, is_extreme_value "
            "FROM v_l1_srs_valid WHERE file_id = ? ORDER BY file_row_id",
            [s_flow.file_id],
        ).fetchall()
        assert [r[0] for r in valid_rows] == [1, 2, 3, 7]
        assert valid_rows[0][2] is None and valid_rows[0][3] is True
        assert float(valid_rows[1][2]) == -55.0 and valid_rows[1][4] is True

    # Windows 防坑硬验收：查询结束后立即删除整个 workspace 目录，不得因句柄残留抛 PermissionError
    shutil.rmtree(ws_root)
    assert not ws_root.exists()
