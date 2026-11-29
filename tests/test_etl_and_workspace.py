"""测试 L1 SRS 流式 ETL：实测样例导入、重复列首列取值、TLV 2/3 裁剪、长数组折叠、流控最后非空行截断、覆盖窗与 Windows 句柄释放。"""

from __future__ import annotations

import shutil
from pathlib import Path

from srs_agent.config import Settings
from srs_agent.data.etl_srs import ingest_srs_csv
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
    # 实测样例所有 >4 长数组均为空，因此不生成冗余附表
    assert s1.arrays_parquet_path is None

    # 重复导入同文件同 run 幂等跳过
    s2 = ingest_srs_csv(SAMPLE_CSV_PATH, mount, temp_workspace)
    assert s2.deduplicated is True
    assert s2.file_id == s1.file_id


def test_duplicate_first_wins_and_long_array_list_folding(
    tmp_path: Path,
    temp_workspace: Workspace,
    real_4186_headers: list[str],
) -> None:
    csv_file = tmp_path / "dup_and_array.csv"
    # 列 108 为主 preSinr (= 14.5)，列 1805 为 TLV2 同名 preSinr (= -99.0)；
    # 同时开启 TLV3 长数组 taPdp[0..2] (列 3290..3292)
    write_synthetic_4186_csv(
        csv_file,
        real_4186_headers,
        [
            {
                108: 14.5,
                1805: -99.0,
                3290: 1.25,
                3291: 2.5,
                3292: 3.75,
            }
        ],
    )
    mount = make_run_mount(run_id="run_arr", experiment_id="exp_arr")
    res = ingest_srs_csv(csv_file, mount, temp_workspace)
    assert "taPdp" in res.kept_array_families
    assert res.arrays_parquet_path is not None

    with temp_workspace.connect_duckdb(run_ids=["run_arr"]) as con:
        row = con.execute("SELECT preSinr, tlv2_preSinr FROM v_l1_srs_valid").fetchone()
        assert row is not None
        assert float(row[0]) == 14.5
        assert float(row[1]) == -99.0

        arr_row = con.execute("SELECT list_extract(taPdp, 1), len(taPdp) FROM v_l1_srs_arrays").fetchone()
        assert arr_row is not None
        assert abs(float(arr_row[0]) - 1.25) < 1e-5
        assert int(arr_row[1]) == 896


def test_flow_control_truncates_last_non_null_crnti_and_windows_handle_release(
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

    csv_file = tmp_path / "flow_and_sentinel.csv"
    rows = [
        # TTI 块 10（完整无空值，含 1 个哨兵 -32768 与 1 个强信号极端值 -55.0 dBm）
        {"uwTtiCnt1": 10, "frmNum": 1, "crnti": 6001, "usrRsrp": -32768, "preSinr": 8.0},
        {"uwTtiCnt1": 10, "frmNum": 2, "crnti": 6001, "usrRsrp": -55.0, "preSinr": 22.0},
        # TTI 块 11（出现空 crnti：row 3 crnti=6001 保留，row 4 crnti=6002 为最后非空须连同 row 5 一并剔除！）
        {"uwTtiCnt1": 11, "frmNum": 3, "crnti": 6001, "usrRsrp": -88.0, "preSinr": 12.0},
        {"uwTtiCnt1": 11, "frmNum": 3, "crnti": 6002, "usrRsrp": -89.0, "preSinr": 11.0},
        {"uwTtiCnt1": 11, "frmNum": 3, "crnti": "", "usrRsrp": -90.0, "preSinr": 10.0},
    ]
    write_synthetic_4186_csv(csv_file, real_4186_headers, rows)

    mount = make_run_mount(run_id="run_flow", experiment_id="exp_flow")
    summary = ingest_srs_csv(csv_file, mount, ws)
    assert summary.total_rows == 5
    assert summary.flow_dropped_rows == 2  # row 4 (last non-null crnti=6002) + row 5 (empty crnti)
    assert summary.valid_rows == 3
    assert summary.coverage_status == "partial"

    with ws.connect_duckdb(run_ids=["run_flow"]) as con:
        valid_rows = con.execute(
            "SELECT file_row_id, crnti, usrRsrp, has_sentinel_value, is_extreme_value FROM v_l1_srs_valid ORDER BY file_row_id"
        ).fetchall()
        assert [r[0] for r in valid_rows] == [1, 2, 3]
        # row 1 的 -32768 被识别为哨兵置 NULL，不污染均值
        assert valid_rows[0][2] is None and valid_rows[0][3] is True
        # row 2 的 -55.0 保留在业务视图并标记 is_extreme_value=True
        assert float(valid_rows[1][2]) == -55.0 and valid_rows[1][4] is True

        cov_statuses = {
            r[0] for r in con.execute("SELECT status FROM v_coverage_windows").fetchall()
        }
        assert "partial" in cov_statuses

    # Windows 防坑硬验收：查询结束后立即删除整个 workspace 目录，不得因句柄残留抛 PermissionError
    shutil.rmtree(ws_root)
    assert not ws_root.exists()
