"""Phase 5 多源零重构扩展验证测试：
1. L1_SRS 与 L2_537 同名字段（如 preSinr）命名空间隔离零冲突；
2. v_segment_window 双侧独立聚合避免行级笛卡尔积膨胀，且强制带 l1_ / s537_ 前缀；
3. DuckDB ASOF JOIN 严格满足 l1_available_slot <= decision_slot（绝不穿越未来 SRS 测量）。
"""

from __future__ import annotations

import csv
from pathlib import Path

from srs_agent.data.etl_srs import ingest_srs_csv
from srs_agent.data.multisource import (
    ingest_l2_537_csv,
    mount_multisource_views,
    query_l2_sched_with_asof_srs,
)
from srs_agent.data.workspace import Workspace, make_run_mount
from tests.conftest import write_synthetic_4186_csv


def test_l1_srs_and_l2_537_zero_conflict_window_and_causal_asof_join(
    tmp_path: Path,
    temp_workspace: Workspace,
    real_4186_headers: list[str],
) -> None:
    mount = make_run_mount("dual_run", "exp_dual")

    # L1 SRS 在 slot = 20 (frm 1, slot 0, preSinr=10.0) 与 slot = 60 (frm 3, slot 0, preSinr=18.0) 各上报一次
    l1_rows = [
        {"uwTtiCnt1": 1, "frmNum": 1, "subFrmNum": 0, "slotId": 0, "logicCellId": 101, "crnti": 5501, "usrRsrp": -90.0, "preSinr": 10.0},
        {"uwTtiCnt1": 2, "frmNum": 3, "subFrmNum": 0, "slotId": 0, "logicCellId": 101, "crnti": 5501, "usrRsrp": -82.0, "preSinr": 18.0},
    ]
    l1_csv = write_synthetic_4186_csv(tmp_path / "l1.csv", real_4186_headers, l1_rows)
    ingest_srs_csv(l1_csv, mount, temp_workspace)

    # L2 537 在 slot = 15 (早于首次 SRS)、slot = 35 (应命中 slot=20 的 SRS) 与 slot = 65 (应命中 slot=60 的 SRS) 发生调度
    # 同时携带同名列 preSinr (= 99.0) 验证与 l1_srs.preSinr 零冲突！
    l2_csv = tmp_path / "l2_537.csv"
    with l2_csv.open("w", encoding="utf-8-sig", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["uwDate", "uwTime", "sfn", "slotNo", "logicCellId", "crnti", "mcsIndex", "schedRbNum", "tbBytes", "preSinr"])
        w.writerow(["2026/10/11", "10:00:00", 0, 15, 101, 5501, 12, 20, 1500, 99.0])  # slot 15
        w.writerow(["2026/10/11", "10:00:00", 1, 15, 101, 5501, 16, 24, 2400, 99.0])  # slot 35
        w.writerow(["2026/10/11", "10:00:00", 3, 5, 101, 5501, 24, 50, 6800, 99.0])   # slot 65

    ingest_l2_537_csv(l2_csv, mount, temp_workspace)

    # 1. 验证跨源窗口视图防笛卡尔积与强制源前缀隔离
    with temp_workspace.connect_duckdb(run_ids=["dual_run"]) as con:
        assert mount_multisource_views(con, temp_workspace, run_ids=["dual_run"], window_slots=2000) is True
        win_row = con.execute(
            "SELECT l1_srs_cnt, l1_presinr_avg, s537_sched_cnt, s537_bytes_sum, s537_presinr_avg FROM v_segment_window"
        ).fetchone()
        assert win_row is not None
        # 若发生笛卡尔积计数会变成 2*3=6；双侧各自聚合后精确保持 l1=2, s537=3, bytes=10700
        assert int(win_row[0]) == 2
        assert float(win_row[1]) == 14.0
        assert int(win_row[2]) == 3
        assert int(win_row[3]) == 10700
        assert float(win_row[4]) == 99.0

    # 2. 验证因果 ASOF JOIN：decision_slot=15 无历史 SRS (NULL)；slot=35 命中 slot=20 (preSinr=10)；slot=65 命中 slot=60 (preSinr=18)
    joined = query_l2_sched_with_asof_srs(temp_workspace, run_id="dual_run")
    assert len(joined) == 3

    assert joined[0]["decision_slot"] == 15
    assert joined[0]["l1_available_slot"] is None  # 严禁未来 slot=20 穿越到 slot=15！

    assert joined[1]["decision_slot"] == 35
    assert joined[1]["l1_available_slot"] == 20
    assert joined[1]["srs_age_slots"] == 15
    assert float(joined[1]["l1_presinr"]) == 10.0

    assert joined[2]["decision_slot"] == 65
    assert joined[2]["l1_available_slot"] == 60
    assert joined[2]["srs_age_slots"] == 5
    assert float(joined[2]["l1_presinr"]) == 18.0
