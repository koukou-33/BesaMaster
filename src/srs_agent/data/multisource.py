"""Phase 5 多源零重构扩展底座（multisource.py）：
1. L2 537 调度跟踪流式接入（共享 8 个统一系统坐标列，独立落盘 l2_537.parquet）；
2. 跨源联合窗口视图 v_segment_window（双侧各自聚合再关联，杜绝笛卡尔积，业务列强制带 l1_ / s537_ 源前缀防同名冲突）；
3. DuckDB 原生 ASOF JOIN 按 available_slot <= decision_slot 计算调度前最近一次 SRS 测量（严防未来数据穿越）。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from srs_agent.data.etl_srs import PARQUET_ROW_GROUP_SIZE, compute_file_sha256
from srs_agent.data.header_norm import detect_csv_encoding_and_headers
from srs_agent.data.time_align import assign_segment_ids, parse_event_epoch_sec
from srs_agent.data.workspace import SourceFileRecord, Workspace, encode_record_id
from srs_agent.schemas import RunMount, safe_json_dumps, utc_now_iso


def ingest_l2_537_csv(
    csv_path: Path | str,
    run_mount: RunMount,
    workspace: Workspace,
) -> SourceFileRecord:
    """将 L2 537 调度跟踪 CSV 解析为携带相同 8 个系统坐标列的有序 l2_537.parquet，零重构挂载至现有 run。"""
    path = Path(csv_path).expanduser().resolve()
    if not path.exists():
        raise FileNotFoundError(f"L2 537 CSV not found: {path}")

    mount_with_537 = run_mount.model_copy(
        update={"source_types": sorted(set(run_mount.source_types) | {"L2_537"})}
    )
    workspace.ensure_run(mount_with_537)

    sha256 = compute_file_sha256(path)
    existing = workspace.find_existing_file(run_mount.run_id, sha256)
    if existing is not None:
        return existing

    enc, raw_headers = detect_csv_encoding_and_headers(path)
    py_enc = "utf8" if enc.lower().replace("-", "") in ("utf8", "utf8sig") else enc
    tbl = pacsv.read_csv(path, read_options=pacsv.ReadOptions(encoding=py_enc))
    n = tbl.num_rows
    cols = set(tbl.column_names)

    sfns = tbl.column("sfn").to_pylist() if "sfn" in cols else [0] * n
    slot_nos = tbl.column("slotNo").to_pylist() if "slotNo" in cols else [0] * n
    cells = tbl.column("logicCellId").to_pylist() if "logicCellId" in cols else [0] * n
    phy_insts = tbl.column("l2PhyCellInst").to_pylist() if "l2PhyCellInst" in cols else [None] * n
    crntis = tbl.column("crnti").to_pylist() if "crnti" in cols else [None] * n
    uw_dates = tbl.column("uwDate").to_pylist() if "uwDate" in cols else [None] * n
    uw_times = tbl.column("uwTime").to_pylist() if "uwTime" in cols else [None] * n

    # 展开 537 radio_slot（每帧 20 slot，周期 20,480 slot）
    cycle_slots = 20_480
    half_cycle = cycle_slots // 2
    radio_slots: list[int | None] = [None] * n
    domain_ids: list[str] = ["dom_0001"] * n
    prev_radio: int | None = None
    prev_ts: float | None = None
    dom_seq = 1

    for i in range(n):
        if sfns[i] is None or slot_nos[i] is None:
            continue
        mod = int(sfns[i]) * 20 + int(slot_nos[i])
        ts = parse_event_epoch_sec(
            str(uw_dates[i]) if uw_dates[i] is not None else None,
            str(uw_times[i]) if uw_times[i] is not None else None,
        )
        if prev_radio is None:
            radio = mod
        elif ts is not None and prev_ts is not None and (ts - prev_ts) < -2.0:
            dom_seq += 1
            radio = mod
        else:
            prev_mod = prev_radio % cycle_slots
            diff = (mod - prev_mod + half_cycle) % cycle_slots - half_cycle
            if diff >= -400:
                radio = prev_radio + diff
            else:
                dom_seq += 1
                radio = mod
        domain_ids[i] = f"dom_{dom_seq:04d}"
        radio_slots[i] = radio
        prev_radio = radio
        if ts is not None:
            prev_ts = ts

    file_seq = workspace.allocate_next_file_seq()
    file_id = f"f_{file_seq:04d}_{sha256[:8]}"
    file_row_ids = list(range(1, n + 1))
    record_ids = [encode_record_id(file_seq, r) for r in file_row_ids]
    cell_keys = [
        f"cell_{c if c is not None else 'na'}_{pi}"
        if pi is not None
        else f"cell_{c if c is not None else 'na'}"
        for c, pi in zip(cells, phy_insts, strict=False)
    ]
    int_crntis = [int(c) if c is not None else None for c in crntis]
    segment_ids = assign_segment_ids(
        domain_ids=domain_ids,
        cell_keys=cell_keys,
        crntis=int_crntis,
        radio_slots=radio_slots,
        file_row_ids=file_row_ids,
        max_gap_slots=workspace.settings.segment_max_gap_slots,
    )

    sort_keys = np.array(
        [
            (radio_slots[i] if radio_slots[i] is not None else (1 << 60), file_row_ids[i])
            for i in range(n)
        ],
        dtype=[("rslot", np.int64), ("frow", np.int64)],
    )
    order_idx = pa.array(np.argsort(sort_keys, order=("rslot", "frow")), type=pa.int64())

    coord_arrays: list[tuple[str, pa.Array]] = [
        ("record_id", pa.array(record_ids, type=pa.int64())),
        ("run_id", pa.array([run_mount.run_id] * n, type=pa.string())),
        ("file_id", pa.array([file_id] * n, type=pa.string())),
        ("file_row_id", pa.array(file_row_ids, type=pa.int64())),
        ("domain_id", pa.array(domain_ids, type=pa.string())),
        ("radio_slot", pa.array(radio_slots, type=pa.int64())),
        ("cell_key", pa.array(cell_keys, type=pa.string())),
        ("segment_id", pa.array(segment_ids, type=pa.string())),
    ]
    existing_names = {k for k, _ in coord_arrays}
    for col_name in tbl.column_names:
        if col_name not in existing_names:
            coord_arrays.append((col_name, tbl.column(col_name).combine_chunks()))

    out_tbl = pa.Table.from_arrays(
        [a for _, a in coord_arrays],
        names=[k for k, _ in coord_arrays],
    ).take(order_idx)

    run_dir = workspace.parquet_dir / run_mount.run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    pq_path = run_dir / f"{file_id}_l2_537_main.parquet"
    cov_path = run_dir / f"{file_id}_l2_537_coverage.parquet"

    pq.write_table(
        out_tbl,
        pq_path,
        compression="zstd",
        row_group_size=PARQUET_ROW_GROUP_SIZE,
        write_statistics=True,
    )
    valid_slots = [s for s in radio_slots if s is not None]
    cov_tbl = pa.Table.from_pylist(
        [
            {
                "run_id": run_mount.run_id,
                "source_type": "L2_537",
                "domain_id": "dom_0001",
                "cell_key": cell_keys[0] if cell_keys else "cell_na",
                "window_start_slot": min(valid_slots) if valid_slots else 0,
                "window_end_slot": (max(valid_slots) + 1) if valid_slots else 0,
                "status": "complete",
                "flow_ctrl_dropped_cnt": 0,
                "evidence_note": "l2_537_ingested",
            }
        ]
    )
    pq.write_table(cov_tbl, cov_path, compression="zstd")

    rec = SourceFileRecord(
        file_id=file_id,
        file_seq=file_seq,
        run_id=run_mount.run_id,
        source_type="L2_537",
        format_version="v1",
        original_name=path.name,
        sha256=sha256,
        byte_size=path.stat().st_size,
        total_rows=n,
        valid_rows=len(valid_slots),
        flow_dropped_rows=0,
        short_row_cnt=0,
        extra_col_row_cnt=0,
        rejected_row_cnt=0,
        align_status="aligned",
        column_profile_json=safe_json_dumps(
            {"total_columns": len(raw_headers), "source_type": "L2_537"}
        ),
        main_parquet_path=str(pq_path),
        arrays_parquet_path=None,
        coverage_parquet_path=str(cov_path),
        rejects_parquet_path=None,
        source_aliases_json=safe_json_dumps([str(path)]),
        created_at=utc_now_iso(),
    )
    workspace.register_source_file(rec)
    return rec


def mount_multisource_views(
    con: duckdb.DuckDBPyConnection,
    workspace: Workspace,
    run_ids: list[str] | None = None,
    window_slots: int = 2000,
) -> bool:
    """在当前 DuckDB 会话挂载 v_l2_537_valid 及强制带源前缀 (l1_ / s537_) 的防笛卡尔积联合视图 v_segment_window。"""
    s537_files = workspace.list_source_files(run_ids=run_ids, source_type="L2_537")
    s537_paths = [f.main_parquet_path for f in s537_files if Path(f.main_parquet_path).exists()]
    if not s537_paths:
        return False

    pq_list = Workspace._sql_quote_paths(s537_paths)
    con.execute(
        f"""
        CREATE OR REPLACE VIEW v_l2_537_valid AS
        SELECT * FROM read_parquet({pq_list}, union_by_name=true)
        WHERE radio_slot IS NOT NULL;
        """
    )

    # 检测两侧可选业务列以构造强制带前缀的双侧独立聚合再关联视图（杜绝跨源同名冲突如 preSinr 与行级笛卡尔积膨胀）
    tables = {r[0] for r in con.execute("SHOW TABLES").fetchall()}
    if "v_l1_srs_valid" in tables:
        l1_cols = {r[0] for r in con.execute("DESCRIBE v_l1_srs_valid").fetchall()}
        l2_cols = {r[0] for r in con.execute("DESCRIBE v_l2_537_valid").fetchall()}

        l1_rsrp_expr = "AVG(usrRsrp)" if "usrRsrp" in l1_cols else "NULL"
        l1_sinr_expr = "AVG(preSinr)" if "preSinr" in l1_cols else "NULL"
        l1_ni_expr = "AVG(srsUeNiDb)" if "srsUeNiDb" in l1_cols else "NULL"

        l2_bytes_expr = "SUM(tbBytes)" if "tbBytes" in l2_cols else "NULL"
        l2_mcs_expr = "AVG(mcsIndex)" if "mcsIndex" in l2_cols else "NULL"
        l2_rb_expr = "AVG(schedRbNum)" if "schedRbNum" in l2_cols else "NULL"
        l2_sinr_expr = "AVG(preSinr)" if "preSinr" in l2_cols else "NULL"

        con.execute(
            f"""
            CREATE OR REPLACE VIEW v_segment_window AS
            WITH l1_agg AS (
                SELECT
                    run_id,
                    domain_id,
                    logicCellId,
                    crnti,
                    (radio_slot // {int(window_slots)}) * {int(window_slots)} AS window_start_slot,
                    COUNT(*) AS l1_srs_cnt,
                    {l1_rsrp_expr} AS l1_rsrp_avg,
                    {l1_sinr_expr} AS l1_presinr_avg,
                    {l1_ni_expr} AS l1_ni_avg
                FROM v_l1_srs_valid
                GROUP BY 1, 2, 3, 4, 5
            ),
            l2_agg AS (
                SELECT
                    run_id,
                    domain_id,
                    logicCellId,
                    crnti,
                    (radio_slot // {int(window_slots)}) * {int(window_slots)} AS window_start_slot,
                    COUNT(*) AS s537_sched_cnt,
                    {l2_bytes_expr} AS s537_bytes_sum,
                    {l2_mcs_expr} AS s537_mcs_avg,
                    {l2_rb_expr} AS s537_rb_avg,
                    {l2_sinr_expr} AS s537_presinr_avg
                FROM v_l2_537_valid
                GROUP BY 1, 2, 3, 4, 5
            )
            SELECT
                COALESCE(l1.run_id, l2.run_id) AS run_id,
                COALESCE(l1.domain_id, l2.domain_id) AS domain_id,
                COALESCE(l1.logicCellId, l2.logicCellId) AS logicCellId,
                COALESCE(l1.crnti, l2.crnti) AS crnti,
                COALESCE(l1.window_start_slot, l2.window_start_slot) AS window_start_slot,
                COALESCE(l1.l1_srs_cnt, 0) AS l1_srs_cnt,
                l1.l1_rsrp_avg,
                l1.l1_presinr_avg,
                l1.l1_ni_avg,
                COALESCE(l2.s537_sched_cnt, 0) AS s537_sched_cnt,
                l2.s537_bytes_sum,
                l2.s537_mcs_avg,
                l2.s537_rb_avg,
                l2.s537_presinr_avg
            FROM l1_agg l1
            FULL OUTER JOIN l2_agg l2
              ON l1.run_id = l2.run_id
             AND l1.domain_id = l2.domain_id
             AND l1.logicCellId = l2.logicCellId
             AND l1.crnti = l2.crnti
             AND l1.window_start_slot = l2.window_start_slot;
            """
        )
    return True


def query_l2_sched_with_asof_srs(
    workspace: Workspace,
    run_id: str,
    max_staleness_slots: int = 400,
) -> list[dict[str, Any]]:
    """使用 DuckDB 原生 ASOF JOIN 查找每次 537 调度决策时刻 (decision_slot) 之前最近一次可用 SRS 测量 (available_slot <= decision_slot)。"""
    with workspace.connect_duckdb(run_ids=[run_id]) as con:
        has_537 = mount_multisource_views(con, workspace, run_ids=[run_id])
        if not has_537:
            raise ValueError(f"No L2_537 files mounted in run '{run_id}'.")

        q = """
            SELECT
                s.record_id AS s537_record_id,
                s.logicCellId,
                s.crnti,
                s.radio_slot AS decision_slot,
                s.mcsIndex AS s537_mcs,
                s.tbBytes AS s537_bytes,
                s.preSinr AS s537_presinr,
                l.record_id AS l1_record_id,
                l.radio_slot AS l1_available_slot,
                (s.radio_slot - l.radio_slot) AS srs_age_slots,
                l.usrRsrp AS l1_usr_rsrp,
                l.preSinr AS l1_presinr
            FROM v_l2_537_valid s
            ASOF LEFT JOIN v_l1_srs_valid l
              ON s.run_id = l.run_id
             AND s.domain_id = l.domain_id
             AND s.logicCellId = l.logicCellId
             AND s.crnti = l.crnti
             AND s.radio_slot >= l.radio_slot
            ORDER BY s.radio_slot, s.record_id
        """
        cur = con.execute(q)
        col_names = [d[0] for d in cur.description]
        out: list[dict[str, Any]] = []
        for row in cur.fetchall():
            item = dict(zip(col_names, row, strict=False))
            age = item.get("srs_age_slots")
            if age is not None and int(age) > max_staleness_slots:
                item["l1_is_stale"] = True
            else:
                item["l1_is_stale"] = False
            out.append(item)
        return out
