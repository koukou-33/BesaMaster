"""Layer 1 四步极速向量化无损 ETL 与文件级多进程并发引擎（etl_srs.py，v5.1）。

核心流水线（严格对齐 01_DATA_ETL_AND_STORAGE.md）：
1. Step 1: 仅读首行表头，执行零硬编码动态 TLV 分段与大小写不敏感唯一化（< 5 ms）；
2. Step 2: 8 MB 缓冲区 C 级字节流预扫（line.count(b',')），0.15s/200MB 精确定位短行/超列行并隔离二进制 NUL/坏引号乱码行；
3. Step 3 (Pass 1): DuckDB C++ 引擎（auto_detect=false，全列 VARCHAR + null_padding=true）向量化全量扫描非空列与全空列；
4. Step 4 (合并 Pass 2): 单次 read_csv 同时投影活跃主列并 list_value() 折叠非空长数组进内存 TEMP TABLE stage_raw：
   - 复合三元组块键 (uwTtiCnt1, logicCellId, symIdx) + 行号连续性校验，采用严格 first_bad_idx - 1 规则截断流控；
   - 注入 8 个统一系统坐标列，清洗硬件哨兵值（-32768 / 65535 / NaN / Inf），保留物理极端值并打标 is_extreme_value；
   - 按 (run_id, radio_slot, file_row_id) 有序导出 ZSTD 主表 main.parquet、长数组附表 arrays.parquet 与 coverage_windows.parquet；
5. 支持 ProcessPoolExecutor 文件级多进程并发（独立 tmp/w_{pid} 目录，主进程统一提交 SQLite 元数据）。
"""

from __future__ import annotations

import concurrent.futures
import csv
import hashlib
import math
import os
import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from srs_agent.data.header_norm import (
    CORE_WHITELIST,
    HeaderPlan,
    detect_csv_encoding_and_headers,
    normalize_srs_headers,
)
from srs_agent.data.input_resolver import resolve_input_paths
from srs_agent.data.time_align import (
    ShardAnchor,
    align_run_shards,
    assign_segment_ids,
    unroll_single_file_slots,
)
from srs_agent.data.workspace import (
    SourceFileRecord,
    Workspace,
    encode_record_id,
    parse_column_profile,
)
from srs_agent.knowledge.catalog import FieldCatalog, load_field_catalog
from srs_agent.schemas import ColumnProfileEntry, RunMount, RunStatus, safe_json_dumps, utc_now_iso

PARQUET_ROW_GROUP_SIZE = 16_384
STRING_FORCE_COLS = frozenset({"uwDate", "uwTime", "uwTag1", "tag"})


@dataclass
class IngestSummary:
    """单文件 ETL 执行摘要。"""

    file_id: str
    run_id: str
    deduplicated: bool
    total_rows: int
    valid_rows: int
    flow_dropped_rows: int
    short_row_cnt: int
    extra_col_row_cnt: int
    rejected_row_cnt: int
    kept_main_columns: int
    dropped_null_columns: int
    kept_array_families: list[str]
    align_status: str
    coverage_status: str
    main_parquet_path: str
    arrays_parquet_path: str | None
    rejects_parquet_path: str | None = None
    elapsed_sec: float = 0.0


@dataclass
class BatchIngestResult:
    """混合文件/文件夹批量导入总结果（支持 PARTIAL_READY 部分成功与多进程并发）。"""

    run_id: str
    run_status: RunStatus
    ingested_files: list[IngestSummary] = field(default_factory=list)
    failed_files: list[dict[str, str]] = field(default_factory=list)
    deduplicated_paths: list[tuple[str, str]] = field(default_factory=list)
    ignored_dir_files: list[str] = field(default_factory=list)
    elapsed_sec: float = 0.0


@dataclass(frozen=True)
class _RejectedLineInfo:
    file_row_id: int
    error_type: str
    error_message: str
    raw_preview: str


@dataclass
class _PrescanResult:
    total_physical_rows: int
    short_row_ids: list[int]
    extra_row_ids: list[int]
    rejected_items: list[_RejectedLineInfo]
    effective_csv_path: Path
    cleanup_temp_csv: bool
    stage_to_phys_row_ids: list[int] | None  # None 表示 1..N 一一对应无坏行间隙


def _sql_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _sql_str(val: str) -> str:
    return "'" + val.replace("\\", "/").replace("'", "''") + "'"


def compute_file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(1024 * 1024):
            h.update(chunk)
    return h.hexdigest()


def _fast_prescan_and_prepare_csv(
    csv_path: Path,
    encoding: str,
    expected_cols: int,
    temp_dir: Path,
) -> _PrescanResult:
    """Step 2：8 MB 缓冲 C 级 bytes.count(b',') 极速预扫。
    - 常规干净或仅含短行的 UTF-8 CSV 零拷贝直通 DuckDB；
    - 仅当存在断引号/二进制 NUL/乱码坏行、超长多列行或非 UTF-8 编码（如 GBK）时，流式写出净化临时 CSV 并保留精确物理行号映射。
    """
    codec = "utf-8-sig" if encoding.lower() in ("utf8", "utf-8", "utf-8-sig") else encoding
    is_utf8 = codec == "utf-8-sig"
    expected_commas = expected_cols - 1

    short_row_ids: list[int] = []
    extra_row_ids: list[int] = []
    rejected_items: list[_RejectedLineInfo] = []
    total_rows = 0

    # 第一遍纯 C 字节级高速扫描（200 MB 仅需 ~0.12 s）
    needs_sanitized_copy = not is_utf8
    with csv_path.open("rb", buffering=8 * 1024 * 1024) as fb:
        _ = fb.readline()  # 跳过表头
        for raw_bytes in fb:
            stripped = raw_bytes.rstrip(b"\r\n")
            if not stripped:
                continue
            total_rows += 1
            row_id = total_rows

            if b"\x00" in stripped:
                rejected_items.append(
                    _RejectedLineInfo(
                        file_row_id=row_id,
                        error_type="BINARY_NUL_BYTE",
                        error_message="Line contains binary NUL byte corruption.",
                        raw_preview=stripped[:160].decode("latin1", errors="replace"),
                    )
                )
                needs_sanitized_copy = True
                continue

            # 仅在行内出现非 ASCII 字节或引号时做严格解码/引号闭合校验
            has_quote = b'"' in stripped
            is_ascii = stripped.isascii()
            if not is_ascii or not is_utf8 or has_quote:
                try:
                    line_str = stripped.decode(codec, errors="strict")
                except UnicodeDecodeError as exc:
                    rejected_items.append(
                        _RejectedLineInfo(
                            file_row_id=row_id,
                            error_type="UNICODE_DECODE_ERROR",
                            error_message=str(exc),
                            raw_preview=stripped[:160].decode("latin1", errors="replace"),
                        )
                    )
                    needs_sanitized_copy = True
                    continue

                if has_quote:
                    try:
                        parsed_fields = next(csv.reader([line_str], strict=True))
                    except csv.Error as exc:
                        rejected_items.append(
                            _RejectedLineInfo(
                                file_row_id=row_id,
                                error_type="CSV_QUOTE_MALFORMED",
                                error_message=str(exc),
                                raw_preview=line_str[:160],
                            )
                        )
                        needs_sanitized_copy = True
                        continue
                    flen = len(parsed_fields)
                    if flen < expected_cols:
                        short_row_ids.append(row_id)
                    elif flen > expected_cols:
                        extra_row_ids.append(row_id)
                        needs_sanitized_copy = True
                    continue

            commas = stripped.count(b",")
            if commas < expected_commas:
                short_row_ids.append(row_id)
            elif commas > expected_commas:
                extra_row_ids.append(row_id)
                needs_sanitized_copy = True

    if not needs_sanitized_copy:
        return _PrescanResult(
            total_physical_rows=total_rows,
            short_row_ids=short_row_ids,
            extra_row_ids=extra_row_ids,
            rejected_items=rejected_items,
            effective_csv_path=csv_path,
            cleanup_temp_csv=False,
            stage_to_phys_row_ids=None,
        )

    # 慢路径（仅针对含断引号/NUL/超列/GBK 的异常文件）：写出 UTF-8 净化临时流并记录 stage -> 物理行号映射
    temp_dir.mkdir(parents=True, exist_ok=True)
    clean_csv = temp_dir / f"clean_{os.getpid()}_{uuid.uuid4().hex[:8]}.csv"
    rejected_set = {r.file_row_id for r in rejected_items}
    extra_set = set(extra_row_ids)
    stage_to_phys: list[int] = []

    with (
        csv_path.open("rb", buffering=4 * 1024 * 1024) as src_fb,
        clean_csv.open("w", encoding="utf-8", newline="", buffering=4 * 1024 * 1024) as dst_ft,
    ):
        hdr_bytes = src_fb.readline()
        dst_ft.write(hdr_bytes.decode(codec, errors="replace").rstrip("\r\n") + "\n")
        phys_idx = 0
        writer = csv.writer(dst_ft, lineterminator="\n")
        for raw_bytes in src_fb:
            stripped = raw_bytes.rstrip(b"\r\n")
            if not stripped:
                continue
            phys_idx += 1
            if phys_idx in rejected_set:
                continue
            line_str = stripped.decode(codec, errors="strict")
            if phys_idx in extra_set:
                if '"' in line_str:
                    flds = next(csv.reader([line_str], strict=True))[:expected_cols]
                    writer.writerow(flds)
                else:
                    dst_ft.write(",".join(line_str.split(",")[:expected_cols]) + "\n")
            else:
                dst_ft.write(line_str + "\n")
            stage_to_phys.append(phys_idx)

    return _PrescanResult(
        total_physical_rows=total_rows,
        short_row_ids=short_row_ids,
        extra_row_ids=extra_row_ids,
        rejected_items=rejected_items,
        effective_csv_path=clean_csv,
        cleanup_temp_csv=True,
        stage_to_phys_row_ids=stage_to_phys,
    )


def _bracket_equal_fill_inplace(
    values: list[float | int | None],
    domain_ids: list[str],
    cell_keys: list[str],
    sorted_indices: np.ndarray,
) -> None:
    """同 (domain_id, cell_key) 按时间序首尾两端已知值完全相等时补齐中间空洞。"""
    groups: dict[tuple[str, str], list[int]] = {}
    for idx in sorted_indices:
        i = int(idx)
        groups.setdefault((domain_ids[i], cell_keys[i]), []).append(i)

    for idxs in groups.values():
        m = len(idxs)
        pos = 0
        while pos < m:
            if values[idxs[pos]] is not None:
                pos += 1
                continue
            gap_start = pos
            while pos < m and values[idxs[pos]] is None:
                pos += 1
            if gap_start > 0 and pos < m:
                left_v = values[idxs[gap_start - 1]]
                right_v = values[idxs[pos]]
                if left_v is not None and right_v is not None and left_v == right_v:
                    for fill_p in range(gap_start, pos):
                        values[idxs[fill_p]] = left_v


def _extract_quick_shard_anchor(
    csv_path: Path,
    file_id: str,
    scs_khz: int = 30,
    explicit_encoding: str | None = None,
) -> ShardAnchor:
    """多文件并发前极速读取首尾少量有效行提取时钟锚点（< 15 ms），供主进程完成跨分片对齐。"""
    enc, raw_headers = detect_csv_encoding_and_headers(csv_path, explicit_encoding=explicit_encoding)
    plan = normalize_srs_headers(raw_headers, encoding=enc)
    name_to_idx = {c: i for i, c in enumerate(plan.normalized_names)}
    needed = ("frmNum", "subFrmNum", "slotId", "uwDate", "uwTime")
    if not all(k in name_to_idx for k in needed):
        return ShardAnchor(file_id=file_id, start_epoch=None, start_slot_in_cycle=None, end_epoch=None, end_slot_in_cycle=None, end_cycle_offset=0)

    codec = "utf-8-sig" if enc.lower() in ("utf8", "utf-8", "utf-8-sig") else enc
    head_lines: list[bytes] = []
    tail_chunk: bytes = b""
    with csv_path.open("rb") as fb:
        _ = fb.readline()
        for _ in range(30):
            ln = fb.readline()
            if not ln:
                break
            if ln.strip() and b"\x00" not in ln:
                head_lines.append(ln)
        fb.seek(0, os.SEEK_END)
        fsize = fb.tell()
        seek_pos = max(0, fsize - 512 * 1024)
        fb.seek(seek_pos)
        if seek_pos > 0:
            _ = fb.readline()  # 丢弃半截行
        tail_chunk = fb.read()

    tail_lines = [ln for ln in tail_chunk.splitlines()[-30:] if ln.strip() and b"\x00" not in ln]
    sample_lines = head_lines[:5] + tail_lines[-5:]

    frms, subs, slots, dates, times = [], [], [], [], []
    for raw_b in sample_lines:
        try:
            s = raw_b.decode(codec, errors="strict").rstrip("\r\n")
            flds = next(csv.reader([s])) if '"' in s else s.split(",")
            frms.append(int(float(flds[name_to_idx["frmNum"]])) if name_to_idx["frmNum"] < len(flds) and flds[name_to_idx["frmNum"]].strip() else None)
            subs.append(int(float(flds[name_to_idx["subFrmNum"]])) if name_to_idx["subFrmNum"] < len(flds) and flds[name_to_idx["subFrmNum"]].strip() else None)
            slots.append(int(float(flds[name_to_idx["slotId"]])) if name_to_idx["slotId"] < len(flds) and flds[name_to_idx["slotId"]].strip() else None)
            dates.append(flds[name_to_idx["uwDate"]].strip() or None if name_to_idx["uwDate"] < len(flds) else None)
            times.append(flds[name_to_idx["uwTime"]].strip() or None if name_to_idx["uwTime"] < len(flds) else None)
        except (ValueError, UnicodeDecodeError, csv.Error):
            continue

    tl = unroll_single_file_slots(frms, subs, slots, dates, times, scs_khz=scs_khz)
    valid_i = [i for i, m in enumerate(tl.slot_in_cycles) if m is not None]
    if not valid_i:
        return ShardAnchor(file_id=file_id, start_epoch=None, start_slot_in_cycle=None, end_epoch=None, end_slot_in_cycle=None, end_cycle_offset=0)
    return ShardAnchor(
        file_id=file_id,
        start_epoch=tl.event_epochs[valid_i[0]],
        start_slot_in_cycle=tl.slot_in_cycles[valid_i[0]],
        end_epoch=tl.event_epochs[valid_i[-1]],
        end_slot_in_cycle=tl.slot_in_cycles[valid_i[-1]],
        end_cycle_offset=(tl.radio_slots[valid_i[-1]] or 0) // 20_480,
        has_internal_breaks=bool(tl.break_row_indices),
    )


@dataclass(frozen=True)
class _WorkerJobSpec:
    csv_path: str
    sha256: str
    source_aliases: list[str]
    file_seq: int
    file_id: str
    run_id: str
    parquet_run_dir: str
    worker_temp_base: str
    knowledge_dir: str
    scs_khz: int
    segment_max_gap_slots: int
    duckdb_threads: int
    duckdb_memory_limit: str
    explicit_encoding: str | None
    pre_aligned: tuple[int, str, str] | None  # (cycle_offset, domain_prefix, align_status)


def _execute_vectorized_file_etl(job: _WorkerJobSpec) -> tuple[SourceFileRecord, IngestSummary, ShardAnchor]:
    """执行单文件完整四步 DuckDB 向量化无损 ETL（可在主进程或子进程池独立运行，零 SQLite 竞争）。"""
    t0 = time.perf_counter()
    path = Path(job.csv_path).resolve()
    cat = load_field_catalog("l1_srs", "v1", knowledge_dir=job.knowledge_dir)
    worker_tmp = Path(job.worker_temp_base) / f"w_{os.getpid()}"
    worker_tmp.mkdir(parents=True, exist_ok=True)
    run_pq_dir = Path(job.parquet_run_dir)
    run_pq_dir.mkdir(parents=True, exist_ok=True)

    # Step 1: 读首行表头 + 动态零硬编码规范化
    enc, raw_headers = detect_csv_encoding_and_headers(path, explicit_encoding=job.explicit_encoding)
    if len(raw_headers) < 8:
        raise ValueError(
            f"Invalid NR_SRS header in {path.name}: only {len(raw_headers)} columns found."
        )
    plan: HeaderPlan = normalize_srs_headers(raw_headers, catalog=cat, encoding=enc)
    norm_names = plan.normalized_names
    n_cols = plan.total_columns

    # Step 2: C 级字节流预扫短行/超列/坏行
    prescan = _fast_prescan_and_prepare_csv(path, enc, n_cols, worker_tmp)
    accepted_rows = prescan.total_physical_rows - len(prescan.rejected_items)
    if accepted_rows <= 0:
        if prescan.cleanup_temp_csv:
            prescan.effective_csv_path.unlink(missing_ok=True)
        raise ValueError(
            f"CSV {path.name} contains zero parseable data rows (rejected={len(prescan.rejected_items)})."
        )

    columns_spec = (
        "{"
        + ", ".join(f"{_sql_str(c)}: 'VARCHAR'" for c in norm_names)
        + "}"
    )
    read_csv_expr = (
        f"read_csv({_sql_str(str(prescan.effective_csv_path))}, "
        f"header=true, delim=',', quote='\"', "
        f"columns={columns_spec}, auto_detect=false, "
        f"nullstr='', null_padding=true, strict_mode=false, "
        f"parallel=true, ignore_errors=false)"
    )

    main_pq_path = run_pq_dir / f"{job.file_id}_l1_srs_main.parquet"
    cov_pq_path = run_pq_dir / f"{job.file_id}_coverage_windows.parquet"
    arr_pq_path: Path | None = None
    rej_pq_path: Path | None = None

    try:
        with duckdb.connect(":memory:") as con:
            con.execute(f"SET threads={int(job.duckdb_threads)};")
            con.execute(f"SET memory_limit={_sql_str(job.duckdb_memory_limit)};")
            con.execute("SET preserve_insertion_order=true;")
            con.execute(f"SET temp_directory={_sql_str(str(worker_tmp))};")

            # Step 3 (Pass 1): DuckDB C++ 全量向量化统计每列非空行数（零采样）
            count_sql = ", ".join(f"COUNT({_sql_ident(c)})" for c in norm_names)
            counts_row = con.execute(f"SELECT {count_sql} FROM {read_csv_expr}").fetchone()
            assert counts_row is not None
            non_null_counts = [int(v or 0) for v in counts_row]
            col_nn_map = dict(zip(norm_names, non_null_counts, strict=False))

            # 判定活跃长数组族（保留从下标 0 到最大非空下标的完整前缀，防止稀疏下标错位）与活跃短数组族
            active_long_arrays: dict[str, list[str]] = {}
            active_short_members: set[str] = set()
            dropped_array_cols: set[int] = set()

            for fam_name, fam_plan in plan.array_families.items():
                fam_nn = sum(non_null_counts[idx] for idx in fam_plan.col_indices)
                if fam_plan.storage_target == "arrays_list":
                    if fam_nn > 0:
                        max_pos = max(
                            pos
                            for pos, c_idx in enumerate(fam_plan.col_indices)
                            if non_null_counts[c_idx] > 0
                        )
                        active_long_arrays[fam_name] = list(
                            fam_plan.normalized_names[: max_pos + 1]
                        )
                    else:
                        dropped_array_cols.update(fam_plan.col_indices)
                else:
                    if fam_nn > 0:
                        active_short_members.update(fam_plan.normalized_names)
                    else:
                        dropped_array_cols.update(fam_plan.col_indices)

            keep_main_cols: list[str] = []
            profile_entries: list[dict[str, Any]] = []
            dropped_null_count = 0

            for col in plan.columns:
                nn = non_null_counts[col.col_index]
                fspec = cat.get_field_spec(col.normalized_name)
                if col.storage_target == "arrays_list":
                    if col.col_index in dropped_array_cols:
                        st = "ALL_NULL_DROPPED"
                        tgt = "dropped"
                        dropped_null_count += 1
                    else:
                        st = "AVAILABLE" if nn == accepted_rows else "PARTIAL_NULL"
                        tgt = "arrays_list"
                elif col.storage_target == "main_flat":
                    if col.normalized_name in active_short_members or col.never_drop:
                        st = "AVAILABLE" if nn == accepted_rows else "PARTIAL_NULL"
                        tgt = "main_flat"
                        keep_main_cols.append(col.normalized_name)
                    else:
                        st = "ALL_NULL_DROPPED"
                        tgt = "dropped"
                        dropped_null_count += 1
                else:
                    if nn == 0 and not col.never_drop:
                        st = "ALL_NULL_DROPPED"
                        tgt = "dropped"
                        dropped_null_count += 1
                    else:
                        st = "AVAILABLE" if (nn == accepted_rows and accepted_rows > 0) else "PARTIAL_NULL"
                        tgt = "main_scalar"
                        keep_main_cols.append(col.normalized_name)

                profile_entries.append(
                    ColumnProfileEntry(
                        col_index=col.col_index,
                        raw_name=col.raw_name,
                        normalized_name=col.normalized_name,
                        tlv_segment=col.tlv_segment,
                        storage_target=tgt,  # type: ignore[arg-type]
                        status=st,  # type: ignore[arg-type]
                        non_null_count=nn,
                        total_rows=accepted_rows,
                        data_level=fspec.data_level,
                        unit=fspec.unit,
                    ).model_dump()
                )

            # Step 4 (合并 Pass 2): 单次 read_csv 同时投影活跃主列 + list_value 折叠长数组至内存 TEMP TABLE stage_raw
            stage_proj: list[str] = ["ROW_NUMBER() OVER () AS __stage_seq"]
            for c in keep_main_cols:
                qi = _sql_ident(c)
                stage_proj.append(f"NULLIF(TRIM(src.{qi}), '') AS {qi}")

            arr_alias_pairs: list[tuple[str, str]] = []
            for idx_a, (fam_name, m_cols) in enumerate(active_long_arrays.items()):
                arr_alias = f"__arr_{idx_a}_{fam_name}"
                items_sql = ", ".join(
                    f"CASE WHEN TRY_CAST(src.{_sql_ident(mc)} AS FLOAT) IN (-32768.0, 65535.0) "
                    f"OR isnan(TRY_CAST(src.{_sql_ident(mc)} AS FLOAT)) "
                    f"OR isinf(TRY_CAST(src.{_sql_ident(mc)} AS FLOAT)) "
                    f"THEN NULL ELSE TRY_CAST(src.{_sql_ident(mc)} AS FLOAT) END"
                    for mc in m_cols
                )
                stage_proj.append(f"list_value({items_sql}) AS {_sql_ident(arr_alias)}")
                arr_alias_pairs.append((fam_name, arr_alias))

            con.execute(
                f"CREATE TEMP TABLE stage_raw AS SELECT {', '.join(stage_proj)} FROM {read_csv_expr} AS src;"
            )

            stage_cnt = int(con.execute("SELECT COUNT(*) FROM stage_raw").fetchone()[0])  # type: ignore[index]
            if prescan.stage_to_phys_row_ids is not None and len(prescan.stage_to_phys_row_ids) == stage_cnt:
                phys_row_ids = prescan.stage_to_phys_row_ids
            else:
                phys_row_ids = list(range(1, stage_cnt + 1))

            # 从内存表快速拉取轻量时间/身份锚点列计算统一 radio_slot、domain_id、segment_id 及小区连续参数补齐
            keep_set = set(keep_main_cols)
            coord_fetch_exprs = [
                "TRY_CAST(\"frmNum\" AS BIGINT)" if "frmNum" in keep_set else "NULL",
                "TRY_CAST(\"subFrmNum\" AS BIGINT)" if "subFrmNum" in keep_set else "NULL",
                "TRY_CAST(\"slotId\" AS BIGINT)" if "slotId" in keep_set else "NULL",
                "\"uwDate\"" if "uwDate" in keep_set else "NULL",
                "\"uwTime\"" if "uwTime" in keep_set else "NULL",
                "TRY_CAST(\"logicCellId\" AS BIGINT)" if "logicCellId" in keep_set else "NULL",
                "TRY_CAST(\"l2PhyCellInst\" AS BIGINT)" if "l2PhyCellInst" in keep_set else "NULL",
                "TRY_CAST(\"crnti\" AS BIGINT)" if "crnti" in keep_set else "NULL",
            ]
            fill_cols = [c for c in cat.cell_continuity_fields if c in keep_set]
            for fc in fill_cols:
                coord_fetch_exprs.append(f"TRY_CAST({_sql_ident(fc)} AS DOUBLE)")

            coord_rows = con.execute(
                f"SELECT {', '.join(coord_fetch_exprs)} FROM stage_raw ORDER BY __stage_seq"
            ).fetchall()

            frm_nums = [int(r[0]) if r[0] is not None else None for r in coord_rows]
            sub_nums = [int(r[1]) if r[1] is not None else None for r in coord_rows]
            slot_ids = [int(r[2]) if r[2] is not None else None for r in coord_rows]
            uw_dates = [str(r[3]) if r[3] is not None else None for r in coord_rows]
            uw_times = [str(r[4]) if r[4] is not None else None for r in coord_rows]
            logic_cells = [int(r[5]) if r[5] is not None else None for r in coord_rows]
            phy_insts = [int(r[6]) if r[6] is not None else None for r in coord_rows]
            crntis = [int(r[7]) if r[7] is not None else None for r in coord_rows]

            provisional_tl = unroll_single_file_slots(
                frm_nums=frm_nums,
                sub_frm_nums=sub_nums,
                slot_ids=slot_ids,
                uw_dates=uw_dates,
                uw_times=uw_times,
                scs_khz=job.scs_khz,
            )
            valid_slot_idxs = [i for i, m in enumerate(provisional_tl.slot_in_cycles) if m is not None]
            cur_anchor = ShardAnchor(
                file_id=job.file_id,
                start_epoch=provisional_tl.event_epochs[valid_slot_idxs[0]] if valid_slot_idxs else None,
                start_slot_in_cycle=provisional_tl.slot_in_cycles[valid_slot_idxs[0]] if valid_slot_idxs else None,
                end_epoch=provisional_tl.event_epochs[valid_slot_idxs[-1]] if valid_slot_idxs else None,
                end_slot_in_cycle=provisional_tl.slot_in_cycles[valid_slot_idxs[-1]] if valid_slot_idxs else None,
                end_cycle_offset=(
                    (provisional_tl.radio_slots[valid_slot_idxs[-1]] or 0) // 20_480
                    if valid_slot_idxs
                    else 0
                ),
                has_internal_breaks=bool(provisional_tl.break_row_indices),
            )

            if job.pre_aligned is not None:
                cycle_offset, dom_prefix, align_status = job.pre_aligned
            else:
                cycle_offset = 0
                dom_prefix = "dom"
                align_status = (
                    "aligned"
                    if valid_slot_idxs and not provisional_tl.break_row_indices and cur_anchor.start_epoch is not None
                    else "local_only"
                )

            timeline = (
                unroll_single_file_slots(
                    frm_nums=frm_nums,
                    sub_frm_nums=sub_nums,
                    slot_ids=slot_ids,
                    uw_dates=uw_dates,
                    uw_times=uw_times,
                    domain_prefix=dom_prefix,
                    scs_khz=job.scs_khz,
                    initial_cycle_offset=cycle_offset,
                )
                if (cycle_offset != 0 or dom_prefix != "dom")
                else provisional_tl
            )

            record_ids = [encode_record_id(job.file_seq, r_id) for r_id in phys_row_ids]
            cell_keys = [
                f"cell_{lc if lc is not None else 'na'}_{pi}"
                if pi is not None
                else f"cell_{lc if lc is not None else 'na'}"
                for lc, pi in zip(logic_cells, phy_insts, strict=False)
            ]
            segment_ids = assign_segment_ids(
                domain_ids=timeline.domain_ids,
                cell_keys=cell_keys,
                crntis=crntis,
                radio_slots=timeline.radio_slots,
                file_row_ids=phys_row_ids,
                max_gap_slots=job.segment_max_gap_slots,
            )

            sort_keys = np.array(
                [
                    (
                        timeline.radio_slots[i] if timeline.radio_slots[i] is not None else (1 << 60),
                        phys_row_ids[i],
                    )
                    for i in range(stage_cnt)
                ],
                dtype=[("rslot", np.int64), ("frow", np.int64)],
            )
            order_idx = np.argsort(sort_keys, order=("rslot", "frow"))

            short_set = set(prescan.short_row_ids)
            extra_set = set(prescan.extra_row_ids)
            struct_statuses = [
                "SHORT_ROW_PADDED"
                if pid in short_set
                else ("EXTRA_COLS_TRUNCATED" if pid in extra_set else "COMPLETE")
                for pid in phys_row_ids
            ]

            filled_map: dict[str, pa.Array] = {}
            for offset_f, fc in enumerate(fill_cols):
                f_spec = cat.get_field_spec(fc)
                is_int_fc = f_spec.dtype in ("int8", "int16", "int32", "int64")
                raw_vals: list[float | int | None] = []
                for r in coord_rows:
                    v = r[8 + offset_f]
                    if v is None or not math.isfinite(float(v)) or float(v) in (-32768.0, 65535.0):
                        raw_vals.append(None)
                    else:
                        raw_vals.append(int(v) if is_int_fc else float(v))
                if stage_cnt > 2:
                    _bracket_equal_fill_inplace(raw_vals, timeline.domain_ids, cell_keys, order_idx)
                filled_map[fc] = pa.array(
                    raw_vals, type=pa.int64() if is_int_fc else pa.float64()
                )

            coords_arrays: list[pa.Array] = [
                pa.array(range(1, stage_cnt + 1), type=pa.int64()),
                pa.array(record_ids, type=pa.int64()),
                pa.array(phys_row_ids, type=pa.int64()),
                pa.array(timeline.domain_ids, type=pa.string()),
                pa.array(timeline.radio_slots, type=pa.int64()),
                pa.array(cell_keys, type=pa.string()),
                pa.array(segment_ids, type=pa.string()),
                pa.array(timeline.slot_in_frames, type=pa.int32()),
                pa.array(timeline.slot_in_cycles, type=pa.int32()),
                pa.array(struct_statuses, type=pa.string()),
            ]
            coords_names = [
                "__stage_seq",
                "record_id",
                "file_row_id",
                "domain_id",
                "radio_slot",
                "cell_key",
                "segment_id",
                "slot_in_frame",
                "slot_in_cycle",
                "csv_structure_status",
            ]
            for fc, farr in filled_map.items():
                coords_names.append(f"__fill_{fc}")
                coords_arrays.append(farr)

            coords_pa = pa.Table.from_arrays(coords_arrays, names=coords_names)
            con.register("__coords_tbl", coords_pa)

            # 在内存表上用单条元数据 SQL 检测活跃主列的精确目标类型（区分字符串/十六进制、整数与浮点数，彻底杜绝 DECIMAL）
            non_str_candidates = [
                c
                for c in keep_main_cols
                if c not in STRING_FORCE_COLS
                and not c.lower().endswith("_tag")
                and cat.get_field_spec(c).dtype != "string"
            ]
            col_cast_kind: dict[str, str] = {c: "VARCHAR" for c in keep_main_cols}
            if non_str_candidates:
                probe_parts: list[str] = []
                for c in non_str_candidates:
                    qi = _sql_ident(c)
                    probe_parts.append(
                        f"SUM(CASE WHEN {qi} IS NOT NULL AND TRY_CAST({qi} AS DOUBLE) IS NULL "
                        f"AND LOWER({qi}) NOT IN ('nan', 'inf', '-inf', '+inf') THEN 1 ELSE 0 END)"
                    )
                    probe_parts.append(
                        f"SUM(CASE WHEN {qi} IS NOT NULL AND TRY_CAST({qi} AS BIGINT) IS NULL "
                        f"AND TRY_CAST({qi} AS DOUBLE) IS NOT NULL "
                        f"AND TRY_CAST({qi} AS DOUBLE) != FLOOR(TRY_CAST({qi} AS DOUBLE)) THEN 1 ELSE 0 END)"
                    )
                probe_res = con.execute(f"SELECT {', '.join(probe_parts)} FROM stage_raw").fetchone()
                assert probe_res is not None
                for i_c, c in enumerate(non_str_candidates):
                    non_num_cnt = int(probe_res[2 * i_c] or 0)
                    frac_cnt = int(probe_res[2 * i_c + 1] or 0)
                    fspec = cat.get_field_spec(c)
                    if non_num_cnt > 0 and col_nn_map.get(c, 0) > 0:
                        col_cast_kind[c] = "VARCHAR"
                    elif fspec.dtype in ("int8", "int16", "int32", "int64") or (
                        fspec.dtype in ("unknown",) and frac_cnt == 0 and col_nn_map.get(c, 0) > 0
                    ) or (c in CORE_WHITELIST and frac_cnt == 0):
                        col_cast_kind[c] = "BIGINT"
                    else:
                        col_cast_kind[c] = "DOUBLE"

            # 组装业务列显式类型转换与哨兵值清洗表达式
            typed_col_exprs: list[str] = []
            sentinel_check_terms: list[str] = []
            extreme_check_terms: list[str] = []

            for c in keep_main_cols:
                qi = _sql_ident(c)
                if c in filled_map:
                    typed_col_exprs.append(f"c.{_sql_ident(f'__fill_{c}')} AS {qi}")
                    continue

                fspec = cat.get_field_spec(c)
                kind = col_cast_kind[c]
                if kind == "VARCHAR":
                    typed_col_exprs.append(f"s.{qi} AS {qi}")
                    continue

                sents = sorted({float(x) for x in fspec.sentinel_values} | {-32768.0})
                sent_sql = ", ".join(str(x) for x in sents)
                dval = f"TRY_CAST(s.{qi} AS DOUBLE)"
                is_sent = f"(s.{qi} IS NOT NULL AND ({dval} IS NULL OR isnan({dval}) OR isinf({dval}) OR {dval} IN ({sent_sql})))"
                sentinel_check_terms.append(is_sent)

                if kind == "BIGINT":
                    ival = f"CAST(ROUND({dval}) AS BIGINT)"
                    typed_col_exprs.append(f"CASE WHEN {is_sent} THEN NULL ELSE {ival} END AS {qi}")
                else:
                    typed_col_exprs.append(f"CASE WHEN {is_sent} THEN NULL ELSE {dval} END AS {qi}")

                if fspec.extreme_bounds:
                    lo = fspec.extreme_bounds.get("low")
                    hi = fspec.extreme_bounds.get("high")
                    conds = []
                    if lo is not None:
                        conds.append(f"{dval} <= {float(lo)}")
                    if hi is not None:
                        conds.append(f"{dval} >= {float(hi)}")
                    if conds:
                        extreme_check_terms.append(
                            f"(NOT {is_sent} AND {dval} IS NOT NULL AND ({' OR '.join(conds)}))"
                        )

            ue_layer_valid_expr = (
                "(TRY_CAST(s.\"ueLayerNum\" AS BIGINT) IS NULL OR TRY_CAST(s.\"ueLayerNum\" AS BIGINT) IN (1, 2, 4, 8))"
                if "ueLayerNum" in keep_set
                else "TRUE"
            )
            if "ueLayerNum" in keep_set:
                sentinel_check_terms.append(f"(NOT {ue_layer_valid_expr})")

            has_sentinel_sql = " OR ".join(sentinel_check_terms) if sentinel_check_terms else "FALSE"
            is_extreme_sql = " OR ".join(extreme_check_terms) if extreme_check_terms else "FALSE"

            # 复合三元组流控键：(uwTtiCnt1, logicCellId, symIdx) + 物理行号连续性 + 严格 first_bad_idx - 1 截断
            has_tti = "uwTtiCnt1" in keep_set and col_nn_map.get("uwTtiCnt1", 0) > 0
            has_cell = "logicCellId" in keep_set and col_nn_map.get("logicCellId", 0) > 0
            has_sym = "symIdx" in keep_set and col_nn_map.get("symIdx", 0) > 0
            has_crnti = "crnti" in keep_set

            tti_key_sql = 'TRY_CAST(s."uwTtiCnt1" AS BIGINT)' if has_tti else "0"
            cell_key_sql = 'TRY_CAST(s."logicCellId" AS BIGINT)' if has_cell else "0"
            sym_key_sql = 'TRY_CAST(s."symIdx" AS BIGINT)' if has_sym else "0"
            crnti_ok_sql = '(TRY_CAST(s."crnti" AS BIGINT) IS NOT NULL)' if has_crnti else "TRUE"

            con.execute(
                f"""
                CREATE TEMP TABLE __final_main AS
                WITH joined AS (
                    SELECT
                        c.record_id,
                        {_sql_str(job.run_id)} AS run_id,
                        {_sql_str(job.file_id)} AS file_id,
                        c.file_row_id,
                        c.domain_id,
                        c.radio_slot,
                        c.cell_key,
                        c.segment_id,
                        c.slot_in_frame,
                        c.slot_in_cycle,
                        c.csv_structure_status,
                        {tti_key_sql} AS __tti_key,
                        {cell_key_sql} AS __cell_key,
                        {sym_key_sql} AS __sym_key,
                        {crnti_ok_sql} AS __crnti_present,
                        ({ue_layer_valid_expr}) AS is_valid_ue_layer,
                        ({has_sentinel_sql}) AS has_sentinel_value,
                        ({is_extreme_sql}) AS is_extreme_value,
                        {", ".join(typed_col_exprs)}
                    FROM stage_raw AS s
                    JOIN __coords_tbl AS c ON s.__stage_seq = c.__stage_seq
                ),
                block_marks AS (
                    SELECT
                        *,
                        CASE
                            WHEN LAG(__tti_key) OVER (ORDER BY file_row_id) IS DISTINCT FROM __tti_key
                              OR LAG(__cell_key) OVER (ORDER BY file_row_id) IS DISTINCT FROM __cell_key
                              OR LAG(__sym_key) OVER (ORDER BY file_row_id) IS DISTINCT FROM __sym_key
                              OR __tti_key IS NULL OR __cell_key IS NULL OR __sym_key IS NULL
                              OR (file_row_id - LAG(file_row_id, 1, file_row_id - 1) OVER (ORDER BY file_row_id)) != 1
                            THEN 1 ELSE 0
                        END AS __is_new_block
                    FROM joined
                ),
                block_ids AS (
                    SELECT *, SUM(__is_new_block) OVER (ORDER BY file_row_id) AS __block_seq
                    FROM block_marks
                ),
                block_indexed AS (
                    SELECT
                        *,
                        ROW_NUMBER() OVER (PARTITION BY __block_seq ORDER BY file_row_id) - 1 AS __idx_in_block
                    FROM block_ids
                ),
                block_stats AS (
                    SELECT
                        *,
                        MIN(CASE WHEN NOT __crnti_present THEN __idx_in_block ELSE NULL END)
                            OVER (PARTITION BY __block_seq) AS __first_bad_idx
                    FROM block_indexed
                )
                SELECT
                    record_id,
                    run_id,
                    file_id,
                    file_row_id,
                    domain_id,
                    radio_slot,
                    cell_key,
                    segment_id,
                    slot_in_frame,
                    slot_in_cycle,
                    csv_structure_status,
                    CASE
                        WHEN __tti_key IS NULL OR __cell_key IS NULL OR __sym_key IS NULL THEN 'INVALID_BLOCK_KEY'
                        WHEN __first_bad_idx IS NULL THEN 'VALID_FLOW'
                        WHEN __idx_in_block < __first_bad_idx - 1 THEN 'VALID_FLOW'
                        ELSE 'INVALID_FLOW_CTRL'
                    END AS flow_status,
                    __block_seq
                    , is_valid_ue_layer
                    , has_sentinel_value
                    , is_extreme_value
                    , {", ".join(_sql_ident(c) for c in keep_main_cols)}
                FROM block_stats;
                """
            )

            # 检测 UE 级字段同 (segment_id, uwTtiCnt1) 跨 resourceId 取值不一致冲突
            ue_conflict_cols = [
                c
                for c in keep_main_cols
                if cat.get_field_spec(c).data_level == "ue" and c != "crnti"
            ]
            if ue_conflict_cols and "uwTtiCnt1" in keep_set:
                conflict_checks = " OR ".join(
                    f"(COUNT(DISTINCT {_sql_ident(uc)}) OVER (PARTITION BY segment_id, \"uwTtiCnt1\") > 1)"
                    for uc in ue_conflict_cols
                )
                conflict_sql = (
                    f"CASE WHEN flow_status = 'VALID_FLOW' AND segment_id IS NOT NULL "
                    f"AND \"uwTtiCnt1\" IS NOT NULL AND ({conflict_checks}) THEN TRUE ELSE FALSE END"
                )
            else:
                conflict_sql = "FALSE"

            out_biz_cols = ", ".join(_sql_ident(c) for c in keep_main_cols)
            con.execute(
                f"""
                COPY (
                    SELECT
                        record_id,
                        run_id,
                        file_id,
                        file_row_id,
                        domain_id,
                        radio_slot,
                        cell_key,
                        segment_id,
                        slot_in_frame,
                        slot_in_cycle,
                        csv_structure_status,
                        flow_status,
                        (flow_status != 'VALID_FLOW') AS is_flow_ctrl_dropped,
                        is_valid_ue_layer,
                        has_sentinel_value,
                        is_extreme_value,
                        ({conflict_sql}) AS has_cross_resource_conflict,
                        CASE
                            WHEN flow_status != 'VALID_FLOW' THEN flow_status
                            WHEN NOT is_valid_ue_layer THEN 'INVALID_UE_LAYER'
                            WHEN radio_slot IS NULL THEN 'INVALID_TIME_COORD'
                            ELSE NULL
                        END AS drop_reason,
                        CAST(NULL AS VARCHAR) AS sentinel_raw_json,
                        {out_biz_cols}
                    FROM __final_main
                    ORDER BY run_id, radio_slot NULLS LAST, file_row_id
                ) TO {_sql_str(str(main_pq_path))}
                (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE {PARQUET_ROW_GROUP_SIZE});
                """
            )

            # 统计有效行数与流控剔除数，并向量化生成左闭右开 coverage_windows.parquet
            stat_row = con.execute(
                """
                SELECT
                    SUM(CASE WHEN flow_status != 'VALID_FLOW' THEN 1 ELSE 0 END) AS flow_dropped,
                    SUM(CASE WHEN flow_status = 'VALID_FLOW' AND is_valid_ue_layer AND radio_slot IS NOT NULL THEN 1 ELSE 0 END) AS valid_cnt
                FROM __final_main
                """
            ).fetchone()
            assert stat_row is not None
            flow_dropped_cnt = int(stat_row[0] or 0)
            valid_cnt = int(stat_row[1] or 0)
            rejected_cnt = len(prescan.rejected_items)

            cov_rows = con.execute(
                """
                SELECT
                    domain_id,
                    cell_key,
                    MIN(radio_slot) AS min_s,
                    MAX(radio_slot) AS max_s,
                    SUM(CASE WHEN flow_status != 'VALID_FLOW' THEN 1 ELSE 0 END) AS drop_cnt
                FROM __final_main
                WHERE radio_slot IS NOT NULL
                GROUP BY domain_id, cell_key
                ORDER BY domain_id, cell_key
                """
            ).fetchall()

            cov_list: list[dict[str, Any]] = []
            for dom_v, ck_v, min_s, max_s, d_cnt in cov_rows:
                tot_drop = int(d_cnt or 0)
                is_part = tot_drop > 0 or rejected_cnt > 0
                note_parts = []
                if tot_drop > 0:
                    note_parts.append(f"flow_ctrl_dropped={tot_drop}")
                if rejected_cnt > 0:
                    note_parts.append(f"corrupt_rejected={rejected_cnt}")
                cov_list.append(
                    {
                        "run_id": job.run_id,
                        "source_type": "L1_SRS",
                        "domain_id": str(dom_v),
                        "cell_key": str(ck_v),
                        "window_start_slot": int(min_s),
                        "window_end_slot": int(max_s) + 1,
                        "status": "partial" if is_part else "complete",
                        "flow_ctrl_dropped_cnt": tot_drop,
                        "evidence_note": "; ".join(note_parts) if note_parts else "all_blocks_valid",
                    }
                )
            if not cov_list:
                cov_tbl = pa.Table.from_arrays(
                    [
                        pa.array([], type=pa.string()),
                        pa.array([], type=pa.string()),
                        pa.array([], type=pa.string()),
                        pa.array([], type=pa.string()),
                        pa.array([], type=pa.int64()),
                        pa.array([], type=pa.int64()),
                        pa.array([], type=pa.string()),
                        pa.array([], type=pa.int64()),
                        pa.array([], type=pa.string()),
                    ],
                    names=[
                        "run_id",
                        "source_type",
                        "domain_id",
                        "cell_key",
                        "window_start_slot",
                        "window_end_slot",
                        "status",
                        "flow_ctrl_dropped_cnt",
                        "evidence_note",
                    ],
                )
            else:
                cov_tbl = pa.Table.from_pylist(cov_list)
            pq.write_table(cov_tbl, cov_pq_path, compression="zstd")

            # Step 4B: 直接从内存 stage_raw 导出长数组附表 arrays.parquet（零重复 CSV 解析，整行全空数组置 NULL）
            if arr_alias_pairs:
                arr_pq_path = run_pq_dir / f"{job.file_id}_l1_srs_arrays.parquet"
                arr_cols_sql = ", ".join(
                    f"CASE WHEN list_count(s.{_sql_ident(al)}) = 0 THEN NULL ELSE s.{_sql_ident(al)} END AS {_sql_ident(fam)}"
                    for fam, al in arr_alias_pairs
                )
                con.execute(
                    f"""
                    COPY (
                        SELECT
                            c.record_id,
                            {_sql_str(job.run_id)} AS run_id,
                            {_sql_str(job.file_id)} AS file_id,
                            c.file_row_id,
                            c.radio_slot,
                            {arr_cols_sql}
                        FROM stage_raw AS s
                        JOIN __coords_tbl AS c ON s.__stage_seq = c.__stage_seq
                        ORDER BY run_id, c.radio_slot NULLS LAST, c.file_row_id
                    ) TO {_sql_str(str(arr_pq_path))}
                    (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE {PARQUET_ROW_GROUP_SIZE});
                    """
                )

            con.execute("DROP TABLE IF EXISTS __final_main;")
            con.execute("DROP TABLE IF EXISTS stage_raw;")
            con.unregister("__coords_tbl")

        if prescan.rejected_items:
            rej_tbl = pa.Table.from_pylist(
                [
                    {
                        "run_id": job.run_id,
                        "file_id": job.file_id,
                        "file_row_id": int(rj.file_row_id),
                        "csv_structure_status": "UNPARSEABLE_REJECTED",
                        "error_type": rj.error_type,
                        "error_message": rj.error_message,
                        "raw_line_preview": rj.raw_preview,
                    }
                    for rj in prescan.rejected_items
                ]
            )
            rej_pq_path = run_pq_dir / f"{job.file_id}_l1_srs_rejects.parquet"
            pq.write_table(rej_tbl, rej_pq_path, compression="zstd")

        overall_cov = (
            "partial"
            if (flow_dropped_cnt > 0 or rejected_cnt > 0)
            else ("complete" if valid_cnt > 0 else "unknown")
        )
        kept_families = sorted(active_long_arrays.keys())
        elapsed_s = round(time.perf_counter() - t0, 3)

        profile_doc = {
            "encoding": enc,
            "total_columns": n_cols,
            "tlv_count": plan.tlv_count,
            "total_physical_rows": prescan.total_physical_rows,
            "accepted_rows": accepted_rows,
            "short_row_cnt": len(prescan.short_row_ids),
            "extra_col_row_cnt": len(prescan.extra_row_ids),
            "rejected_row_cnt": rejected_cnt,
            "kept_main_columns": len(keep_main_cols),
            "dropped_null_columns": dropped_null_count,
            "kept_array_families": kept_families,
            "wrap_count": timeline.wrap_count,
            "domain_breaks": timeline.break_row_indices,
            "overall_coverage_status": overall_cov,
            "warnings": plan.warnings,
            "shard_anchor": {
                "start_epoch": cur_anchor.start_epoch,
                "start_slot_in_cycle": cur_anchor.start_slot_in_cycle,
                "end_epoch": cur_anchor.end_epoch,
                "end_slot_in_cycle": cur_anchor.end_slot_in_cycle,
                "end_cycle_offset": cur_anchor.end_cycle_offset,
                "has_internal_breaks": cur_anchor.has_internal_breaks,
            },
            "columns": profile_entries,
        }

        rec = SourceFileRecord(
            file_id=job.file_id,
            file_seq=job.file_seq,
            run_id=job.run_id,
            source_type="L1_SRS",
            format_version=cat.format_version,
            original_name=path.name,
            sha256=job.sha256,
            byte_size=path.stat().st_size,
            total_rows=prescan.total_physical_rows,
            valid_rows=valid_cnt,
            flow_dropped_rows=flow_dropped_cnt,
            short_row_cnt=len(prescan.short_row_ids),
            extra_col_row_cnt=len(prescan.extra_row_ids),
            rejected_row_cnt=rejected_cnt,
            align_status=align_status,  # type: ignore[arg-type]
            column_profile_json=safe_json_dumps(profile_doc),
            main_parquet_path=str(main_pq_path),
            arrays_parquet_path=str(arr_pq_path) if arr_pq_path else None,
            coverage_parquet_path=str(cov_pq_path),
            rejects_parquet_path=str(rej_pq_path) if rej_pq_path else None,
            source_aliases_json=safe_json_dumps(job.source_aliases),
            created_at=utc_now_iso(),
        )
        summary = IngestSummary(
            file_id=job.file_id,
            run_id=job.run_id,
            deduplicated=False,
            total_rows=prescan.total_physical_rows,
            valid_rows=valid_cnt,
            flow_dropped_rows=flow_dropped_cnt,
            short_row_cnt=len(prescan.short_row_ids),
            extra_col_row_cnt=len(prescan.extra_row_ids),
            rejected_row_cnt=rejected_cnt,
            kept_main_columns=len(keep_main_cols),
            dropped_null_columns=dropped_null_count,
            kept_array_families=kept_families,
            align_status=align_status,
            coverage_status=overall_cov,
            main_parquet_path=str(main_pq_path),
            arrays_parquet_path=str(arr_pq_path) if arr_pq_path else None,
            rejects_parquet_path=str(rej_pq_path) if rej_pq_path else None,
            elapsed_sec=elapsed_s,
        )
        return rec, summary, cur_anchor
    except Exception as exc:
        err_low = str(exc).lower()
        if "out of memory" in err_low or "memory limit" in err_low:
            raise MemoryError(
                f"{exc} [提示: 4,000 列宽表向量化扫描内存不足，请调大 --mem (如 6GB/8GB) 或降低 --workers / --threads]"
            ) from exc
        raise
    finally:
        if prescan.cleanup_temp_csv:
            prescan.effective_csv_path.unlink(missing_ok=True)


def ingest_srs_csv(
    csv_path: Path | str,
    run_mount: RunMount,
    workspace: Workspace,
    explicit_encoding: str | None = None,
    catalog: FieldCatalog | None = None,
    source_aliases: Sequence[str] | None = None,
    duckdb_threads: int | None = None,
    duckdb_memory_limit: str | None = None,
) -> IngestSummary:
    """单份 NR_SRS CSV 极速向量化导入入口（支持 SHA-256 幂等去重与同轮多分片自动时钟校准）。"""
    path = Path(csv_path).resolve()
    if not path.exists():
        raise FileNotFoundError(f"SRS CSV file not found: {path}")

    workspace.ensure_run(run_mount)
    sha256 = compute_file_sha256(path)
    aliases = list(dict.fromkeys([*(source_aliases or []), str(path)]))

    existing = workspace.find_existing_file(run_mount.run_id, sha256)
    if existing is not None:
        workspace.append_file_aliases(existing.file_id, aliases)
        prof = parse_column_profile(existing)
        return IngestSummary(
            file_id=existing.file_id,
            run_id=existing.run_id,
            deduplicated=True,
            total_rows=existing.total_rows,
            valid_rows=existing.valid_rows,
            flow_dropped_rows=existing.flow_dropped_rows,
            short_row_cnt=existing.short_row_cnt,
            extra_col_row_cnt=existing.extra_col_row_cnt,
            rejected_row_cnt=existing.rejected_row_cnt,
            kept_main_columns=int(prof.get("kept_main_columns", 0)),
            dropped_null_columns=int(prof.get("dropped_null_columns", 0)),
            kept_array_families=list(prof.get("kept_array_families", [])),
            align_status=existing.align_status,
            coverage_status=str(prof.get("overall_coverage_status", "complete")),
            main_parquet_path=existing.main_parquet_path,
            arrays_parquet_path=existing.arrays_parquet_path,
            rejects_parquet_path=existing.rejects_parquet_path,
        )

    file_seq = workspace.allocate_next_file_seq()
    file_id = f"f_{file_seq:04d}_{sha256[:8]}"

    prior_files = workspace.list_source_files(run_ids=[run_mount.run_id], source_type="L1_SRS")
    pre_aligned: tuple[int, str, str] | None = None
    if prior_files:
        cur_anc = _extract_quick_shard_anchor(
            path, file_id=file_id, scs_khz=workspace.settings.scs_khz, explicit_encoding=explicit_encoding
        )
        all_anchors: list[ShardAnchor] = []
        for pf in prior_files:
            anc = parse_column_profile(pf).get("shard_anchor", {})
            all_anchors.append(
                ShardAnchor(
                    file_id=pf.file_id,
                    start_epoch=anc.get("start_epoch"),
                    start_slot_in_cycle=anc.get("start_slot_in_cycle"),
                    end_epoch=anc.get("end_epoch"),
                    end_slot_in_cycle=anc.get("end_slot_in_cycle"),
                    end_cycle_offset=int(anc.get("end_cycle_offset", 0)),
                    has_internal_breaks=bool(anc.get("has_internal_breaks", False)),
                )
            )
        all_anchors.append(cur_anc)
        aligned_list = align_run_shards(all_anchors, scs_khz=workspace.settings.scs_khz)
        for a_res in aligned_list:
            if a_res.file_id == file_id:
                pre_aligned = (a_res.cycle_offset, a_res.domain_prefix, a_res.align_status)
            else:
                workspace.update_file_alignment(a_res.file_id, a_res.align_status)

    _ = catalog  # 兼容入参保留，Worker 内按 knowledge_dir 加载缓存
    job = _WorkerJobSpec(
        csv_path=str(path),
        sha256=sha256,
        source_aliases=aliases,
        file_seq=file_seq,
        file_id=file_id,
        run_id=run_mount.run_id,
        parquet_run_dir=str(workspace.parquet_dir / run_mount.run_id),
        worker_temp_base=str(workspace.temp_dir),
        knowledge_dir=str(workspace.settings.resolved_knowledge_dir()),
        scs_khz=workspace.settings.scs_khz,
        segment_max_gap_slots=workspace.settings.segment_max_gap_slots,
        duckdb_threads=duckdb_threads or workspace.settings.duckdb_threads,
        duckdb_memory_limit=duckdb_memory_limit or workspace.settings.duckdb_memory_limit,
        explicit_encoding=explicit_encoding,
        pre_aligned=pre_aligned,
    )
    rec, summary, _ = _execute_vectorized_file_etl(job)
    workspace.register_source_file(rec)
    return summary


def ingest_srs_inputs(
    input_paths: Sequence[str | Path],
    run_mount: RunMount,
    workspace: Workspace,
    recursive: bool = True,
    glob_pattern: str | None = None,
    explicit_encoding: str | None = None,
    catalog: FieldCatalog | None = None,
    workers: int | None = None,
    duckdb_threads: int | None = None,
    duckdb_memory_limit: str | None = None,
) -> BatchIngestResult:
    """混合接收单/多文件与文件夹路径执行批量容错并发入库（支持 ProcessPoolExecutor 多进程加速）。"""
    t_wall0 = time.perf_counter()
    raw_strs = [str(p) for p in input_paths]
    mount_updated = run_mount.model_copy(update={"input_paths": raw_strs})
    workspace.ensure_run(mount_updated)

    res_report = resolve_input_paths(
        input_paths=input_paths,
        source_type="l1_srs",
        recursive=recursive,
        glob_pattern=glob_pattern,
    )

    batch_out = BatchIngestResult(
        run_id=run_mount.run_id,
        run_status="READY",
        deduplicated_paths=list(res_report.deduplicated_paths),
        ignored_dir_files=list(res_report.ignored_dir_files),
    )

    for bad_in in res_report.failed_inputs:
        workspace.record_failed_file(run_mount.run_id, bad_in.input_path, bad_in.reason)
        batch_out.failed_files.append({"path": bad_in.input_path, "reason": bad_in.reason})

    eff_workers = max(1, int(workers if workers is not None else workspace.settings.ingest_workers))
    eff_threads = int(duckdb_threads or workspace.settings.duckdb_threads)
    eff_mem = str(duckdb_memory_limit or workspace.settings.duckdb_memory_limit)

    # 先在主进程过滤已入库 SHA-256 文件，并为待转换新文件预分配 file_seq 与多分片对齐锚点
    pending_items = []
    for item in res_report.resolved_files:
        existing = workspace.find_existing_file(run_mount.run_id, item.sha256)
        if existing is not None:
            workspace.append_file_aliases(existing.file_id, item.source_aliases)
            prof = parse_column_profile(existing)
            batch_out.ingested_files.append(
                IngestSummary(
                    file_id=existing.file_id,
                    run_id=existing.run_id,
                    deduplicated=True,
                    total_rows=existing.total_rows,
                    valid_rows=existing.valid_rows,
                    flow_dropped_rows=existing.flow_dropped_rows,
                    short_row_cnt=existing.short_row_cnt,
                    extra_col_row_cnt=existing.extra_col_row_cnt,
                    rejected_row_cnt=existing.rejected_row_cnt,
                    kept_main_columns=int(prof.get("kept_main_columns", 0)),
                    dropped_null_columns=int(prof.get("dropped_null_columns", 0)),
                    kept_array_families=list(prof.get("kept_array_families", [])),
                    align_status=existing.align_status,
                    coverage_status=str(prof.get("overall_coverage_status", "complete")),
                    main_parquet_path=existing.main_parquet_path,
                    arrays_parquet_path=existing.arrays_parquet_path,
                    rejects_parquet_path=existing.rejects_parquet_path,
                )
            )
        else:
            pending_items.append(item)

    if eff_workers <= 1 or len(pending_items) <= 1:
        for item in pending_items:
            try:
                summary = ingest_srs_csv(
                    csv_path=item.canonical_path,
                    run_mount=mount_updated,
                    workspace=workspace,
                    explicit_encoding=explicit_encoding,
                    catalog=catalog,
                    source_aliases=item.source_aliases,
                    duckdb_threads=eff_threads,
                    duckdb_memory_limit=eff_mem,
                )
                batch_out.ingested_files.append(summary)
            except Exception as exc:  # noqa: BLE001
                err_msg = f"{type(exc).__name__}: {exc}"
                workspace.record_failed_file(run_mount.run_id, str(item.canonical_path), err_msg)
                batch_out.failed_files.append({"path": str(item.canonical_path), "reason": err_msg})
    else:
        # 多进程并发模式：主进程提取快速锚点完成分片对齐，Worker 进程池并发写 Parquet，主进程统一提交 SQLite
        jobs: list[_WorkerJobSpec] = []
        quick_anchors: list[ShardAnchor] = []
        prior_files = workspace.list_source_files(run_ids=[run_mount.run_id], source_type="L1_SRS")
        for pf in prior_files:
            anc = parse_column_profile(pf).get("shard_anchor", {})
            quick_anchors.append(
                ShardAnchor(
                    file_id=pf.file_id,
                    start_epoch=anc.get("start_epoch"),
                    start_slot_in_cycle=anc.get("start_slot_in_cycle"),
                    end_epoch=anc.get("end_epoch"),
                    end_slot_in_cycle=anc.get("end_slot_in_cycle"),
                    end_cycle_offset=int(anc.get("end_cycle_offset", 0)),
                    has_internal_breaks=bool(anc.get("has_internal_breaks", False)),
                )
            )

        pre_alloc: list[tuple[Any, int, str]] = []
        next_fseq = workspace.allocate_next_file_seq()
        for item in pending_items:
            try:
                fseq = next_fseq
                next_fseq += 1
                fid = f"f_{fseq:04d}_{item.sha256[:8]}"
                q_anc = _extract_quick_shard_anchor(
                    item.canonical_path,
                    file_id=fid,
                    scs_khz=workspace.settings.scs_khz,
                    explicit_encoding=explicit_encoding,
                )
                quick_anchors.append(q_anc)
                pre_alloc.append((item, fseq, fid))
            except Exception as exc:  # noqa: BLE001
                err_msg = f"{type(exc).__name__}: {exc}"
                workspace.record_failed_file(run_mount.run_id, str(item.canonical_path), err_msg)
                batch_out.failed_files.append({"path": str(item.canonical_path), "reason": err_msg})

        align_map: dict[str, tuple[int, str, str]] = {}
        if len(quick_anchors) > 1:
            for a_res in align_run_shards(quick_anchors, scs_khz=workspace.settings.scs_khz):
                align_map[a_res.file_id] = (a_res.cycle_offset, a_res.domain_prefix, a_res.align_status)
                if any(pf.file_id == a_res.file_id for pf in prior_files):
                    workspace.update_file_alignment(a_res.file_id, a_res.align_status)

        for item, fseq, fid in pre_alloc:
            jobs.append(
                _WorkerJobSpec(
                    csv_path=str(item.canonical_path),
                    sha256=item.sha256,
                    source_aliases=item.source_aliases,
                    file_seq=fseq,
                    file_id=fid,
                    run_id=run_mount.run_id,
                    parquet_run_dir=str(workspace.parquet_dir / run_mount.run_id),
                    worker_temp_base=str(workspace.temp_dir),
                    knowledge_dir=str(workspace.settings.resolved_knowledge_dir()),
                    scs_khz=workspace.settings.scs_khz,
                    segment_max_gap_slots=workspace.settings.segment_max_gap_slots,
                    duckdb_threads=eff_threads,
                    duckdb_memory_limit=eff_mem,
                    explicit_encoding=explicit_encoding,
                    pre_aligned=align_map.get(fid),
                )
            )

        with concurrent.futures.ProcessPoolExecutor(max_workers=eff_workers) as pool:
            future_to_job = {pool.submit(_execute_vectorized_file_etl, j): j for j in jobs}
            for fut in concurrent.futures.as_completed(future_to_job):
                j = future_to_job[fut]
                try:
                    rec, summary, _ = fut.result()
                    workspace.register_source_file(rec)
                    batch_out.ingested_files.append(summary)
                except Exception as exc:  # noqa: BLE001
                    err_msg = f"{type(exc).__name__}: {exc}"
                    workspace.record_failed_file(run_mount.run_id, j.csv_path, err_msg)
                    batch_out.failed_files.append({"path": j.csv_path, "reason": err_msg})

        batch_out.ingested_files.sort(key=lambda s: s.file_id)

    batch_out.run_status = workspace.refresh_run_status(run_mount.run_id)
    batch_out.elapsed_sec = round(time.perf_counter() - t_wall0, 3)
    return batch_out
