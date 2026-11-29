"""单源 L1 SRS 流式 ETL：全量扫描全空列裁剪、长数组折叠、单文件流控清洗、覆盖窗与有序 Parquet 落盘。"""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from srs_agent.data.header_norm import (
    HeaderPlan,
    detect_csv_encoding_and_headers,
    normalize_srs_headers,
)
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
from srs_agent.schemas import ColumnProfileEntry, RunMount, utc_now_iso

CSV_STREAM_BLOCK_BYTES = 8 * 1024 * 1024  # 8MB C++ SIMD 流式分块（200MB CSV 内存峰值可控）
PARQUET_ROW_GROUP_SIZE = 16_384           # 兼顾 ZSTD 压缩率与单点 Row Group Min/Max 剪枝 <100ms

STRING_SCALAR_COLS = {"uwTag1", "uwDate", "uwTime"}


@dataclass(frozen=True)
class IngestSummary:
    file_id: str
    run_id: str
    deduplicated: bool
    total_rows: int
    valid_rows: int
    flow_dropped_rows: int
    kept_main_columns: int
    dropped_null_columns: int
    kept_array_families: list[str]
    align_status: str
    coverage_status: str
    main_parquet_path: str
    arrays_parquet_path: str | None


def compute_file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(65536):
            h.update(chunk)
    return h.hexdigest()


def _safe_int_list(values: list[Any]) -> list[int | None]:
    out: list[int | None] = []
    for v in values:
        if v is None:
            out.append(None)
            continue
        s = str(v).strip()
        if not s:
            out.append(None)
            continue
        try:
            if s.lower().startswith("0x"):
                out.append(int(s, 16))
            else:
                out.append(int(float(s)))
        except ValueError:
            out.append(None)
    return out


def _compute_flow_control_mask(
    tti_cnts: list[int | None],
    crntis: list[int | None],
) -> tuple[np.ndarray, list[tuple[int, int, bool, int]]]:
    """L1 单文件流控规则：同连续 uwTtiCnt1 块内若出现空 crnti，剔除最后一条非空 crnti 及其后所有行。

    返回：
      - dropped_mask: shape (N,) bool
      - block_summaries: list of (start_idx, end_idx_inclusive, has_truncation, dropped_cnt)
    """
    n = len(crntis)
    dropped = np.zeros(n, dtype=bool)
    blocks: list[tuple[int, int, bool, int]] = []
    if n == 0:
        return dropped, blocks

    b_start = 0
    for i in range(1, n + 1):
        if i == n or tti_cnts[i] != tti_cnts[b_start]:
            b_end = i - 1
            has_null_crnti = False
            last_non_null_idx = -1
            for r in range(b_start, b_end + 1):
                if crntis[r] is None:
                    has_null_crnti = True
                else:
                    last_non_null_idx = r

            if has_null_crnti:
                if last_non_null_idx == -1:
                    # 整块 crnti 全空：全部排除
                    dropped[b_start : b_end + 1] = True
                    drop_cnt = b_end - b_start + 1
                else:
                    # TLV 尾部截断无法确认最后一条非空记录从何处损坏：连同最后一条非空 crnti 及其后全剔除
                    dropped[last_non_null_idx : b_end + 1] = True
                    drop_cnt = b_end - last_non_null_idx + 1
                blocks.append((b_start, b_end, True, int(drop_cnt)))
            else:
                blocks.append((b_start, b_end, False, 0))
            b_start = i

    return dropped, blocks


def _build_coverage_windows(
    run_id: str,
    domain_ids: list[str],
    cell_keys: list[str],
    radio_slots: list[int | None],
    blocks: list[tuple[int, int, bool, int]],
) -> pa.Table:
    """将流控块检查结果映射为左闭右开 [window_start_slot, window_end_slot) 覆盖窗口表。"""
    rows_run: list[str] = []
    rows_src: list[str] = []
    rows_dom: list[str] = []
    rows_cell: list[str] = []
    rows_start: list[int] = []
    rows_end: list[int] = []
    rows_status: list[str] = []
    rows_dropped: list[int] = []
    rows_note: list[str] = []

    # 按 (domain_id, cell_key) 聚合块级覆盖状态，合并相邻同状态窗口
    per_entity_blocks: dict[tuple[str, str], list[tuple[int, int, str, int]]] = {}
    for b_start, b_end, has_trunc, drop_cnt in blocks:
        by_dc: dict[tuple[str, str], list[int]] = {}
        for r in range(b_start, b_end + 1):
            rs = radio_slots[r]
            if rs is not None:
                by_dc.setdefault((domain_ids[r], cell_keys[r]), []).append(int(rs))
        for dc_key, slots in by_dc.items():
            s_min = min(slots)
            s_max = max(slots) + 1  # 左闭右开 [start, end)
            st = "partial" if has_trunc else "complete"
            per_entity_blocks.setdefault(dc_key, []).append(
                (s_min, s_max, st, drop_cnt if has_trunc else 0)
            )

    for (dom_id, c_key), raw_wins in sorted(per_entity_blocks.items()):
        raw_wins.sort(key=lambda w: (w[0], w[1]))
        merged: list[list[Any]] = []
        for w_s, w_e, st, d_cnt in raw_wins:
            if not merged:
                merged.append([w_s, w_e, st, d_cnt])
                continue
            prev = merged[-1]
            # 同状态且紧邻/重叠时合并；若 partial 与 complete 时间窗重叠，保守优先标为 partial
            if prev[2] == st and w_s <= prev[1] + 40:
                prev[1] = max(prev[1], w_e)
                prev[3] += d_cnt
            elif prev[2] != st and w_s < prev[1]:
                prev[1] = max(prev[1], w_e)
                prev[2] = "partial"
                prev[3] += d_cnt
            else:
                merged.append([w_s, w_e, st, d_cnt])

        for w_s, w_e, st, d_cnt in merged:
            rows_run.append(run_id)
            rows_src.append("L1_SRS")
            rows_dom.append(dom_id)
            rows_cell.append(c_key)
            rows_start.append(int(w_s))
            rows_end.append(int(w_e))
            rows_status.append(str(st))
            rows_dropped.append(int(d_cnt))
            rows_note.append(
                "tlv_flow_ctrl_truncated" if st == "partial" else "clean_tti_blocks"
            )

    schema = pa.schema(
        [
            ("run_id", pa.string()),
            ("source_type", pa.string()),
            ("domain_id", pa.string()),
            ("cell_key", pa.string()),
            ("window_start_slot", pa.int64()),
            ("window_end_slot", pa.int64()),
            ("status", pa.string()),
            ("flow_ctrl_dropped_cnt", pa.int64()),
            ("evidence_note", pa.string()),
        ]
    )
    return pa.Table.from_arrays(
        [
            pa.array(rows_run, type=pa.string()),
            pa.array(rows_src, type=pa.string()),
            pa.array(rows_dom, type=pa.string()),
            pa.array(rows_cell, type=pa.string()),
            pa.array(rows_start, type=pa.int64()),
            pa.array(rows_end, type=pa.int64()),
            pa.array(rows_status, type=pa.string()),
            pa.array(rows_dropped, type=pa.int64()),
            pa.array(rows_note, type=pa.string()),
        ],
        schema=schema,
    )


def _bracket_equal_fill_inplace(
    values: list[float | int | None],
    domain_ids: list[str],
    cell_keys: list[str],
    order_indices: np.ndarray,
) -> int:
    """对小区级共享配置列执行同 (domain_id, cell_key) 连续同值段 BRACKET_EQUAL 补齐。"""
    filled_count = 0
    by_cell: dict[tuple[str, str], list[int]] = {}
    for idx in order_indices:
        i = int(idx)
        by_cell.setdefault((domain_ids[i], cell_keys[i]), []).append(i)

    for indices in by_cell.values():
        non_null_pos = [pos for pos, r_idx in enumerate(indices) if values[r_idx] is not None]
        for k in range(len(non_null_pos) - 1):
            p_left = non_null_pos[k]
            p_right = non_null_pos[k + 1]
            if p_right - p_left <= 1:
                continue
            v_left = values[indices[p_left]]
            v_right = values[indices[p_right]]
            if v_left is not None and v_left == v_right:
                for p_mid in range(p_left + 1, p_right):
                    values[indices[p_mid]] = v_left
                    filled_count += 1
    return filled_count


def _parse_numeric_column(
    str_values: list[str | None],
    dtype_hint: str,
) -> tuple[list[float | int | None], bool]:
    """将字符串列安全解析为 int64 或 float64，若包含无法解析的非空字符串则回退保留字符串。"""
    want_int = dtype_hint.startswith("int")
    parsed: list[float | int | None] = [None] * len(str_values)
    saw_float = not want_int

    for i, raw in enumerate(str_values):
        if raw is None:
            continue
        s = raw.strip()
        if not s:
            continue
        try:
            if s.lower().startswith("0x"):
                parsed[i] = int(s, 16)
            elif not saw_float:
                fval = float(s)
                if math.isfinite(fval) and fval.is_integer():
                    parsed[i] = int(fval)
                else:
                    saw_float = True
                    parsed[i] = fval
            else:
                parsed[i] = float(s)
        except ValueError:
            return [], False

    if saw_float:
        as_floats: list[float | int | None] = [
            (float(v) if v is not None else None) for v in parsed
        ]
        return as_floats, True
    return parsed, True


def _infer_candidate_data_level(
    values: list[Any],
    segment_ids: list[str | None],
    tti_cnts: list[int | None],
    resource_ids: list[int | None],
) -> str | None:
    """对未知字段体检：计算同用户同轮发块跨 resourceId 一致率，给出候选 data_level 建议。"""
    groups: dict[tuple[str, int], set[Any]] = {}
    res_sets: dict[tuple[str, int], set[int]] = {}
    for i, v in enumerate(values):
        seg = segment_ids[i]
        tti = tti_cnts[i]
        res = resource_ids[i]
        if v is None or seg is None or tti is None or res is None:
            continue
        key = (seg, int(tti))
        groups.setdefault(key, set()).add(v)
        res_sets.setdefault(key, set()).add(int(res))

    multi_res_keys = [k for k, rset in res_sets.items() if len(rset) >= 2]
    if len(multi_res_keys) < 3:
        return None
    consistent = sum(1 for k in multi_res_keys if len(groups[k]) == 1)
    ratio = consistent / len(multi_res_keys)
    return "ue" if ratio >= 0.95 else "resource"


def ingest_srs_csv(
    csv_path: Path | str,
    run_mount: RunMount,
    workspace: Workspace,
    explicit_encoding: str | None = None,
    catalog: FieldCatalog | None = None,
) -> IngestSummary:
    """流式导入单份 L1 NR_SRS CSV 并落盘主表、可选长数组附表与覆盖窗口表。"""
    path = Path(csv_path).expanduser().resolve()
    if not path.exists():
        raise FileNotFoundError(f"CSV file does not exist: {path}")

    cat = catalog or load_field_catalog("l1_srs", "v1")
    workspace.ensure_run(run_mount)

    sha256 = compute_file_sha256(path)
    existing = workspace.find_existing_file(run_mount.run_id, sha256)
    if existing is not None:
        prof = parse_column_profile(existing)
        return IngestSummary(
            file_id=existing.file_id,
            run_id=existing.run_id,
            deduplicated=True,
            total_rows=existing.total_rows,
            valid_rows=existing.valid_rows,
            flow_dropped_rows=existing.flow_dropped_rows,
            kept_main_columns=int(prof.get("kept_main_columns", 0)),
            dropped_null_columns=int(prof.get("dropped_null_columns", 0)),
            kept_array_families=list(prof.get("kept_array_families", [])),
            align_status=existing.align_status,
            coverage_status=str(prof.get("overall_coverage_status", "complete")),
            main_parquet_path=existing.main_parquet_path,
            arrays_parquet_path=existing.arrays_parquet_path,
        )

    enc, raw_headers = detect_csv_encoding_and_headers(path, explicit_encoding=explicit_encoding)
    plan: HeaderPlan = normalize_srs_headers(raw_headers, catalog=cat, encoding=enc)
    norm_names = plan.normalized_names
    n_cols = plan.total_columns

    # Pass 1：C++ PyArrow 流式全量扫描（零采样），统计每列非空行数并抽取时间/身份/流控锚点列
    non_null_counts = np.zeros(n_cols, dtype=np.int64)
    coord_col_names = {
        "uwTtiCnt1",
        "uwDate",
        "uwTime",
        "logicCellId",
        "frmNum",
        "subFrmNum",
        "slotId",
        "crnti",
        "l2PhyCellInst",
        "resourceId",
    }
    present_coords = [c for c in coord_col_names if c in set(norm_names)]
    coord_buffers: dict[str, list[Any]] = {c: [] for c in present_coords}

    py_encoding = "utf8" if enc.lower().replace("-", "") in ("utf8", "utf8sig") else enc
    read_opts_p1 = pacsv.ReadOptions(
        column_names=norm_names,
        skip_rows=1,
        block_size=CSV_STREAM_BLOCK_BYTES,
        encoding=py_encoding,
    )
    conv_opts_p1 = pacsv.ConvertOptions(
        column_types={name: pa.string() for name in norm_names},
        strings_can_be_null=True,
        quoted_strings_can_be_null=True,
    )

    total_rows = 0
    with pacsv.open_csv(path, read_options=read_opts_p1, convert_options=conv_opts_p1) as reader:
        for batch in reader:
            b_len = batch.num_rows
            total_rows += b_len
            for col_idx in range(n_cols):
                arr = batch.column(col_idx)
                non_null_counts[col_idx] += b_len - arr.null_count
            for cname in present_coords:
                coord_buffers[cname].extend(batch.column(cname).to_pylist())

    # 决定与同 run 既有分片的跨文件周期对齐偏移
    tti_cnts = _safe_int_list(coord_buffers.get("uwTtiCnt1", [None] * total_rows))
    uw_dates = coord_buffers.get("uwDate", [None] * total_rows)
    uw_times = coord_buffers.get("uwTime", [None] * total_rows)
    logic_cells = _safe_int_list(coord_buffers.get("logicCellId", [None] * total_rows))
    phy_insts = _safe_int_list(coord_buffers.get("l2PhyCellInst", [None] * total_rows))
    frm_nums = _safe_int_list(coord_buffers.get("frmNum", [None] * total_rows))
    sub_frm_nums = _safe_int_list(coord_buffers.get("subFrmNum", [None] * total_rows))
    slot_ids = _safe_int_list(coord_buffers.get("slotId", [None] * total_rows))
    crntis = _safe_int_list(coord_buffers.get("crnti", [None] * total_rows))
    res_ids = _safe_int_list(coord_buffers.get("resourceId", [None] * total_rows))

    provisional_tl = unroll_single_file_slots(
        frm_nums=frm_nums,
        sub_frm_nums=sub_frm_nums,
        slot_ids=slot_ids,
        uw_dates=uw_dates,
        uw_times=uw_times,
        scs_khz=workspace.settings.scs_khz,
    )

    file_seq = workspace.allocate_next_file_seq()
    file_id = f"f_{file_seq:04d}_{sha256[:8]}"

    # 若同一 run 已挂载前置分片，执行跨分片整数周期校准
    prior_files = workspace.list_source_files(run_ids=[run_mount.run_id], source_type="L1_SRS")
    valid_slot_idxs = [i for i, m in enumerate(provisional_tl.slot_in_cycles) if m is not None]
    cur_anchor = ShardAnchor(
        file_id=file_id,
        start_epoch=provisional_tl.event_epochs[valid_slot_idxs[0]] if valid_slot_idxs else None,
        start_slot_in_cycle=(
            provisional_tl.slot_in_cycles[valid_slot_idxs[0]] if valid_slot_idxs else None
        ),
        end_epoch=provisional_tl.event_epochs[valid_slot_idxs[-1]] if valid_slot_idxs else None,
        end_slot_in_cycle=(
            provisional_tl.slot_in_cycles[valid_slot_idxs[-1]] if valid_slot_idxs else None
        ),
        end_cycle_offset=(
            (provisional_tl.radio_slots[valid_slot_idxs[-1]] or 0) // 20_480
            if valid_slot_idxs
            else 0
        ),
        has_internal_breaks=bool(provisional_tl.break_row_indices),
    )

    cycle_offset = 0
    dom_prefix = "dom"
    align_status = "aligned" if valid_slot_idxs and not provisional_tl.break_row_indices else "local_only"
    if cur_anchor.start_epoch is None:
        align_status = "local_only"

    if prior_files:
        all_anchors: list[ShardAnchor] = []
        for pf in prior_files:
            p_prof = parse_column_profile(pf)
            anc = p_prof.get("shard_anchor", {})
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
        all_anchors.append(cur_anchor)
        aligned_list = align_run_shards(all_anchors, scs_khz=workspace.settings.scs_khz)
        for a_res in aligned_list:
            if a_res.file_id == file_id:
                cycle_offset = a_res.cycle_offset
                dom_prefix = a_res.domain_prefix
                align_status = a_res.align_status
            else:
                workspace.update_file_alignment(a_res.file_id, a_res.align_status)

    timeline = (
        unroll_single_file_slots(
            frm_nums=frm_nums,
            sub_frm_nums=sub_frm_nums,
            slot_ids=slot_ids,
            uw_dates=uw_dates,
            uw_times=uw_times,
            domain_prefix=dom_prefix,
            scs_khz=workspace.settings.scs_khz,
            initial_cycle_offset=cycle_offset,
        )
        if (cycle_offset != 0 or dom_prefix != "dom")
        else provisional_tl
    )

    file_row_ids = list(range(1, total_rows + 1))
    record_ids = [encode_record_id(file_seq, r_id) for r_id in file_row_ids]
    cell_keys = [
        f"cell_{lc if lc is not None else 'na'}_{pi}"
        if pi is not None
        else f"cell_{lc if lc is not None else 'na'}"
        for lc, pi in zip(logic_cells, phy_insts, strict=False)
    ]

    flow_dropped_mask, flow_blocks = _compute_flow_control_mask(tti_cnts, crntis)
    segment_ids = assign_segment_ids(
        domain_ids=timeline.domain_ids,
        cell_keys=cell_keys,
        crntis=crntis,
        radio_slots=timeline.radio_slots,
        file_row_ids=file_row_ids,
        max_gap_slots=workspace.settings.segment_max_gap_slots,
    )

    coverage_table = _build_coverage_windows(
        run_id=run_mount.run_id,
        domain_ids=timeline.domain_ids,
        cell_keys=cell_keys,
        radio_slots=timeline.radio_slots,
        blocks=flow_blocks,
    )

    # 决定主表保留列与附表保留长数组列族（全空列裁剪，核心白名单永不裁剪）
    active_array_families: list[str] = []
    dropped_array_cols: set[int] = set()
    for fam_name, fam_plan in plan.array_families.items():
        if fam_plan.storage_target == "arrays_list":
            fam_non_null = int(sum(non_null_counts[idx] for idx in fam_plan.col_indices))
            if fam_non_null > 0:
                active_array_families.append(fam_name)
            else:
                dropped_array_cols.update(fam_plan.col_indices)

    keep_main_cols: list[str] = []
    keep_array_member_cols: list[str] = []
    profile_entries: list[dict[str, Any]] = []
    dropped_null_count = 0

    for col in plan.columns:
        nn = int(non_null_counts[col.col_index])
        fspec = cat.get_field_spec(col.normalized_name)
        if col.storage_target == "arrays_list":
            if col.col_index in dropped_array_cols:
                status = "ALL_NULL_DROPPED"
                target = "dropped"
                dropped_null_count += 1
            else:
                status = "AVAILABLE" if nn == total_rows and total_rows > 0 else "PARTIAL_NULL"
                target = "arrays_list"
                keep_array_member_cols.append(col.normalized_name)
        else:
            if nn == 0 and not col.never_drop:
                status = "ALL_NULL_DROPPED"
                target = "dropped"
                dropped_null_count += 1
            else:
                status = "AVAILABLE" if (nn == total_rows and total_rows > 0) else "PARTIAL_NULL"
                target = col.storage_target
                keep_main_cols.append(col.normalized_name)

        profile_entries.append(
            ColumnProfileEntry(
                col_index=col.col_index,
                raw_name=col.raw_name,
                normalized_name=col.normalized_name,
                tlv_segment=col.tlv_segment,
                storage_target=target,  # type: ignore[arg-type]
                status=status,  # type: ignore[arg-type]
                non_null_count=nn,
                total_rows=total_rows,
                data_level=fspec.data_level,
                unit=fspec.unit,
            ).model_dump()
        )

    # Pass 2：仅读取非空保留列与非空长数组成员列（自动跳过 3800+ 全空列，极速低内存）
    needed_pass2 = keep_main_cols + keep_array_member_cols
    read_opts_p2 = pacsv.ReadOptions(
        column_names=norm_names,
        skip_rows=1,
        block_size=CSV_STREAM_BLOCK_BYTES,
        encoding=py_encoding,
    )
    conv_opts_p2 = pacsv.ConvertOptions(
        include_columns=needed_pass2,
        column_types={name: pa.string() for name in needed_pass2},
        strings_can_be_null=True,
        quoted_strings_can_be_null=True,
    )
    raw_pass2_table = pacsv.read_csv(path, read_options=read_opts_p2, convert_options=conv_opts_p2)

    # 计算按 (radio_slot NULLS LAST, file_row_id) 的确定性全局排序索引
    sort_keys = np.array(
        [
            (
                timeline.radio_slots[i] if timeline.radio_slots[i] is not None else (1 << 60),
                file_row_ids[i],
            )
            for i in range(total_rows)
        ],
        dtype=[("rslot", np.int64), ("frow", np.int64)],
    )
    order_idx = np.argsort(sort_keys, order=("rslot", "frow"))

    # 质量标记与清洗
    is_valid_ue_layer = np.ones(total_rows, dtype=bool)
    has_sentinel = np.zeros(total_rows, dtype=bool)
    is_extreme = np.zeros(total_rows, dtype=bool)
    has_cross_res_conflict = np.zeros(total_rows, dtype=bool)
    sentinel_audit: list[dict[str, Any]] = [{} for _ in range(total_rows)]

    parsed_main_cols: dict[str, pa.Array] = {}
    candidate_levels: dict[str, str] = {}

    for cname in keep_main_cols:
        raw_list: list[str | None] = raw_pass2_table.column(cname).to_pylist()
        fspec = cat.get_field_spec(cname)

        if cname in STRING_SCALAR_COLS or fspec.dtype == "string":
            cleaned_str = [s.strip() if isinstance(s, str) and s.strip() else None for s in raw_list]
            parsed_main_cols[cname] = pa.array(cleaned_str, type=pa.string())
            continue

        vals, is_numeric = _parse_numeric_column(raw_list, fspec.dtype)
        if not is_numeric:
            cleaned_str = [s.strip() if isinstance(s, str) and s.strip() else None for s in raw_list]
            parsed_main_cols[cname] = pa.array(cleaned_str, type=pa.string())
            continue

        # 1) ueLayerNum 合法集合校验
        if cname == "ueLayerNum" and fspec.allowed_values:
            allowed_set = set(fspec.allowed_values)
            for i, v in enumerate(vals):
                if v is not None and v not in allowed_set:
                    is_valid_ue_layer[i] = False
                    has_sentinel[i] = True
                    sentinel_audit[i][cname] = v

        # 2) 哨兵无效值（-32768 / 65535 / NaN / Inf）剔除为 NULL，物理极端值保留并打标
        sentinels = set(fspec.sentinel_values) | {-32768.0, -32768}
        ext_bounds = fspec.extreme_bounds
        for i, v in enumerate(vals):
            if v is None:
                continue
            fv = float(v)
            if not math.isfinite(fv) or fv in sentinels:
                has_sentinel[i] = True
                sentinel_audit[i][cname] = str(v) if not math.isfinite(fv) else v
                vals[i] = None
            elif ext_bounds is not None:
                low_b = ext_bounds.get("low")
                high_b = ext_bounds.get("high")
                if (low_b is not None and fv <= low_b) or (high_b is not None and fv >= high_b):
                    is_extreme[i] = True

        # 3) 小区级共享配置 BRACKET_EQUAL 连续同值段补齐
        if fspec.cell_continuity_fill and total_rows > 2:
            _bracket_equal_fill_inplace(vals, timeline.domain_ids, cell_keys, order_idx)

        # 4) 用户级字段同轮发块跨 resourceId 冲突检测
        if fspec.data_level == "ue" and cname != "crnti":
            by_tti: dict[tuple[str, int], set[Any]] = {}
            by_tti_rows: dict[tuple[str, int], list[int]] = {}
            for i, v in enumerate(vals):
                if flow_dropped_mask[i] or v is None:
                    continue
                seg = segment_ids[i]
                tti = tti_cnts[i]
                if seg is not None and tti is not None:
                    k = (seg, int(tti))
                    by_tti.setdefault(k, set()).add(v)
                    by_tti_rows.setdefault(k, []).append(i)
            for k, vset in by_tti.items():
                if len(vset) > 1:
                    for r_idx in by_tti_rows[k]:
                        has_cross_res_conflict[r_idx] = True

        # 5) 未知字段体检建议
        if not fspec.is_mapped and fspec.data_level == "unknown":
            cand = _infer_candidate_data_level(vals, segment_ids, tti_cnts, res_ids)
            if cand is not None:
                candidate_levels[cname] = cand

        is_all_int = all((v is None or isinstance(v, int)) for v in vals)
        arr_type = pa.int64() if is_all_int else pa.float64()
        parsed_main_cols[cname] = pa.array(vals, type=arr_type)

    if candidate_levels:
        for entry in profile_entries:
            if entry["normalized_name"] in candidate_levels:
                entry["candidate_data_level"] = candidate_levels[entry["normalized_name"]]

    drop_reasons: list[str | None] = []
    for i in range(total_rows):
        if flow_dropped_mask[i]:
            drop_reasons.append("INVALID_FLOW_CTRL")
        elif not is_valid_ue_layer[i]:
            drop_reasons.append("INVALID_UE_LAYER")
        elif timeline.radio_slots[i] is None:
            drop_reasons.append("INVALID_TIME_COORD")
        else:
            drop_reasons.append(None)

    sentinel_jsons: list[str | None] = [
        json.dumps(d, ensure_ascii=False) if d else None for d in sentinel_audit
    ]

    # 组装主表（8 个统一系统坐标列置顶 + 派生时间辅助列 + 质量审计列 + 业务非空列），按 order_idx 排序写出
    sys_and_audit_fields: list[tuple[str, pa.Array]] = [
        ("record_id", pa.array(record_ids, type=pa.int64())),
        ("run_id", pa.array([run_mount.run_id] * total_rows, type=pa.string())),
        ("file_id", pa.array([file_id] * total_rows, type=pa.string())),
        ("file_row_id", pa.array(file_row_ids, type=pa.int64())),
        ("domain_id", pa.array(timeline.domain_ids, type=pa.string())),
        ("radio_slot", pa.array(timeline.radio_slots, type=pa.int64())),
        ("cell_key", pa.array(cell_keys, type=pa.string())),
        ("segment_id", pa.array(segment_ids, type=pa.string())),
        ("slot_in_frame", pa.array(timeline.slot_in_frames, type=pa.int32())),
        ("slot_in_cycle", pa.array(timeline.slot_in_cycles, type=pa.int32())),
        ("is_flow_ctrl_dropped", pa.array(flow_dropped_mask.tolist(), type=pa.bool_())),
        ("is_valid_ue_layer", pa.array(is_valid_ue_layer.tolist(), type=pa.bool_())),
        ("has_sentinel_value", pa.array(has_sentinel.tolist(), type=pa.bool_())),
        ("is_extreme_value", pa.array(is_extreme.tolist(), type=pa.bool_())),
        (
            "has_cross_resource_conflict",
            pa.array(has_cross_res_conflict.tolist(), type=pa.bool_()),
        ),
        ("drop_reason", pa.array(drop_reasons, type=pa.string())),
        ("sentinel_raw_json", pa.array(sentinel_jsons, type=pa.string())),
    ]

    existing_col_names = {name for name, _ in sys_and_audit_fields}
    for cname in keep_main_cols:
        if cname not in existing_col_names:
            sys_and_audit_fields.append((cname, parsed_main_cols[cname]))

    pa_order = pa.array(order_idx, type=pa.int64())
    unsorted_main = pa.Table.from_arrays(
        [arr for _, arr in sys_and_audit_fields],
        names=[name for name, _ in sys_and_audit_fields],
    )
    sorted_main = unsorted_main.take(pa_order)

    run_pq_dir = workspace.parquet_dir / run_mount.run_id
    run_pq_dir.mkdir(parents=True, exist_ok=True)
    main_pq_path = run_pq_dir / f"{file_id}_l1_srs_main.parquet"
    cov_pq_path = run_pq_dir / f"{file_id}_coverage_windows.parquet"
    arr_pq_path: Path | None = None

    pq.write_table(
        sorted_main,
        main_pq_path,
        compression="zstd",
        row_group_size=PARQUET_ROW_GROUP_SIZE,
        write_statistics=True,
    )
    pq.write_table(coverage_table, cov_pq_path, compression="zstd")

    # 按需生成长数组附表 l1_srs_arrays.parquet（折叠为原生 LIST<FLOAT>）
    if active_array_families:
        arr_fields: list[tuple[str, pa.Array]] = [
            ("record_id", pa.array(record_ids, type=pa.int64())),
            ("run_id", pa.array([run_mount.run_id] * total_rows, type=pa.string())),
            ("file_id", pa.array([file_id] * total_rows, type=pa.string())),
            ("radio_slot", pa.array(timeline.radio_slots, type=pa.int64())),
        ]
        for fam_name in active_array_families:
            fam_plan = plan.array_families[fam_name]
            member_lists: list[list[float | None]] = []
            for m_col in fam_plan.normalized_names:
                raw_m = raw_pass2_table.column(m_col).to_pylist()
                m_floats: list[float | None] = []
                for s in raw_m:
                    if s is None or not s.strip():
                        m_floats.append(None)
                    else:
                        try:
                            fv = float(s.strip())
                            m_floats.append(
                                fv if (math.isfinite(fv) and fv not in (-32768.0, 65535.0)) else None
                            )
                        except ValueError:
                            m_floats.append(None)
                member_lists.append(m_floats)

            row_lists: list[list[float | None] | None] = []
            k_len = len(member_lists)
            for r in range(total_rows):
                vec = [member_lists[j][r] for j in range(k_len)]
                if all(v is None for v in vec):
                    row_lists.append(None)
                else:
                    row_lists.append(vec)
            arr_fields.append((fam_name, pa.array(row_lists, type=pa.list_(pa.float32()))))

        unsorted_arr = pa.Table.from_arrays(
            [arr for _, arr in arr_fields],
            names=[name for name, _ in arr_fields],
        )
        sorted_arr = unsorted_arr.take(pa_order)
        arr_pq_path = run_pq_dir / f"{file_id}_l1_srs_arrays.parquet"
        pq.write_table(
            sorted_arr,
            arr_pq_path,
            compression="zstd",
            row_group_size=PARQUET_ROW_GROUP_SIZE,
            write_statistics=True,
        )

    flow_dropped_cnt = int(np.sum(flow_dropped_mask))
    valid_cnt = int(
        sum(
            1
            for i in range(total_rows)
            if (not flow_dropped_mask[i])
            and is_valid_ue_layer[i]
            and (timeline.radio_slots[i] is not None)
        )
    )
    overall_cov = "partial" if flow_dropped_cnt > 0 else ("complete" if valid_cnt > 0 else "unknown")

    profile_doc = {
        "encoding": enc,
        "total_columns": n_cols,
        "kept_main_columns": len(keep_main_cols),
        "dropped_null_columns": dropped_null_count,
        "kept_array_families": active_array_families,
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
        file_id=file_id,
        file_seq=file_seq,
        run_id=run_mount.run_id,
        source_type="L1_SRS",
        format_version=cat.format_version,
        original_name=path.name,
        sha256=sha256,
        byte_size=path.stat().st_size,
        total_rows=total_rows,
        valid_rows=valid_cnt,
        flow_dropped_rows=flow_dropped_cnt,
        align_status=align_status,  # type: ignore[arg-type]
        column_profile_json=json.dumps(profile_doc, ensure_ascii=False),
        main_parquet_path=str(main_pq_path),
        arrays_parquet_path=str(arr_pq_path) if arr_pq_path else None,
        coverage_parquet_path=str(cov_pq_path),
        created_at=utc_now_iso(),
    )
    workspace.register_source_file(rec)

    return IngestSummary(
        file_id=file_id,
        run_id=run_mount.run_id,
        deduplicated=False,
        total_rows=total_rows,
        valid_rows=valid_cnt,
        flow_dropped_rows=flow_dropped_cnt,
        kept_main_columns=len(keep_main_cols),
        dropped_null_columns=dropped_null_count,
        kept_array_families=active_array_families,
        align_status=align_status,
        coverage_status=overall_cov,
        main_parquet_path=str(main_pq_path),
        arrays_parquet_path=str(arr_pq_path) if arr_pq_path else None,
    )
