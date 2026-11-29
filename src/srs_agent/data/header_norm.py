"""4,186 列 TLV 分段定位、重复列确定性规范化与短/长数组列族识别模块。"""

from __future__ import annotations

import csv
import re
from dataclasses import dataclass, field
from pathlib import Path

from srs_agent.knowledge.catalog import ARRAY_COL_RE, FieldCatalog, load_field_catalog
from srs_agent.schemas import StorageTarget

SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_\[\]]*$")


@dataclass(frozen=True)
class NormalizedColumn:
    """原始 CSV 单列规范化结果。"""

    col_index: int
    raw_name: str
    normalized_name: str
    tlv_segment: str
    storage_target: StorageTarget
    never_drop: bool
    array_family: str | None = None
    array_index: int | None = None
    duplicate_of_col: int | None = None
    rename_reason: str | None = None


@dataclass(frozen=True)
class ArrayFamilyPlan:
    """数组列族聚合计划（长度 <= 4 展平留主表，长度 > 4 折叠为 LIST<FLOAT> 进附表）。"""

    family_name: str
    raw_base_name: str
    tlv_segment: str
    col_indices: tuple[int, ...]
    normalized_names: tuple[str, ...]
    storage_target: StorageTarget

    @property
    def length(self) -> int:
        return len(self.col_indices)


@dataclass
class HeaderPlan:
    """整份 NR_SRS CSV 表头规范化执行计划。"""

    encoding: str
    raw_headers: list[str]
    columns: list[NormalizedColumn]
    array_families: dict[str, ArrayFamilyPlan] = field(default_factory=dict)
    warnings: list[str] = field(default_factory=list)

    @property
    def total_columns(self) -> int:
        return len(self.columns)

    @property
    def normalized_names(self) -> list[str]:
        return [c.normalized_name for c in self.columns]

    def by_normalized_name(self) -> dict[str, NormalizedColumn]:
        return {c.normalized_name: c for c in self.columns}


def detect_csv_encoding_and_headers(
    csv_path: Path,
    explicit_encoding: str | None = None,
) -> tuple[str, list[str]]:
    """探测 CSV 编码（兼容 UTF-8-SIG / UTF-8 / GBK）并精确解析首行原始表头。"""
    candidates = (
        [explicit_encoding]
        if explicit_encoding
        else ["utf-8-sig", "utf-8", "gb18030", "gbk"]
    )
    last_err: Exception | None = None
    for enc in candidates:
        try:
            with csv_path.open("r", encoding=enc, newline="") as fh:
                reader = csv.reader(fh)
                first_row = next(reader, None)
                # 额外读取少量行确认后续字节编码合法
                for _ in range(8):
                    if next(reader, None) is None:
                        break
            if first_row is None:
                raise ValueError(f"CSV file is empty: {csv_path}")
            cleaned = [col.strip() for col in first_row]
            return enc, cleaned
        except UnicodeDecodeError as exc:
            last_err = exc
            continue
    raise UnicodeDecodeError(
        "csv",
        b"",
        0,
        1,
        f"Unable to decode CSV {csv_path} with candidates {candidates}: {last_err}",
    )


def _struct_block_prefix(col_index: int, catalog: FieldCatalog) -> tuple[str | None, str | None]:
    """若列位于重复结构体块（如 resa_block / lcs_channel_block），返回确定性前缀。"""
    for blk in catalog.repeated_struct_blocks:
        if blk.stride:
            start, end = blk.col_ranges[0]
            if start <= col_index <= end:
                occ_idx = (col_index - start) // blk.stride
                if 0 <= occ_idx < blk.occurrences:
                    prefix = blk.prefix_template.format(idx=occ_idx)
                    return prefix, f"repeated_struct:{blk.name}[{occ_idx}]"
        else:
            for occ_idx, (start, end) in enumerate(blk.col_ranges):
                if start <= col_index <= end:
                    prefix = blk.prefix_template.format(idx=occ_idx)
                    return prefix, f"repeated_struct:{blk.name}[{occ_idx}]"
    return None, None


def normalize_srs_headers(
    raw_headers: list[str],
    catalog: FieldCatalog | None = None,
    encoding: str = "utf-8-sig",
    strict_whitelist_positions: bool | None = None,
) -> HeaderPlan:
    """按 v4.5 四条刚性表头契约规范化 NR_SRS 表头。"""
    cat = catalog or load_field_catalog("l1_srs", "v1")
    warnings: list[str] = []
    n_cols = len(raw_headers)

    # 当列数等于标准 4,186 列时默认强校验核心白名单精确列位
    strict_pos = (
        (n_cols == cat.total_columns)
        if strict_whitelist_positions is None
        else strict_whitelist_positions
    )
    if n_cols != cat.total_columns:
        warnings.append(
            f"Header count is {n_cols} (standard l1_srs.v1 expects {cat.total_columns})."
        )

    # 第一遍：生成唯一规范化列名（显式覆盖 -> 重复结构体块 -> 首次为主 + 前缀隔离）
    first_seen_col: dict[str, int] = {}
    dup_counter: dict[str, int] = {}
    used_names: set[str] = set()
    provisional: list[tuple[int, str, str, str, int | None, str | None]] = []

    for idx, raw in enumerate(raw_headers):
        raw_clean = raw.strip() or f"unnamed_col_{idx}"
        tlv_seg = cat.tlv_for_index(idx).id

        duplicate_of: int | None = None
        reason: str | None = None

        override = cat.explicit_overrides.get(idx)
        if override and override.raw_name == raw_clean:
            candidate = override.normalized_name
            duplicate_of = first_seen_col.get(raw_clean)
            reason = f"explicit_override:{override.reason}"
        else:
            prefix, blk_reason = _struct_block_prefix(idx, cat)
            if prefix is not None and n_cols == cat.total_columns:
                candidate = f"{prefix}{raw_clean}"
                reason = blk_reason
            else:
                candidate = raw_clean

        if raw_clean not in first_seen_col:
            first_seen_col[raw_clean] = idx

        if candidate not in used_names:
            final_name = candidate
        else:
            duplicate_of = duplicate_of if duplicate_of is not None else first_seen_col.get(raw_clean)
            occ = dup_counter.get(candidate, 0) + 1
            dup_counter[candidate] = occ
            final_name = f"{tlv_seg}_dup{occ}_{candidate}"
            while final_name in used_names:
                occ += 1
                final_name = f"{tlv_seg}_dup{occ}_{candidate}"
            reason = reason or "first_wins_suffix_rest"

        used_names.add(final_name)
        provisional.append((idx, raw_clean, final_name, tlv_seg, duplicate_of, reason))

    # 校验核心白名单列
    never_drop_names = set(cat.never_drop_fields.keys())
    present_norm_map = {item[2]: item[0] for item in provisional}
    for wl_name, wl_spec in cat.never_drop_fields.items():
        if strict_pos and wl_spec.col_index is not None:
            actual_raw = raw_headers[wl_spec.col_index].strip()
            actual_norm = provisional[wl_spec.col_index][2]
            if actual_norm != wl_name:
                raise ValueError(
                    f"Core whitelist position mismatch at col {wl_spec.col_index}: "
                    f"expected '{wl_name}', got raw='{actual_raw}' (normalized='{actual_norm}')"
                )
        elif wl_name not in present_norm_map:
            warnings.append(f"Core whitelist column '{wl_name}' is absent from CSV headers.")

    # 第二遍：识别连续或同前缀数组列族 foo[0..K-1]，决定短数组展平 vs 长数组折叠
    grouped_arrays: dict[str, list[tuple[int, int, str, str]]] = {}
    for idx, raw_clean, final_name, tlv_seg, _, _ in provisional:
        m = ARRAY_COL_RE.match(final_name)
        if m:
            base = m.group("base")
            arr_idx = int(m.group("idx"))
            raw_m = ARRAY_COL_RE.match(raw_clean)
            raw_base = raw_m.group("base") if raw_m else base
            grouped_arrays.setdefault(base, []).append((arr_idx, idx, final_name, raw_base))

    array_plans: dict[str, ArrayFamilyPlan] = {}
    col_to_array: dict[int, tuple[str, int, StorageTarget]] = {}

    for base_name, members in grouped_arrays.items():
        members_sorted = sorted(members, key=lambda x: (x[0], x[1]))
        length = len(members_sorted)
        # 若字典显式指定了该列族存储策略则优先遵循，否则按长度 <= 4 规则判定
        cat_fam = cat.array_families.get(base_name)
        if cat_fam is not None:
            target: StorageTarget = (
                "main_flat" if cat_fam.storage == "main_flat" else "arrays_list"
            )
        else:
            target = "main_flat" if length <= cat.short_array_max_len else "arrays_list"

        first_col_idx = members_sorted[0][1]
        tlv_seg = cat.tlv_for_index(first_col_idx).id
        raw_base = members_sorted[0][3]

        plan = ArrayFamilyPlan(
            family_name=base_name,
            raw_base_name=raw_base,
            tlv_segment=tlv_seg,
            col_indices=tuple(m[1] for m in members_sorted),
            normalized_names=tuple(m[2] for m in members_sorted),
            storage_target=target,
        )
        array_plans[base_name] = plan
        for arr_idx, col_idx, _, _ in members_sorted:
            col_to_array[col_idx] = (base_name, arr_idx, target)

    columns: list[NormalizedColumn] = []
    for idx, raw_clean, final_name, tlv_seg, duplicate_of, reason in provisional:
        is_never_drop = final_name in never_drop_names
        if idx in col_to_array:
            fam_name, arr_idx, target = col_to_array[idx]
            columns.append(
                NormalizedColumn(
                    col_index=idx,
                    raw_name=raw_clean,
                    normalized_name=final_name,
                    tlv_segment=tlv_seg,
                    storage_target=target,
                    never_drop=is_never_drop,
                    array_family=fam_name,
                    array_index=arr_idx,
                    duplicate_of_col=duplicate_of,
                    rename_reason=reason,
                )
            )
        else:
            columns.append(
                NormalizedColumn(
                    col_index=idx,
                    raw_name=raw_clean,
                    normalized_name=final_name,
                    tlv_segment=tlv_seg,
                    storage_target="main_scalar",
                    never_drop=is_never_drop,
                    duplicate_of_col=duplicate_of,
                    rename_reason=reason,
                )
            )

    return HeaderPlan(
        encoding=encoding,
        raw_headers=list(raw_headers),
        columns=columns,
        array_families=array_plans,
        warnings=warnings,
    )
