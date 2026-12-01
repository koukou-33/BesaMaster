"""零硬编码列号动态 TLV 分段、大小写不敏感判重与短/长数组列族识别模块（header_norm.py，v5.1）。

遵循 01_DATA_ETL_AND_STORAGE.md 第 3 节 4 条刚性规则：
1. 动态 TLV 分段：仅读 CSV 首行，每遇到 `tag`（大小写不敏感）递增 TLV 编号（tlv0 -> tlv1 -> tlv2 -> tlv3...），自适应 3,907 列 / 4,186 列等任意版本；
2. 大小写不敏感判重：seen_lower 与 used_norm_lower 全程按 name.lower() 判重，彻底杜绝 ripMoveFlag vs ripmoveFlag 在 DuckDB 触发 Duplicate column 崩溃；
3. 首次为主 + 后续前缀隔离：首次出现保留原始大小写标准名；后续重名或大小写碰撞加 `tlv{k}_dup{n}_` 前缀（数组元素保持 `tlv{k}_dup{n}_{base}[idx]` 以便同族折叠）；位于 tlv_idx >= 2 的裸 `slot` 自动重命名为 `tlv{k}_slot`；
4. 核心白名单保护：14 个核心坐标与流控键按规范化列名大小写不敏感匹配，永不参与全空裁剪。
"""

from __future__ import annotations

import csv
import re
from dataclasses import dataclass, field
from pathlib import Path

from srs_agent.knowledge.catalog import ARRAY_COL_RE, FieldCatalog, load_field_catalog
from srs_agent.schemas import StorageTarget

CORE_WHITELIST: frozenset[str] = frozenset(
    {
        "uwTtiCnt1",
        "uwDate",
        "uwTime",
        "logicCellId",
        "symIdx",
        "frmNum",
        "subFrmNum",
        "slotId",
        "crnti",
        "l2PhyCellInst",
        "freqUserRbStart",
        "freqUserRbNum",
        "ueLayerNum",
        "resourceId",
    }
)
CORE_WHITELIST_LOWER: dict[str, str] = {c.lower(): c for c in CORE_WHITELIST}


@dataclass(frozen=True)
class NormalizedColumn:
    """原始 CSV 单列动态规范化结果。"""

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
    """整份 NR_SRS CSV 零硬编码表头规范化执行计划。"""

    encoding: str
    raw_headers: list[str]
    columns: list[NormalizedColumn]
    tlv_count: int = 1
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
    """仅读取首行表头（外加至多 4 行编码探针），兼容 utf-8-sig / utf-8 / gb18030 / gbk。"""
    with csv_path.open("rb") as fb:
        sample_lines = [fb.readline() for _ in range(5)]
    first_raw = sample_lines[0] if sample_lines else b""
    if not first_raw or not first_raw.strip():
        raise ValueError(f"CSV file is empty or missing header row: {csv_path}")
    if b"\x00" in first_raw:
        raise ValueError(f"CSV header contains binary NUL corruption: {csv_path}")

    candidates = (
        [explicit_encoding]
        if explicit_encoding
        else ["utf-8-sig", "utf-8", "gb18030", "gbk"]
    )
    sample_blob = b"".join(line for line in sample_lines if line and b"\x00" not in line)
    last_err: Exception | None = None
    for enc in candidates:
        try:
            _ = sample_blob.decode(enc, errors="strict")
            header_text = first_raw.decode(enc, errors="strict")
            parsed = next(csv.reader([header_text], strict=True), None)
            if not parsed:
                raise ValueError(f"Empty parsed CSV header: {csv_path}")
            return enc, [col.strip() for col in parsed]
        except (UnicodeDecodeError, csv.Error) as exc:
            last_err = exc
            continue

    raise ValueError(
        f"Unable to decode CSV header {csv_path} with {candidates}: {last_err}"
    )


def normalize_srs_headers(
    raw_headers: list[str],
    catalog: FieldCatalog | None = None,
    encoding: str = "utf-8-sig",
) -> HeaderPlan:
    """零硬编码动态规范化 NR_SRS 表头（兼容任意列数漂移与大小写重名列）。"""
    cat = catalog or load_field_catalog("l1_srs", "v1")
    warnings: list[str] = []

    tlv_idx = 0
    seen_lower: dict[str, int] = {}
    first_seen_col_by_lower: dict[str, int] = {}
    used_norm_lower: set[str] = set()
    provisional: list[tuple[int, str, str, str, int | None, str | None]] = []

    for idx, raw in enumerate(raw_headers):
        raw_clean = raw.strip() if raw and raw.strip() else f"unnamed_col_{idx}"
        name_lower = raw_clean.lower()

        if name_lower == "tag":
            tlv_idx += 1
        tlv_seg = f"tlv{tlv_idx}"

        occ = seen_lower.get(name_lower, 0)
        seen_lower[name_lower] = occ + 1
        duplicate_of: int | None = None
        reason: str | None = None

        if occ == 0:
            first_seen_col_by_lower[name_lower] = idx
            if name_lower == "slot" and tlv_idx >= 2:
                norm = f"tlv{tlv_idx}_slot"
                reason = "avoid_slotId_ambiguity"
            elif name_lower in CORE_WHITELIST_LOWER:
                # 统一规范核心白名单标准大小写（如 crnti / logicCellId / symIdx）
                canonical_wl = CORE_WHITELIST_LOWER[name_lower]
                norm = canonical_wl
                if canonical_wl != raw_clean:
                    reason = "canonical_whitelist_case"
            else:
                norm = raw_clean
        else:
            duplicate_of = first_seen_col_by_lower.get(name_lower)
            prefix = f"tlv{tlv_idx}_dup{occ}_"
            m = ARRAY_COL_RE.match(raw_clean)
            if m:
                norm = f"{prefix}{m.group('base')}[{m.group('idx')}]"
            else:
                norm = f"{prefix}{raw_clean}"
            reason = "case_insensitive_first_wins_tlv_prefix_rest"

        # 全局大小写不敏感唯一性硬兜底（确保传给 DuckDB 绝不报 Duplicate column name）
        while norm.lower() in used_norm_lower:
            m = ARRAY_COL_RE.match(norm)
            if m:
                norm = f"{m.group('base')}_c{idx}[{m.group('idx')}]"
            else:
                norm = f"{norm}_c{idx}"
            reason = reason or "case_collision_disambiguated"

        used_norm_lower.add(norm.lower())
        provisional.append((idx, raw_clean, norm, tlv_seg, duplicate_of, reason))

    never_drop_set = set(CORE_WHITELIST) | set(cat.never_drop_fields.keys())
    present_lower = {item[2].lower() for item in provisional}
    for wl_col in sorted(CORE_WHITELIST):
        if wl_col.lower() not in present_lower:
            warnings.append(f"Core whitelist column '{wl_col}' is absent from CSV headers.")

    # 识别全部数组列族 foo[0..K-1]（含 tlv{k}_dup{n}_foo[0..K-1]）
    grouped_arrays: dict[str, list[tuple[int, int, str, str, str]]] = {}
    for idx, raw_clean, final_name, tlv_seg, _, _ in provisional:
        m = ARRAY_COL_RE.match(final_name)
        if m:
            base = m.group("base")
            arr_idx = int(m.group("idx"))
            raw_m = ARRAY_COL_RE.match(raw_clean)
            raw_base = raw_m.group("base") if raw_m else base
            grouped_arrays.setdefault(base, []).append((arr_idx, idx, final_name, raw_base, tlv_seg))

    array_plans: dict[str, ArrayFamilyPlan] = {}
    col_to_array: dict[int, tuple[str, int, StorageTarget]] = {}

    for base_name, members in grouped_arrays.items():
        members_sorted = sorted(members, key=lambda x: (x[0], x[1]))
        length = len(members_sorted)
        raw_base = members_sorted[0][3]
        tlv_seg = members_sorted[0][4]

        cat_fam = cat.array_families.get(base_name) or cat.array_families.get(raw_base)
        if cat_fam is not None and length == cat_fam.length:
            target: StorageTarget = (
                "main_flat" if cat_fam.storage == "main_flat" else "arrays_list"
            )
        else:
            target = "main_flat" if length <= cat.short_array_max_len else "arrays_list"

        plan = ArrayFamilyPlan(
            family_name=base_name,
            raw_base_name=raw_base,
            tlv_segment=tlv_seg,
            col_indices=tuple(m[1] for m in members_sorted),
            normalized_names=tuple(m[2] for m in members_sorted),
            storage_target=target,
        )
        array_plans[base_name] = plan
        for arr_idx, col_idx, _, _, _ in members_sorted:
            col_to_array[col_idx] = (base_name, arr_idx, target)

    columns: list[NormalizedColumn] = []
    for idx, raw_clean, final_name, tlv_seg, duplicate_of, reason in provisional:
        is_never_drop = final_name in never_drop_set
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

    # 剥离内部数组元素正则命名组差异辅助函数供下游 SQL 转义复用
    _ = re.compile(r"^(.+)\[(\d+)\]$")
    return HeaderPlan(
        encoding=encoding,
        raw_headers=list(raw_headers),
        columns=columns,
        tlv_count=tlv_idx + 1,
        array_families=array_plans,
        warnings=warnings,
    )
