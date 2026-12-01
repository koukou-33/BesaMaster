"""分源字段字典（field_catalog.v2 零硬编码列号）、物理角色本体、领域联动规则与特性规则加载模块。"""

from __future__ import annotations

import re
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator

from srs_agent.config import get_settings

ARRAY_COL_RE = re.compile(r"^(?P<base>.+)\[(?P<idx>\d+)\]$")
PLACEHOLDER_ZH_NAMES = {"", "tbd", "null", "none", "unknown"}


class FieldSpec(BaseModel):
    """已登记标量或数组元素字段的权威元数据（支持 field_catalog.v2 状态机）。"""

    model_config = ConfigDict(frozen=True, extra="ignore")

    name: str
    status: str = "VERIFIED"
    tlv_segment: str | None = None
    col_index: int | None = None
    dtype: str = "float64"
    physical_role: str = "UNMAPPED_FIELD"
    data_level: str = "unknown"
    never_drop: bool = False
    flow_block_key: bool = False
    flow_presence_key: bool = False
    cell_continuity_fill: bool = False
    linear_power_mean: bool = False
    zh_name: str = ""
    unit: str = "raw"
    scale: float | None = None
    valid_range: tuple[float, float] | None = None
    allowed_values: list[int | float | str] | None = None
    sentinel_values: list[float] = Field(default_factory=list)
    extreme_bounds: dict[str, float] | None = None
    aliases: list[str] = Field(default_factory=list)
    code_ref: str | None = None
    is_mapped: bool = True
    storage: str = "main_scalar"

    @field_validator("physical_role", mode="before")
    @classmethod
    def _coerce_role(cls, v: Any) -> str:
        if v is None or str(v).strip() == "":
            return "UNMAPPED_FIELD"
        return str(v)

    @field_validator("zh_name", mode="before")
    @classmethod
    def _coerce_zh_name(cls, v: Any) -> str:
        if v is None:
            return ""
        s = str(v).strip()
        return "" if s.lower() in PLACEHOLDER_ZH_NAMES else s


class ArrayFamilySpec(BaseModel):
    """数组列族定义（零列号依赖，支持 main_flat 短数组与 arrays_list 长数组）。"""

    model_config = ConfigDict(frozen=True, extra="ignore")

    name: str
    status: str = "VERIFIED"
    tlv_segment: str | None = None
    col_range: tuple[int, int] | None = None
    length: int
    storage: str
    physical_role: str = "DIAGNOSTIC_ARRAY"
    data_level: str = "unknown"
    zh_name: str = ""
    unit: str = "raw"
    scale: float | None = None
    code_ref: str | None = None

    @field_validator("physical_role", mode="before")
    @classmethod
    def _coerce_arr_role(cls, v: Any) -> str:
        if v is None or str(v).strip() == "":
            return "UNMAPPED_FIELD"
        return str(v)

    @field_validator("zh_name", mode="before")
    @classmethod
    def _coerce_arr_zh(cls, v: Any) -> str:
        if v is None:
            return ""
        s = str(v).strip()
        return "" if s.lower() in PLACEHOLDER_ZH_NAMES else s


class FieldCatalog:
    """单个 source_type（如 l1_srs）的零列号硬编码字段字典与语义查询器。"""

    def __init__(
        self,
        raw_catalog: dict[str, Any],
        concepts: dict[str, Any],
    ) -> None:
        self.schema_version: str = str(raw_catalog.get("schema_version", "field_catalog.v2"))
        self.source_type: str = str(raw_catalog.get("source_type", "l1_srs")).lower()
        self.format_version: str = str(raw_catalog.get("format_version", "v1"))
        self.encoding: str = str(raw_catalog.get("encoding", "utf-8-sig"))
        self.concepts: dict[str, Any] = concepts

        dup_policy = raw_catalog.get("duplicate_column_policy", {})
        self.default_dup_rule: str = str(
            dup_policy.get("rule") or dup_policy.get("default_rule") or "case_insensitive_first_wins_tlv_prefix_rest"
        )

        arr_policy = raw_catalog.get("array_storage_policy", {})
        self.short_array_max_len: int = int(arr_policy.get("short_array_max_len", 4))
        self.long_array_target: str = str(arr_policy.get("long_array_target", "l1_srs_arrays"))

        raw_block_keys = raw_catalog.get("flow_control_block_key") or [
            "uwTtiCnt1",
            "logicCellId",
            "symIdx",
        ]
        self.flow_control_block_key: tuple[str, ...] = tuple(str(k) for k in raw_block_keys)

        self.fields: dict[str, FieldSpec] = {}
        self.alias_map: dict[str, str] = {}
        for fname, fdict in raw_catalog.get("fields", {}).items():
            st = str(fdict.get("status", "VERIFIED"))
            mapped_flag = st != "UNMAPPED_FIELD"
            spec = FieldSpec(
                name=fname,
                is_mapped=mapped_flag,
                storage="main_scalar",
                **{k: v for k, v in fdict.items() if k not in ("is_mapped", "storage")},
            )
            self.fields[fname] = spec
            self.alias_map[fname.lower()] = fname
            if spec.zh_name:
                self.alias_map[spec.zh_name.lower()] = fname
            for alias in spec.aliases:
                al = str(alias).strip()
                if al and al.lower() not in PLACEHOLDER_ZH_NAMES:
                    self.alias_map[al.lower()] = fname

        self.array_families: dict[str, ArrayFamilySpec] = {}
        for aname, adict in raw_catalog.get("array_families", {}).items():
            aspec = ArrayFamilySpec(name=aname, **adict)
            self.array_families[aname] = aspec
            self.alias_map[aname.lower()] = aname
            if aspec.zh_name:
                self.alias_map[aspec.zh_name.lower()] = aname

    @property
    def never_drop_fields(self) -> dict[str, FieldSpec]:
        return {k: v for k, v in self.fields.items() if v.never_drop}

    @property
    def cell_continuity_fields(self) -> list[str]:
        return [k for k, v in self.fields.items() if v.cell_continuity_fill]

    def resolve_name(self, name_or_alias: str) -> str:
        """将标准名、大小写变体或中文别名解析为规范列名；未知列原样返回。"""
        cleaned = name_or_alias.strip()
        lower = cleaned.lower()
        if lower in self.alias_map:
            return self.alias_map[lower]
        m = ARRAY_COL_RE.match(cleaned)
        if m:
            base = m.group("base")
            idx = m.group("idx")
            if base.lower() in self.alias_map:
                return f"{self.alias_map[base.lower()]}[{idx}]"
        return cleaned

    def get_field_spec(self, col_name: str) -> FieldSpec:
        """获取任意列（标量、短数组元素、长数组列族、带 tlv{k}_dup{n}_ 前缀副本或未知列）的完整元数据。"""
        resolved = self.resolve_name(col_name)
        if resolved in self.fields:
            return self.fields[resolved]
        if resolved in self.array_families:
            fam = self.array_families[resolved]
            return FieldSpec(
                name=fam.name,
                status=fam.status,
                tlv_segment=fam.tlv_segment,
                dtype="list<float32>" if fam.storage == "arrays_list" else "float32",
                physical_role=fam.physical_role,
                data_level=fam.data_level,
                zh_name=fam.zh_name,
                unit=fam.unit,
                scale=fam.scale,
                code_ref=fam.code_ref,
                linear_power_mean=(fam.unit == "dBm"),
                is_mapped=(fam.status != "UNMAPPED_FIELD"),
                storage=fam.storage,
            )
        m = ARRAY_COL_RE.match(resolved)
        if m:
            base = m.group("base")
            idx = int(m.group("idx"))
            if base in self.array_families:
                fam = self.array_families[base]
                return FieldSpec(
                    name=resolved,
                    status=fam.status,
                    tlv_segment=fam.tlv_segment,
                    dtype="float32",
                    physical_role=fam.physical_role,
                    data_level=fam.data_level,
                    zh_name=f"{fam.zh_name}[{idx}]" if fam.zh_name else "",
                    unit=fam.unit,
                    scale=fam.scale,
                    code_ref=fam.code_ref,
                    linear_power_mean=(fam.unit == "dBm"),
                    is_mapped=(fam.status != "UNMAPPED_FIELD"),
                    storage=fam.storage,
                )
        return FieldSpec(
            name=col_name,
            status="UNMAPPED_FIELD",
            dtype="float64",
            physical_role="UNMAPPED_FIELD",
            data_level="unknown",
            zh_name="",
            unit="raw",
            is_mapped=False,
            storage="main_scalar",
        )


def _read_yaml(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    with path.open("r", encoding="utf-8") as fh:
        # 优先使用 C 加速 SafeLoader 以秒级加载 6,000 行全量字典
        loader = getattr(yaml, "CSafeLoader", yaml.SafeLoader)
        data = yaml.load(fh, Loader=loader)
    return data if isinstance(data, dict) else {}


@lru_cache(maxsize=8)
def load_field_catalog(
    source_type: str = "l1_srs",
    version: str = "v1",
    knowledge_dir: str | None = None,
) -> FieldCatalog:
    """加载指定数据源与版本的权威字段字典（带缓存）。"""
    kdir = Path(knowledge_dir) if knowledge_dir else get_settings().resolved_knowledge_dir()
    concepts = _read_yaml(kdir / "field_catalog" / "_concepts.yaml")
    cat_path = kdir / "field_catalog" / source_type.lower() / f"{version}.yaml"
    if not cat_path.exists():
        raise FileNotFoundError(f"Field catalog not found: {cat_path}")
    raw_cat = _read_yaml(cat_path)
    return FieldCatalog(raw_catalog=raw_cat, concepts=concepts)


@lru_cache(maxsize=4)
def load_domain_relations(knowledge_dir: str | None = None) -> dict[str, Any]:
    kdir = Path(knowledge_dir) if knowledge_dir else get_settings().resolved_knowledge_dir()
    return _read_yaml(kdir / "domain_relations.yaml")


@lru_cache(maxsize=8)
def load_feature_rules(
    feature_id: str = "spf",
    knowledge_dir: str | None = None,
) -> dict[str, Any]:
    kdir = Path(knowledge_dir) if knowledge_dir else get_settings().resolved_knowledge_dir()
    return _read_yaml(kdir / "features" / f"{feature_id}_rules.yaml")
