"""四套核心跨层数据契约与全链路 JSON 边界类型安全清洗契约（v5.1）。

包含：
1. RunMount / AnalysisContext（含 analysis_depth: OBSERVE|DIAGNOSE 与 subject_assertion）
2. ToolArtifact（含双层指纹 query_fingerprint + semantic_fingerprint，入口强制类型安全清洗）
3. GoalItem / AgentState
4. VerifiedClaim / FinalReport
5. sanitize_json_value() 与 safe_json_dumps(..., allow_nan=False) 三道防线出口
"""

from __future__ import annotations

import decimal
import json
import math
import uuid
from collections.abc import Mapping
from datetime import UTC, date, datetime
from datetime import time as dt_time
from pathlib import Path
from typing import Any, Literal, TypedDict

import numpy as np
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

ArmType = Literal["A", "B", "SINGLE", "BATCH"]
RunStatus = Literal["READY", "PARTIAL_READY", "FAILED"]
CsvStructureStatus = Literal[
    "COMPLETE",
    "SHORT_ROW_PADDED",
    "EXTRA_COLS_TRUNCATED",
    "UNPARSEABLE_REJECTED",
]
FlowStatus = Literal["VALID_FLOW", "INVALID_FLOW_CTRL", "INVALID_BLOCK_KEY"]
DrillLevel = Literal["cell", "segment", "resource", "freq_rb"]
AnalysisDepth = Literal["OBSERVE", "DIAGNOSE"]
GrainType = Literal[
    "record",
    "cell",
    "resource",
    "segment",
    "freq_rb",
    "window",
    "segment_window",
    "change_point",
]
CoverageStatus = Literal["complete", "partial", "assumed_complete", "unknown"]
AlignStatus = Literal["aligned", "local_only", "ambiguous", "conflict"]
ColumnStatus = Literal["AVAILABLE", "PARTIAL_NULL", "ALL_NULL_DROPPED", "FIELD_ABSENT"]
StorageTarget = Literal["main_scalar", "main_flat", "arrays_list", "dropped"]
GoalStatus = Literal["PENDING", "VERIFIED", "BOUNDARY_REACHED", "UNRESOLVED"]
OutputMode = Literal["CONCLUSIVE", "FACT_ONLY_NEED_EXPERT", "PARTIAL_BUDGET"]
EvidenceKind = Literal["fact", "statistical_association", "principle_inference"]

USER_ASSERTED_SINGLE_SUBJECT = "USER_ASSERTED_SINGLE_SUBJECT"


def utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


def sanitize_json_value(val: Any) -> Any:
    """递归将任意 Python / DuckDB / NumPy / Pandas 值清洗为严格符合 RFC 8259 的原生 JSON 安全类型。"""
    if val is None or isinstance(val, bool | str):
        return val

    if isinstance(val, int) and not isinstance(val, np.integer):
        return val

    if isinstance(val, float) and not isinstance(val, np.floating):
        return val if math.isfinite(val) else None

    if isinstance(val, decimal.Decimal):
        if not val.is_finite():
            return None
        fv = float(val)
        return fv if math.isfinite(fv) else None

    if isinstance(val, np.bool_):
        return bool(val)

    if isinstance(val, np.integer):
        return int(val)

    if isinstance(val, np.floating):
        fv = float(val)
        return fv if math.isfinite(fv) else None

    if isinstance(val, np.ndarray):
        return [sanitize_json_value(item) for item in val.tolist()]

    tname = type(val).__name__
    if tname in ("NAType", "NaTType"):
        return None

    if isinstance(val, datetime | date | dt_time):
        return val.isoformat()

    if isinstance(val, Path | uuid.UUID):
        return str(val)

    if isinstance(val, bytes | bytearray | memoryview):
        return bytes(val).decode("utf-8", errors="replace")

    if isinstance(val, BaseModel):
        return sanitize_json_value(val.model_dump())

    if isinstance(val, Mapping):
        return {str(k): sanitize_json_value(v) for k, v in val.items()}

    if isinstance(val, list | tuple | set | frozenset):
        return [sanitize_json_value(item) for item in val]

    return str(val)


def safe_json_dumps(
    obj: Any,
    *,
    indent: int | None = None,
    sort_keys: bool = False,
) -> str:
    """全项目统一安全 JSON 序列化出口：先递归清洗类型，再以 allow_nan=False 严格编码。"""
    cleaned = sanitize_json_value(obj)
    return json.dumps(
        cleaned,
        ensure_ascii=False,
        allow_nan=False,
        indent=indent,
        sort_keys=sort_keys,
    )


class RunMount(BaseModel):
    """实验轮次挂载契约（支持单/多文件与文件夹混合路径输入及部分成功状态）。"""

    model_config = ConfigDict(frozen=True)

    run_id: str
    experiment_id: str
    name: str = ""
    arm: ArmType = "SINGLE"
    repetition: int = Field(default=1, ge=1)
    scenario: str = ""
    input_paths: list[str] = Field(default_factory=list)
    status: RunStatus = "READY"
    source_types: list[str] = Field(default_factory=lambda: ["L1_SRS"])


class ScopeFilter(BaseModel):
    """统一分析过滤范围（支持小区、UE、连接段、资源、RB 区间、左闭右开时间窗与单主体拼接）。"""

    model_config = ConfigDict(frozen=True)

    cell_keys: list[str] | None = None
    logic_cell_ids: list[int] | None = None
    crntis: list[int] | None = None
    segment_ids: list[str] | None = None
    resource_ids: list[int] | None = None
    rb_range: tuple[int, int] | None = None
    domain_id: str | None = None
    slot_range: tuple[int, int] | None = None
    record_ids: list[int] | None = None
    stitch_across_crnti: bool = False


class BudgetConfig(BaseModel):
    """Agent 运行预算约束。"""

    model_config = ConfigDict(frozen=True)

    max_steps: int = 8
    max_seconds: int = 180
    max_model_calls: int = 12


class AnalysisContext(BaseModel):
    """1. 固定请求与挂载范围（进入图后不可变）。"""

    model_config = ConfigDict(frozen=True)

    analysis_id: str
    question: str
    runs: list[RunMount]
    scope: ScopeFilter = Field(default_factory=ScopeFilter)
    primary_grain: GrainType = "record"
    matched_playbook_id: str | None = None
    execution_mode: Literal["PLAYBOOK", "EXPLORATORY"] = "EXPLORATORY"
    analysis_depth: AnalysisDepth = "OBSERVE"
    subject_assertion: str | None = None
    budget: BudgetConfig = Field(default_factory=BudgetConfig)


class ColumnProfileEntry(BaseModel):
    """单列或列族全量扫描可用性画像条目。"""

    model_config = ConfigDict(frozen=True)

    col_index: int
    raw_name: str
    normalized_name: str
    tlv_segment: str
    storage_target: StorageTarget
    status: ColumnStatus
    non_null_count: int
    total_rows: int
    data_level: str = "unknown"
    candidate_data_level: str | None = None
    unit: str = "raw"


class WaveformFeatures(BaseModel):
    """6 维正交波形形态特征（图形数据化）。"""

    model_config = ConfigDict(frozen=True)

    # 1. 整体水平维
    mean: float | None = None
    linear_power_mean_dbm: float | None = None
    median: float | None = None
    std: float | None = None
    min_val: float | None = None
    max_val: float | None = None

    # 2. 尖峰毛刺维
    p05: float | None = None
    p25: float | None = None
    p75: float | None = None
    p90: float | None = None
    p95: float | None = None
    p99: float | None = None
    spike_count: int = 0
    spike_ratio: float = 0.0

    # 3. 趋势漂移维
    slope_per_sec: float | None = None
    r_squared: float | None = None

    # 4. 振荡锯齿维
    mean_abs_diff: float | None = None
    high_jump_ratio: float = 0.0
    sign_flip_ratio: float = 0.0

    # 5. 上下分层维
    iqr: float | None = None
    bimodality_coeff: float | None = None

    # 6. 连续与通断维
    sample_count: int = 0
    missing_gap_ratio: float = 0.0
    flow_break_cnt: int = 0
    state_flip_cnt: int = 0


class ToolArtifact(BaseModel):
    """2. 不可变工具产物（散点/大表“一拆为三”绑定同一 artifact_id，含双层指纹与入口强清洗）。"""

    model_config = ConfigDict(frozen=True)

    artifact_id: str
    tool_name: str
    evidence_type: str
    grain: str
    coverage_status: CoverageStatus
    query_fingerprint: str
    semantic_fingerprint: str = ""
    parquet_path: str | None = None
    chart_html_path: str | None = None
    sha256: str
    row_count: int
    summary_dict: dict[str, Any]
    sample_rows: list[dict[str, Any]] = Field(default_factory=list)
    units: dict[str, str] = Field(default_factory=dict)
    limitations: list[str] = Field(default_factory=list)
    created_at: str = Field(default_factory=utc_now_iso)

    @model_validator(mode="before")
    @classmethod
    def _ensure_semantic_fp(cls, data: Any) -> Any:
        if isinstance(data, dict) and not data.get("semantic_fingerprint"):
            data = dict(data)
            data["semantic_fingerprint"] = str(data.get("query_fingerprint", ""))
        return data

    @field_validator("summary_dict", mode="before")
    @classmethod
    def _clean_summary_dict(cls, v: Any) -> dict[str, Any]:
        cleaned = sanitize_json_value(v)
        return cleaned if isinstance(cleaned, dict) else {"value": cleaned}

    @field_validator("sample_rows", mode="before")
    @classmethod
    def _clean_sample_rows(cls, v: Any) -> list[dict[str, Any]]:
        if v is None:
            return []
        cleaned = sanitize_json_value(v)
        if not isinstance(cleaned, list):
            return []
        return [item for item in cleaned if isinstance(item, dict)]


class GoalItem(BaseModel):
    """诊断目标账本条目。"""

    goal_id: str
    description: str
    required_evidence_types: list[str] = Field(default_factory=list)
    status: GoalStatus = "PENDING"
    supporting_artifact_ids: list[str] = Field(default_factory=list)
    boundary_reason: str | None = None


class VerifiedClaim(BaseModel):
    """强绑定 artifact_id 的已核验断言。"""

    model_config = ConfigDict(frozen=True)

    claim_id: str
    evidence_kind: EvidenceKind
    artifact_ids: list[str]
    statement: str
    drill_level: str | None = None
    metrics: dict[str, float | int | str | None] = Field(default_factory=dict)
    units: dict[str, str] = Field(default_factory=dict)

    @field_validator("metrics", mode="before")
    @classmethod
    def _clean_metrics(cls, v: Any) -> dict[str, float | int | str | None]:
        cleaned = sanitize_json_value(v)
        return cleaned if isinstance(cleaned, dict) else {}


class FinalReport(BaseModel):
    """4. 结构化最终输出（程序核验 + Jinja2 渲染）。"""

    model_config = ConfigDict(frozen=True)

    analysis_id: str
    output_mode: OutputMode
    stop_reason: str
    direct_answer: str | None = None
    verified_claims: list[VerifiedClaim] = Field(default_factory=list)
    boundary_and_gaps: list[str] = Field(default_factory=list)
    code_handoff_payload: dict[str, Any] | None = None
    suggested_expert_actions: list[str] = Field(default_factory=list)
    rendered_markdown: str = ""

    @field_validator("code_handoff_payload", mode="before")
    @classmethod
    def _clean_handoff(cls, v: Any) -> dict[str, Any] | None:
        if v is None:
            return None
        cleaned = sanitize_json_value(v)
        return cleaned if isinstance(cleaned, dict) else {"payload": cleaned}


class AgentState(TypedDict):
    """3. LangGraph 主图状态定义。"""

    context: AnalysisContext
    goals: list[GoalItem]
    artifacts: list[ToolArtifact]
    messages: list[Any]
    step_count: int
    rejected_count: int
    stop_reason: str | None
    is_frozen: bool
    needs_code_handoff: bool
    final_report: FinalReport | None
