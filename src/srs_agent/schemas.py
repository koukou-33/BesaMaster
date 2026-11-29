"""四套核心数据契约定义（Pydantic v2）：AnalysisContext / ToolArtifact / AgentState / FinalReport。"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, Literal, TypedDict

from pydantic import BaseModel, ConfigDict, Field

ArmType = Literal["A", "B", "SINGLE", "BATCH"]
GrainType = Literal[
    "record",
    "resource",
    "segment",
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


def utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


class RunMount(BaseModel):
    """实验轮次挂载契约。"""

    model_config = ConfigDict(frozen=True)

    run_id: str
    experiment_id: str
    name: str = ""
    arm: ArmType = "SINGLE"
    repetition: int = Field(default=1, ge=1)
    scenario: str = ""
    source_types: list[str] = Field(default_factory=lambda: ["L1_SRS"])


class ScopeFilter(BaseModel):
    """统一分析过滤范围（支持小区、UE、连接段、资源、左闭右开时间窗与精确记录集）。"""

    model_config = ConfigDict(frozen=True)

    cell_keys: list[str] | None = None
    logic_cell_ids: list[int] | None = None
    crntis: list[int] | None = None
    segment_ids: list[str] | None = None
    resource_ids: list[int] | None = None
    domain_id: str | None = None
    slot_range: tuple[int, int] | None = None
    record_ids: list[int] | None = None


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
    """折线 6 维正交波形形态特征。"""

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
    """2. 不可变工具产物（折线/大表“一拆为三”绑定同一 artifact_id）。"""

    model_config = ConfigDict(frozen=True)

    artifact_id: str
    tool_name: str
    evidence_type: str
    grain: str
    coverage_status: CoverageStatus
    query_fingerprint: str
    parquet_path: str | None = None
    chart_html_path: str | None = None
    sha256: str
    row_count: int
    summary_dict: dict[str, Any]
    sample_rows: list[dict[str, Any]] = Field(default_factory=list)
    units: dict[str, str] = Field(default_factory=dict)
    limitations: list[str] = Field(default_factory=list)
    created_at: str = Field(default_factory=utc_now_iso)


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
    metrics: dict[str, float | int | str | None] = Field(default_factory=dict)
    units: dict[str, str] = Field(default_factory=dict)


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
