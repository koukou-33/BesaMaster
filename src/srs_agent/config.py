"""Pydantic Settings 全局配置加载模块（兼容 Analysis-Helper LLM_* 环境变量与分节点模型覆盖）。"""

from __future__ import annotations

from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


def _default_project_root() -> Path:
    return Path(__file__).resolve().parents[2]


class Settings(BaseSettings):
    """5G NR SRS 诊断系统全局配置（支持 .env 与环境变量覆盖）。"""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    workspace_dir: Path = Field(
        default_factory=lambda: _default_project_root() / "workspace_storage",
        validation_alias="SRS_WORKSPACE_DIR",
    )
    duckdb_temp_dir: Path = Field(
        default_factory=lambda: _default_project_root() / "workspace_storage" / "tmp",
        validation_alias="SRS_DUCKDB_TEMP_DIR",
    )
    knowledge_dir: Path = Field(
        default_factory=lambda: _default_project_root() / "knowledge_assets",
        validation_alias="SRS_KNOWLEDGE_DIR",
    )

    # 无线空口与连接段切分参数（30kHz 下 2,000 slots/s；默认 3 分钟 = 360,000 slots 判定新连接段）
    scs_khz: int = Field(default=30, validation_alias="SRS_SCS_KHZ")
    segment_max_gap_slots: int = Field(
        default=360_000,
        validation_alias="SRS_SEGMENT_MAX_GAP_SLOTS",
    )
    chart_line_break_slots: int = Field(
        default=4_000,
        validation_alias="SRS_CHART_LINE_BREAK_SLOTS",
    )
    chart_warn_points: int = Field(
        default=500_000,
        validation_alias="SRS_CHART_WARN_POINTS",
    )

    # DuckDB 资源护栏
    duckdb_memory_limit: str = Field(
        default="2GB",
        validation_alias="SRS_DUCKDB_MEMORY_LIMIT",
    )
    duckdb_threads: int = Field(
        default=4,
        validation_alias="SRS_DUCKDB_THREADS",
    )

    # 内部 OpenAI 兼容模型配置（兼容 Analysis-Helper 的单 LLM_MODEL 配置及分节点覆盖）
    llm_provider: str = Field(default="openai_compatible", validation_alias="LLM_PROVIDER")
    llm_base_url: str = Field(default="", validation_alias="LLM_BASE_URL")
    llm_api_key: str = Field(default="", validation_alias="LLM_API_KEY")
    llm_model: str = Field(default="", validation_alias="LLM_MODEL")
    llm_model_planner: str = Field(default="", validation_alias="LLM_MODEL_PLANNER")
    llm_model_analyzer: str = Field(default="", validation_alias="LLM_MODEL_ANALYZER")
    llm_model_synthesizer: str = Field(default="", validation_alias="LLM_MODEL_SYNTHESIZER")
    llm_enable_vision: bool = Field(default=False, validation_alias="LLM_ENABLE_VISION")
    llm_vision_model: str = Field(default="", validation_alias="LLM_VISION_MODEL")
    llm_timeout_seconds: float = Field(default=60.0, validation_alias="LLM_TIMEOUT_SECONDS")
    llm_max_retries: int = Field(default=2, validation_alias="LLM_MAX_RETRIES")
    llm_prefer_native_tools: bool = Field(
        default=True, validation_alias="LLM_PREFER_NATIVE_TOOLS"
    )
    llm_reasoning_effort: str = Field(default="", validation_alias="LLM_REASONING_EFFORT")

    # Agent 预算配置
    max_steps: int = Field(default=8, validation_alias="SRS_MAX_STEPS")
    max_seconds: int = Field(default=180, validation_alias="SRS_MAX_SECONDS")
    max_model_calls: int = Field(default=12, validation_alias="SRS_MAX_MODEL_CALLS")

    def resolved_workspace_dir(self) -> Path:
        path = self.workspace_dir.expanduser().resolve()
        path.mkdir(parents=True, exist_ok=True)
        return path

    def resolved_duckdb_temp_dir(self) -> Path:
        path = self.duckdb_temp_dir.expanduser().resolve()
        path.mkdir(parents=True, exist_ok=True)
        return path

    def resolved_knowledge_dir(self) -> Path:
        return self.knowledge_dir.expanduser().resolve()

    def model_for_role(self, role: str) -> str:
        """按节点角色获取模型名，未单独配置时自动回退至通用 LLM_MODEL。"""
        role_map = {
            "planner": self.llm_model_planner,
            "analyzer": self.llm_model_analyzer,
            "synthesizer": self.llm_model_synthesizer,
            "vision": self.llm_vision_model,
        }
        chosen = role_map.get(role, "").strip()
        return chosen or self.llm_model.strip()

    @property
    def has_live_llm_config(self) -> bool:
        return bool(self.llm_base_url.strip() and self.model_for_role("analyzer"))


def get_settings(
    workspace_dir: Path | str | None = None,
    knowledge_dir: Path | str | None = None,
) -> Settings:
    """加载配置，支持命令行显式覆盖工作区或知识库路径。"""
    overrides: dict[str, object] = {}
    if workspace_dir is not None:
        ws = Path(workspace_dir)
        overrides["SRS_WORKSPACE_DIR"] = ws
        overrides["SRS_DUCKDB_TEMP_DIR"] = ws / "tmp"
    if knowledge_dir is not None:
        overrides["SRS_KNOWLEDGE_DIR"] = Path(knowledge_dir)
    return Settings(**overrides)
