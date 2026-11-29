"""Pydantic Settings 全局配置加载模块。"""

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

    # Agent 预算配置（Phase 2+ 共用）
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
