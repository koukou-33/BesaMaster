"""Local configuration compatible with Analysis-Helper's LLM_* settings."""

from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class WorkspaceSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore", frozen=True
    )

    srs_workspace_dir: Path = Path("workspace_storage")


class Settings(WorkspaceSettings):
    llm_provider: Literal["", "openai_compatible", "local_openai"] = ""
    llm_base_url: str = ""
    llm_model: str = ""
    llm_api_key: SecretStr = Field(default=SecretStr(""), exclude=True)
    llm_timeout_seconds: float = Field(default=60, gt=0, le=600, allow_inf_nan=False)
    llm_max_retries: int = Field(default=2, ge=0, le=5)
    llm_call_budget_seconds: float = Field(default=180, gt=0, le=600, allow_inf_nan=False)
    llm_capability_profile: Literal["", "bigmodel_glm53flash"] = ""
    llm_reasoning_effort: Literal["", "low", "high", "max"] = ""
    llm_output_token_parameter: Literal["", "max_tokens", "max_completion_tokens"] = ""
    llm_plan_output_tokens: int = Field(default=0, ge=0, le=131072)

    @model_validator(mode="after")
    def validate_model_options(self):
        if self.llm_base_url:
            url = urlsplit(self.llm_base_url)
            if (
                url.scheme not in {"http", "https"}
                or not url.hostname
                or url.username
                or url.password
                or url.query
                or url.fragment
            ):
                raise ValueError("Invalid model endpoint")
        if self.llm_plan_output_tokens and not self.llm_output_token_parameter:
            raise ValueError("An output token parameter is required")
        if self.llm_reasoning_effort and not self.llm_capability_profile:
            raise ValueError("Reasoning requires an explicit capability profile")
        if self.llm_capability_profile and (
            self.llm_provider != "openai_compatible"
            or self.llm_base_url.rstrip("/") != "https://open.bigmodel.cn/api/paas/v4"
            or self.llm_model != "glm-5.3-flash"
            or self.llm_output_token_parameter != "max_tokens"
            or not self.llm_reasoning_effort
        ):
            raise ValueError("Capability profile does not match configured endpoint")
        return self

    def require_model(self) -> None:
        if not (self.llm_provider and self.llm_base_url and self.llm_model):
            raise ValueError("Model service is not configured")
        if self.llm_provider == "openai_compatible" and not self.llm_api_key.get_secret_value():
            raise ValueError("Model API key is required")
