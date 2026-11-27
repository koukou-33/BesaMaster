"""Model-controlled fields cannot select workspaces, runs, paths or arbitrary code."""

from typing import Literal

from pydantic import Field, model_validator

from srs_agent.schemas import Contract


class AskRequest(Contract):
    question: str = Field(min_length=1, max_length=4000)
    run_id: str | None = None
    runs_a: list[str] = Field(default_factory=list, max_length=10)
    runs_b: list[str] = Field(default_factory=list, max_length=10)
    cell: str | None = None
    crnti: str | None = None
    file_id: str | None = None
    domain_id: str | None = None
    start_slot: int | None = Field(default=None, ge=0)
    end_slot: int | None = Field(default=None, ge=0)
    budget_seconds: float = Field(default=180, ge=1, le=600, allow_inf_nan=False)

    @model_validator(mode="after")
    def validate_scope(self):
        if bool(self.run_id) == bool(self.runs_a or self.runs_b):
            raise ValueError("Choose one run or both A/B run lists")
        if not self.run_id and (not self.runs_a or not self.runs_b):
            raise ValueError("A/B requires both run lists")
        if not self.run_id and any(
            v is not None for v in (self.file_id, self.domain_id, self.start_slot, self.end_slot)
        ):
            raise ValueError("A/B supports cell/UE scope only")
        if (self.start_slot is not None or self.end_slot is not None) and not self.domain_id:
            raise ValueError("Slot filters require a domain")
        if (
            self.start_slot is not None
            and self.end_slot is not None
            and self.start_slot >= self.end_slot
        ):
            raise ValueError("Slot interval must be nonempty")
        return self


class Action(Contract):
    tool: Literal["query", "nonzero", "compare", "changes", "coupling", "chart"]
    metric: str = Field(min_length=1, max_length=512)
    metric_y: str | None = Field(default=None, max_length=512)
    third_metric: str | None = Field(default=None, max_length=512)
    stratify_metric: str | None = Field(default=None, max_length=512)
    window: int = Field(default=5, ge=2, le=1000)
    min_delta: float = Field(default=1.0, gt=0, allow_inf_nan=False)
    max_gap_slots: int = Field(default=1, ge=1, le=20480)
    max_lag_slots: int = Field(default=4, ge=0, le=20)
    min_pairs: int = Field(default=5, ge=3, le=10000)
    bin_width: float = Field(default=5.0, gt=0, allow_inf_nan=False)
    min_samples: int = Field(default=5, ge=2)

    @model_validator(mode="after")
    def validate_metrics(self):
        if self.tool == "coupling" and (not self.metric_y or self.metric == self.metric_y):
            raise ValueError("Coupling requires distinct X and Y metrics")
        if self.third_metric and self.third_metric in (self.metric, self.metric_y):
            raise ValueError("Third metric must be distinct")
        for field, allowed in (
            ("metric_y", "coupling"),
            ("third_metric", "coupling"),
            ("stratify_metric", "compare"),
        ):
            if getattr(self, field) is not None and self.tool != allowed:
                raise ValueError("Metric argument does not apply to this tool")
        return self


class Plan(Contract):
    actions: list[Action] = Field(default_factory=list, max_length=4)
    needs_expert: list[str] = Field(default_factory=list, max_length=8)

    @model_validator(mode="after")
    def not_empty(self):
        if not self.actions and not self.needs_expert:
            raise ValueError("A plan must contain actions or a missing-information explanation")
        if any(len(value) > 500 for value in self.needs_expert):
            raise ValueError("Expert notes too long")
        return self
