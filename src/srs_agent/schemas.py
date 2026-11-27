"""Input-stage contracts. Raw coordinates are retained before any future ETL."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class Contract(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class ColumnProfile(Contract):
    name: str
    position: int = Field(ge=1)
    selected: bool
    selected_position: int = Field(ge=1)
    nonempty_count: int = Field(ge=0)
    status: Literal["AVAILABLE", "PARTIAL_NULL", "ALL_NULL", "NO_RECORDS"]


class TimeProfile(Contract):
    scs_khz: Literal[30] = 30
    scs_source: Literal["default", "explicit"]
    invalid_records: int = 0
    file_order_backward_steps: int = 0
    within_cell_backward_steps: int = 0
    within_cell_duplicate_slots: int = 0
    alignment_status: Literal["local_only", "ambiguous", "invalid"] = "local_only"


class CsvProfile(Contract):
    schema_version: Literal["csv-profile.v1"] = "csv-profile.v1"
    source_name: str
    source_sha256: str
    byte_size: int
    encoding: str
    record_count: int
    raw_column_count: int
    selected_column_count: int
    duplicate_name_count: int
    raw_all_empty_columns: int
    selected_all_empty_columns: int
    crnti_empty_records: int
    flow_affected_blocks: int
    contiguous_tti_blocks: int
    flow_status: Literal["not_observed", "observed", "no_records"]
    coverage_status: Literal["complete", "partial", "unknown"]
    coverage_basis: str
    cells: dict[str, int]
    time: TimeProfile
    columns: list[ColumnProfile]
    limitations: list[str]
