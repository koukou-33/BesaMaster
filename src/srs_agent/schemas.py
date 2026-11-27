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


class Run(Contract):
    run_id: str = Field(min_length=1, max_length=128)
    experiment_id: str = Field(min_length=1, max_length=128)
    arm: Literal["A", "B", "SINGLE", "BATCH"] = "SINGLE"
    repetition: int = Field(default=1, ge=1)


class SourceManifest(Contract):
    source_type: Literal["L1_SRS"] = "L1_SRS"
    storage_version: Literal["srs-source.v1"] = "srs-source.v1"
    parser_version: Literal["srs-csv.v1"] = "srs-csv.v1"
    file_id: str
    profile: CsvProfile
    stored_positions: list[int]
    data_sha256: str
    blocks_sha256: str


class IngestResult(Contract):
    run: Run
    file_id: str
    record_count: int
    reused_source: bool
    reused_mount: bool
    source_sha256: str


class QueryScope(Contract):
    run_id: str
    metric: str = Field(min_length=1)
    cell: str | None = None
    crnti: str | None = None
    file_id: str | None = None
    domain_id: str | None = None
    start_slot: int | None = Field(default=None, ge=0)
    end_slot: int | None = Field(default=None, ge=0)
