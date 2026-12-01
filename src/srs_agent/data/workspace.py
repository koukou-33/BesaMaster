"""Workspace 元数据管理（SQLite 平滑迁移 + PARTIAL_READY 状态）与分源隔离安全视图（DuckDB 短生命周期连接）。"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb

from srs_agent.config import Settings, get_settings
from srs_agent.schemas import (
    AlignStatus,
    ArmType,
    RunMount,
    RunStatus,
    ScopeFilter,
    safe_json_dumps,
    utc_now_iso,
)

RECORD_ID_FILE_MULTIPLIER = 1_000_000_000  # 保证 < 2^53 (JS Number.MAX_SAFE_INTEGER) 且可 O(1) 反解文件与行号


def encode_record_id(file_seq: int, file_row_id: int) -> int:
    return int(file_seq) * RECORD_ID_FILE_MULTIPLIER + int(file_row_id)


def decode_record_id(record_id: int) -> tuple[int, int]:
    file_seq = int(record_id) // RECORD_ID_FILE_MULTIPLIER
    file_row_id = int(record_id) % RECORD_ID_FILE_MULTIPLIER
    return file_seq, file_row_id


@dataclass(frozen=True)
class SourceFileRecord:
    file_id: str
    file_seq: int
    run_id: str
    source_type: str
    format_version: str
    original_name: str
    sha256: str
    byte_size: int
    total_rows: int
    valid_rows: int
    flow_dropped_rows: int
    short_row_cnt: int
    extra_col_row_cnt: int
    rejected_row_cnt: int
    align_status: AlignStatus
    column_profile_json: str
    main_parquet_path: str
    arrays_parquet_path: str | None
    coverage_parquet_path: str
    rejects_parquet_path: str | None
    source_aliases_json: str
    created_at: str


@dataclass(frozen=True)
class FailedFileRecord:
    run_id: str
    input_path: str
    error_reason: str
    created_at: str


class Workspace:
    """管理本地 SQLite 元数据与 DuckDB 只读安全视图（严格短生命周期释放 Windows 文件句柄）。"""

    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()
        self.root: Path = self.settings.resolved_workspace_dir()
        self.temp_dir: Path = self.settings.resolved_duckdb_temp_dir()
        self.parquet_dir: Path = self.root / "parquet"
        self.artifacts_dir: Path = self.root / "artifacts"
        self.logs_dir: Path = self.root / "logs"
        self.sqlite_path: Path = self.root / "metadata.sqlite3"

        for d in (self.parquet_dir, self.artifacts_dir, self.logs_dir, self.temp_dir):
            d.mkdir(parents=True, exist_ok=True)
        self._init_sqlite()

    @contextmanager
    def _sqlite_conn(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(str(self.sqlite_path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA foreign_keys = ON;")
            conn.execute("PRAGMA journal_mode = WAL;")
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_sqlite(self) -> None:
        with self._sqlite_conn() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS runs (
                    run_id TEXT PRIMARY KEY,
                    experiment_id TEXT NOT NULL,
                    name TEXT NOT NULL DEFAULT '',
                    arm TEXT NOT NULL CHECK (arm IN ('A', 'B', 'SINGLE', 'BATCH')),
                    repetition INTEGER NOT NULL DEFAULT 1,
                    scenario TEXT NOT NULL DEFAULT '',
                    input_paths_json TEXT NOT NULL DEFAULT '[]',
                    status TEXT NOT NULL DEFAULT 'READY' CHECK (status IN ('READY', 'PARTIAL_READY', 'FAILED')),
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS source_files (
                    file_id TEXT PRIMARY KEY,
                    file_seq INTEGER NOT NULL UNIQUE,
                    run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
                    source_type TEXT NOT NULL,
                    format_version TEXT NOT NULL,
                    original_name TEXT NOT NULL,
                    sha256 TEXT NOT NULL,
                    byte_size INTEGER NOT NULL,
                    total_rows INTEGER NOT NULL DEFAULT 0,
                    valid_rows INTEGER NOT NULL DEFAULT 0,
                    flow_dropped_rows INTEGER NOT NULL DEFAULT 0,
                    short_row_cnt INTEGER NOT NULL DEFAULT 0,
                    extra_col_row_cnt INTEGER NOT NULL DEFAULT 0,
                    rejected_row_cnt INTEGER NOT NULL DEFAULT 0,
                    align_status TEXT NOT NULL,
                    column_profile_json TEXT NOT NULL,
                    main_parquet_path TEXT NOT NULL,
                    arrays_parquet_path TEXT,
                    coverage_parquet_path TEXT NOT NULL,
                    rejects_parquet_path TEXT,
                    source_aliases_json TEXT NOT NULL DEFAULT '[]',
                    created_at TEXT NOT NULL,
                    UNIQUE (run_id, sha256)
                );

                CREATE TABLE IF NOT EXISTS failed_source_files (
                    failure_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
                    input_path TEXT NOT NULL,
                    error_reason TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS artifacts (
                    artifact_id TEXT PRIMARY KEY,
                    tool_name TEXT NOT NULL,
                    evidence_type TEXT NOT NULL,
                    grain TEXT NOT NULL,
                    coverage_status TEXT NOT NULL,
                    query_fingerprint TEXT NOT NULL,
                    semantic_fingerprint TEXT NOT NULL DEFAULT '',
                    parquet_path TEXT,
                    chart_html_path TEXT,
                    artifact_json_path TEXT NOT NULL,
                    sha256 TEXT NOT NULL,
                    row_count INTEGER NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_artifacts_fp ON artifacts(query_fingerprint);
                """
            )
            # 幂等向前兼容迁移（自动为已有旧库补充 v4.7 / v5.1 新列）
            art_cols = {r["name"] for r in conn.execute("PRAGMA table_info(artifacts)").fetchall()}
            if "semantic_fingerprint" not in art_cols:
                conn.execute(
                    "ALTER TABLE artifacts ADD COLUMN semantic_fingerprint TEXT NOT NULL DEFAULT ''"
                )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_artifacts_sem_fp ON artifacts(semantic_fingerprint);"
            )
            run_cols = {r["name"] for r in conn.execute("PRAGMA table_info(runs)").fetchall()}
            if "input_paths_json" not in run_cols:
                conn.execute("ALTER TABLE runs ADD COLUMN input_paths_json TEXT NOT NULL DEFAULT '[]'")
            if "status" not in run_cols:
                conn.execute("ALTER TABLE runs ADD COLUMN status TEXT NOT NULL DEFAULT 'READY'")

            sf_cols = {r["name"] for r in conn.execute("PRAGMA table_info(source_files)").fetchall()}
            for col_def in (
                ("short_row_cnt", "INTEGER NOT NULL DEFAULT 0"),
                ("extra_col_row_cnt", "INTEGER NOT NULL DEFAULT 0"),
                ("rejected_row_cnt", "INTEGER NOT NULL DEFAULT 0"),
                ("rejects_parquet_path", "TEXT"),
                ("source_aliases_json", "TEXT NOT NULL DEFAULT '[]'"),
            ):
                if col_def[0] not in sf_cols:
                    conn.execute(f"ALTER TABLE source_files ADD COLUMN {col_def[0]} {col_def[1]}")

    def ensure_run(self, mount: RunMount) -> RunMount:
        """注册或校验已有 run，合并更新混合 input_paths，拒绝篡改同一 run_id 的实验组属性。"""
        with self._sqlite_conn() as conn:
            row = conn.execute(
                "SELECT * FROM runs WHERE run_id = ?", (mount.run_id,)
            ).fetchone()
            if row is not None:
                if (
                    row["experiment_id"] != mount.experiment_id
                    or row["arm"] != mount.arm
                    or int(row["repetition"]) != mount.repetition
                ):
                    raise ValueError(
                        f"Run '{mount.run_id}' already exists with "
                        f"(experiment={row['experiment_id']}, arm={row['arm']}, "
                        f"repetition={row['repetition']}); refusing conflicting mount."
                    )
                prev_paths: list[str] = json.loads(row["input_paths_json"] or "[]")
                merged_paths = list(dict.fromkeys(prev_paths + list(mount.input_paths)))
                if merged_paths != prev_paths:
                    conn.execute(
                        "UPDATE runs SET input_paths_json = ? WHERE run_id = ?",
                        (safe_json_dumps(merged_paths), mount.run_id),
                    )
                return RunMount(
                    run_id=row["run_id"],
                    experiment_id=row["experiment_id"],
                    name=row["name"],
                    arm=row["arm"],
                    repetition=int(row["repetition"]),
                    scenario=row["scenario"],
                    input_paths=merged_paths,
                    status=row["status"],
                )
            conn.execute(
                """
                INSERT INTO runs (
                    run_id, experiment_id, name, arm, repetition, scenario,
                    input_paths_json, status, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    mount.run_id,
                    mount.experiment_id,
                    mount.name or mount.run_id,
                    mount.arm,
                    mount.repetition,
                    mount.scenario,
                    safe_json_dumps(list(mount.input_paths)),
                    mount.status,
                    utc_now_iso(),
                ),
            )
        return mount

    def update_run_status(self, run_id: str, status: RunStatus) -> None:
        with self._sqlite_conn() as conn:
            conn.execute(
                "UPDATE runs SET status = ? WHERE run_id = ?",
                (status, run_id),
            )

    def record_failed_file(self, run_id: str, input_path: str, error_reason: str) -> None:
        with self._sqlite_conn() as conn:
            conn.execute(
                """
                INSERT INTO failed_source_files (run_id, input_path, error_reason, created_at)
                VALUES (?, ?, ?, ?)
                """,
                (run_id, input_path, error_reason, utc_now_iso()),
            )
        self.refresh_run_status(run_id)

    def list_failed_files(self, run_ids: list[str] | None = None) -> list[FailedFileRecord]:
        with self._sqlite_conn() as conn:
            if run_ids:
                ph = ",".join("?" for _ in run_ids)
                rows = conn.execute(
                    f"SELECT * FROM failed_source_files WHERE run_id IN ({ph}) ORDER BY failure_id",
                    tuple(run_ids),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM failed_source_files ORDER BY failure_id"
                ).fetchall()
        return [
            FailedFileRecord(
                run_id=r["run_id"],
                input_path=r["input_path"],
                error_reason=r["error_reason"],
                created_at=r["created_at"],
            )
            for r in rows
        ]

    def refresh_run_status(self, run_id: str) -> RunStatus:
        """根据当前 run 下健康入库文件数与隔离失败文件数自动计算 READY / PARTIAL_READY / FAILED。"""
        ok_files = self.list_source_files(run_ids=[run_id])
        bad_files = self.list_failed_files(run_ids=[run_id])
        if ok_files and not bad_files:
            st: RunStatus = "READY"
        elif ok_files and bad_files:
            st = "PARTIAL_READY"
        elif bad_files and not ok_files:
            st = "FAILED"
        else:
            st = "READY"
        self.update_run_status(run_id, st)
        return st

    def allocate_next_file_seq(self) -> int:
        with self._sqlite_conn() as conn:
            row = conn.execute(
                "SELECT COALESCE(MAX(file_seq), 0) AS max_seq FROM source_files"
            ).fetchone()
            return int(row["max_seq"]) + 1

    def find_existing_file(self, run_id: str, sha256: str) -> SourceFileRecord | None:
        with self._sqlite_conn() as conn:
            row = conn.execute(
                "SELECT * FROM source_files WHERE run_id = ? AND sha256 = ?",
                (run_id, sha256),
            ).fetchone()
            return self._row_to_source_file(row) if row else None

    def append_file_aliases(self, file_id: str, new_aliases: list[str]) -> None:
        if not new_aliases:
            return
        with self._sqlite_conn() as conn:
            row = conn.execute(
                "SELECT source_aliases_json FROM source_files WHERE file_id = ?",
                (file_id,),
            ).fetchone()
            if row is None:
                return
            prev: list[str] = json.loads(row["source_aliases_json"] or "[]")
            merged = list(dict.fromkeys(prev + new_aliases))
            if merged != prev:
                conn.execute(
                    "UPDATE source_files SET source_aliases_json = ? WHERE file_id = ?",
                    (safe_json_dumps(merged), file_id),
                )

    def get_file_by_seq(self, file_seq: int) -> SourceFileRecord | None:
        with self._sqlite_conn() as conn:
            row = conn.execute(
                "SELECT * FROM source_files WHERE file_seq = ?",
                (file_seq,),
            ).fetchone()
            return self._row_to_source_file(row) if row else None

    def get_file_by_id(self, file_id: str) -> SourceFileRecord | None:
        with self._sqlite_conn() as conn:
            row = conn.execute(
                "SELECT * FROM source_files WHERE file_id = ?",
                (file_id,),
            ).fetchone()
            return self._row_to_source_file(row) if row else None

    def register_source_file(self, rec: SourceFileRecord) -> None:
        with self._sqlite_conn() as conn:
            conn.execute(
                """
                INSERT INTO source_files (
                    file_id, file_seq, run_id, source_type, format_version,
                    original_name, sha256, byte_size, total_rows, valid_rows,
                    flow_dropped_rows, short_row_cnt, extra_col_row_cnt, rejected_row_cnt,
                    align_status, column_profile_json,
                    main_parquet_path, arrays_parquet_path, coverage_parquet_path,
                    rejects_parquet_path, source_aliases_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    rec.file_id,
                    rec.file_seq,
                    rec.run_id,
                    rec.source_type,
                    rec.format_version,
                    rec.original_name,
                    rec.sha256,
                    rec.byte_size,
                    rec.total_rows,
                    rec.valid_rows,
                    rec.flow_dropped_rows,
                    rec.short_row_cnt,
                    rec.extra_col_row_cnt,
                    rec.rejected_row_cnt,
                    rec.align_status,
                    rec.column_profile_json,
                    rec.main_parquet_path,
                    rec.arrays_parquet_path,
                    rec.coverage_parquet_path,
                    rec.rejects_parquet_path,
                    rec.source_aliases_json,
                    rec.created_at,
                ),
            )
        self.refresh_run_status(rec.run_id)

    def update_file_alignment(self, file_id: str, align_status: AlignStatus) -> None:
        with self._sqlite_conn() as conn:
            conn.execute(
                "UPDATE source_files SET align_status = ? WHERE file_id = ?",
                (align_status, file_id),
            )

    def list_runs(self, run_ids: list[str] | None = None) -> list[RunMount]:
        with self._sqlite_conn() as conn:
            if run_ids:
                placeholders = ",".join("?" for _ in run_ids)
                rows = conn.execute(
                    f"SELECT * FROM runs WHERE run_id IN ({placeholders}) ORDER BY created_at, run_id",
                    tuple(run_ids),
                ).fetchall()
            else:
                rows = conn.execute("SELECT * FROM runs ORDER BY created_at, run_id").fetchall()
        mounts: list[RunMount] = []
        for r in rows:
            files = self.list_source_files([r["run_id"]])
            stypes = sorted({f.source_type for f in files}) or ["L1_SRS"]
            in_paths: list[str] = json.loads(r["input_paths_json"] or "[]")
            mounts.append(
                RunMount(
                    run_id=r["run_id"],
                    experiment_id=r["experiment_id"],
                    name=r["name"],
                    arm=r["arm"],  # type: ignore[arg-type]
                    repetition=int(r["repetition"]),
                    scenario=r["scenario"],
                    input_paths=in_paths,
                    status=r["status"],  # type: ignore[arg-type]
                    source_types=stypes,
                )
            )
        return mounts

    def list_source_files(
        self,
        run_ids: list[str] | None = None,
        source_type: str | None = None,
    ) -> list[SourceFileRecord]:
        clauses: list[str] = []
        params: list[Any] = []
        if run_ids:
            placeholders = ",".join("?" for _ in run_ids)
            clauses.append(f"run_id IN ({placeholders})")
            params.extend(run_ids)
        if source_type:
            clauses.append("LOWER(source_type) = LOWER(?)")
            params.append(source_type)
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._sqlite_conn() as conn:
            rows = conn.execute(
                f"SELECT * FROM source_files {where_sql} ORDER BY file_seq",
                tuple(params),
            ).fetchall()
        return [self._row_to_source_file(r) for r in rows]

    @staticmethod
    def _row_to_source_file(row: sqlite3.Row) -> SourceFileRecord:
        keys = set(row.keys())
        return SourceFileRecord(
            file_id=row["file_id"],
            file_seq=int(row["file_seq"]),
            run_id=row["run_id"],
            source_type=row["source_type"],
            format_version=row["format_version"],
            original_name=row["original_name"],
            sha256=row["sha256"],
            byte_size=int(row["byte_size"]),
            total_rows=int(row["total_rows"]),
            valid_rows=int(row["valid_rows"]),
            flow_dropped_rows=int(row["flow_dropped_rows"]),
            short_row_cnt=int(row["short_row_cnt"]) if "short_row_cnt" in keys else 0,
            extra_col_row_cnt=int(row["extra_col_row_cnt"]) if "extra_col_row_cnt" in keys else 0,
            rejected_row_cnt=int(row["rejected_row_cnt"]) if "rejected_row_cnt" in keys else 0,
            align_status=row["align_status"],  # type: ignore[arg-type]
            column_profile_json=row["column_profile_json"],
            main_parquet_path=row["main_parquet_path"],
            arrays_parquet_path=row["arrays_parquet_path"],
            coverage_parquet_path=row["coverage_parquet_path"],
            rejects_parquet_path=row["rejects_parquet_path"] if "rejects_parquet_path" in keys else None,
            source_aliases_json=(
                row["source_aliases_json"] if "source_aliases_json" in keys else "[]"
            ),
            created_at=row["created_at"],
        )

    @staticmethod
    def _sql_quote_paths(paths: list[str]) -> str:
        escaped = [p.replace("\\", "/").replace("'", "''") for p in paths]
        inner = ", ".join(f"'{p}'" for p in escaped)
        return f"[{inner}]"

    @contextmanager
    def connect_duckdb(
        self,
        run_ids: list[str] | None = None,
        mount_views: bool = True,
    ) -> Iterator[duckdb.DuckDBPyConnection]:
        """创建内存态只读查询 DuckDB 会话，按 source_type 独立挂载 union_by_name 安全视图。"""
        con = duckdb.connect(database=":memory:")
        try:
            temp_posix = str(self.temp_dir).replace("\\", "/").replace("'", "''")
            con.execute(f"SET temp_directory = '{temp_posix}';")
            con.execute(f"SET memory_limit = '{self.settings.duckdb_memory_limit}';")
            con.execute(f"SET threads = {int(self.settings.duckdb_threads)};")

            if mount_views:
                files = self.list_source_files(run_ids=run_ids, source_type="L1_SRS")
                main_paths = [
                    f.main_parquet_path for f in files if Path(f.main_parquet_path).exists()
                ]
                cov_paths = [
                    f.coverage_parquet_path
                    for f in files
                    if Path(f.coverage_parquet_path).exists()
                ]
                arr_paths = [
                    f.arrays_parquet_path
                    for f in files
                    if f.arrays_parquet_path and Path(f.arrays_parquet_path).exists()
                ]
                rej_paths = [
                    f.rejects_parquet_path
                    for f in files
                    if f.rejects_parquet_path and Path(f.rejects_parquet_path).exists()
                ]

                if main_paths:
                    pq_list = self._sql_quote_paths(main_paths)
                    con.execute(
                        f"""
                        CREATE VIEW v_audit_rows AS
                        SELECT * FROM read_parquet({pq_list}, union_by_name=true);
                        """
                    )
                    con.execute(
                        """
                        CREATE VIEW v_l1_srs_valid AS
                        SELECT * FROM v_audit_rows
                        WHERE flow_status = 'VALID_FLOW'
                          AND is_valid_ue_layer
                          AND radio_slot IS NOT NULL;
                        """
                    )
                if cov_paths:
                    cov_list = self._sql_quote_paths(cov_paths)
                    con.execute(
                        f"""
                        CREATE VIEW v_coverage_windows AS
                        SELECT * FROM read_parquet({cov_list}, union_by_name=true);
                        """
                    )
                if arr_paths:
                    arr_list = self._sql_quote_paths(arr_paths)
                    con.execute(
                        f"""
                        CREATE VIEW v_l1_srs_arrays AS
                        SELECT * FROM read_parquet({arr_list}, union_by_name=true);
                        """
                    )
                if rej_paths:
                    rej_list = self._sql_quote_paths(rej_paths)
                    con.execute(
                        f"""
                        CREATE VIEW v_rejected_rows AS
                        SELECT * FROM read_parquet({rej_list}, union_by_name=true);
                        """
                    )
                else:
                    con.execute(
                        """
                        CREATE VIEW v_rejected_rows AS
                        SELECT
                            CAST(NULL AS VARCHAR) AS run_id,
                            CAST(NULL AS VARCHAR) AS file_id,
                            CAST(NULL AS BIGINT) AS file_row_id,
                            CAST(NULL AS VARCHAR) AS csv_structure_status,
                            CAST(NULL AS VARCHAR) AS error_type,
                            CAST(NULL AS VARCHAR) AS error_message,
                            CAST(NULL AS VARCHAR) AS raw_line_preview
                        WHERE 1 = 0;
                        """
                    )
            yield con
        finally:
            con.close()

    @staticmethod
    def build_scope_sql(
        scope: ScopeFilter | None,
        run_ids: list[str] | None = None,
        table_alias: str = "",
    ) -> tuple[str, list[Any]]:
        """将 ScopeFilter 编译为参数化 SQL WHERE 子句（左闭右开时间窗 [start, end)）。"""
        prefix = f"{table_alias}." if table_alias else ""
        clauses: list[str] = []
        params: list[Any] = []

        if run_ids:
            ph = ",".join("?" for _ in run_ids)
            clauses.append(f"{prefix}run_id IN ({ph})")
            params.extend(run_ids)

        if scope is None:
            return (f"WHERE {' AND '.join(clauses)}" if clauses else ""), params

        if scope.cell_keys:
            ph = ",".join("?" for _ in scope.cell_keys)
            clauses.append(f"{prefix}cell_key IN ({ph})")
            params.extend(scope.cell_keys)
        if scope.logic_cell_ids:
            ph = ",".join("?" for _ in scope.logic_cell_ids)
            clauses.append(f"{prefix}logicCellId IN ({ph})")
            params.extend(scope.logic_cell_ids)
        if scope.crntis:
            ph = ",".join("?" for _ in scope.crntis)
            clauses.append(f"{prefix}crnti IN ({ph})")
            params.extend(scope.crntis)
        if scope.segment_ids:
            ph = ",".join("?" for _ in scope.segment_ids)
            clauses.append(f"{prefix}segment_id IN ({ph})")
            params.extend(scope.segment_ids)
        if scope.resource_ids:
            ph = ",".join("?" for _ in scope.resource_ids)
            clauses.append(f"{prefix}resourceId IN ({ph})")
            params.extend(scope.resource_ids)
        if scope.rb_range is not None:
            rb_lo, rb_hi = scope.rb_range
            clauses.append(
                f"({prefix}freqUserRbStart < ? AND ({prefix}freqUserRbStart + COALESCE({prefix}freqUserRbNum, 1)) > ?)"
            )
            params.extend([int(rb_hi), int(rb_lo)])
        if scope.domain_id:
            clauses.append(f"{prefix}domain_id = ?")
            params.append(scope.domain_id)
        if scope.slot_range is not None:
            start_s, end_s = scope.slot_range
            clauses.append(f"{prefix}radio_slot >= ? AND {prefix}radio_slot < ?")
            params.extend([int(start_s), int(end_s)])
        if scope.record_ids:
            ph = ",".join("?" for _ in scope.record_ids)
            clauses.append(f"{prefix}record_id IN ({ph})")
            params.extend(scope.record_ids)

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        return where_sql, params


def parse_column_profile(file_rec: SourceFileRecord) -> dict[str, Any]:
    try:
        data = json.loads(file_rec.column_profile_json)
        return data if isinstance(data, dict) else {}
    except json.JSONDecodeError:
        return {}


def make_run_mount(
    run_id: str,
    experiment_id: str = "default_exp",
    arm: ArmType = "SINGLE",
    repetition: int = 1,
    scenario: str = "",
    input_paths: list[str] | None = None,
) -> RunMount:
    return RunMount(
        run_id=run_id,
        experiment_id=experiment_id,
        name=run_id,
        arm=arm,
        repetition=repetition,
        scenario=scenario,
        input_paths=list(input_paths or []),
    )
