"""SQLite registrations and immutable source assets, published only after validation."""

import hashlib
import json
import os
import shutil
import sqlite3
from contextlib import closing
from pathlib import Path
from uuid import uuid4

from srs_agent.data.etl_srs import export_source, sha256
from srs_agent.data.inspect_csv import inspect_csv
from srs_agent.data.raw_lookup import RawLookup
from srs_agent.schemas import IngestResult, Run, SourceManifest

SQL = """
CREATE TABLE IF NOT EXISTS runs (
  run_id TEXT PRIMARY KEY, experiment_id TEXT NOT NULL, arm TEXT NOT NULL,
  repetition INTEGER NOT NULL CHECK(repetition > 0));
CREATE TABLE IF NOT EXISTS source_files (
  file_id TEXT PRIMARY KEY, asset_path TEXT NOT NULL UNIQUE, manifest_sha256 TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS run_files (
  run_id TEXT NOT NULL REFERENCES runs(run_id), file_id TEXT NOT NULL REFERENCES source_files(file_id),
  original_name TEXT NOT NULL, PRIMARY KEY(run_id, file_id));
"""


class WorkspaceError(ValueError):
    """Workspace invariant or user input error."""


class Workspace:
    def __init__(self, root: Path, *, artifact_key: str | None = None):
        self.root = root.resolve()
        self.database = self.root / "catalog.sqlite3"
        self.raw_lookup = RawLookup()
        self._artifact_key = artifact_key

    def new_artifact_id(self):
        token = (
            hashlib.sha256(self._artifact_key.encode()).hexdigest()[:32]
            if self._artifact_key
            else uuid4().hex
        )
        return "art_" + token

    def _connect(self, write=False):
        if write:
            self.root.mkdir(parents=True, exist_ok=True)
            connection = sqlite3.connect(self.database, timeout=30)
        else:
            if not self.database.exists():
                raise WorkspaceError("Workspace does not exist; ingest a file first")
            connection = sqlite3.connect(self.database.as_uri() + "?mode=ro", uri=True, timeout=30)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys=ON")
        return connection

    def _inside(self, relative: str) -> Path:
        path = (self.root / relative).resolve()
        if not path.is_relative_to(self.root):
            raise WorkspaceError("Asset path escapes workspace")
        return path

    def ingest(self, source: Path, run: Run, encoding="auto", scs_khz=None) -> IngestResult:
        if not source.is_file():
            raise WorkspaceError("Source must be a CSV file")
        if source.stat().st_size > 200 * 1024 * 1024:
            raise WorkspaceError("Input exceeds the current 200 MiB limit")
        attempt = uuid4().hex
        stage = self._inside(f"staging/{attempt}")
        stage.mkdir(parents=True)
        # Work only on an archived snapshot; source and snapshot must match after copying.
        before = source.stat()
        shutil.copyfile(source, stage / "raw.csv")
        profile = inspect_csv(stage / "raw.csv", encoding, scs_khz).model_copy(
            update={"source_name": source.name}
        )
        after = source.stat()
        if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns) or sha256(
            source
        ) != profile.source_sha256:
            raise WorkspaceError("Source changed while taking snapshot; retry with a stable file")
        file_id = hashlib.sha256(
            f"srs-csv.v1|{profile.source_sha256}|{profile.encoding}|30|{profile.time.scs_source}".encode()
        ).hexdigest()
        with closing(self._connect(write=True)) as connection:
            version = connection.execute("PRAGMA user_version").fetchone()[0]
            if version not in (0, 1):
                raise WorkspaceError("Unsupported workspace schema version")
            connection.executescript(SQL)
            connection.execute("PRAGMA user_version=1")
            connection.commit()
            connection.execute("BEGIN IMMEDIATE")
            try:
                existing_run = connection.execute(
                    "SELECT * FROM runs WHERE run_id=?", [run.run_id]
                ).fetchone()
                if existing_run and dict(existing_run) != run.model_dump():
                    raise WorkspaceError(
                        "Run already exists with different experiment/arm/repetition"
                    )
                existing = connection.execute(
                    "SELECT * FROM source_files WHERE file_id=?", [file_id]
                ).fetchone()
                mounted = connection.execute(
                    "SELECT 1 FROM run_files WHERE run_id=? AND file_id=?", [run.run_id, file_id]
                ).fetchone()
                if existing:
                    self._load(existing, verify_data=True)
                else:
                    positions = export_source(stage, profile, file_id)
                    manifest = SourceManifest(
                        file_id=file_id,
                        profile=profile,
                        stored_positions=positions,
                        data_sha256=sha256(stage / "data.parquet"),
                        blocks_sha256=sha256(stage / "blocks.parquet"),
                    )
                    (stage / "manifest.json").write_text(
                        manifest.model_dump_json(indent=2), encoding="utf-8"
                    )
                    asset_relative = f"assets/{attempt}"
                    destination = self._inside(asset_relative)
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    os.replace(stage, destination)
                    # A crash before COMMIT leaves an unreferenced asset, never a visible partial file.
                    connection.execute(
                        "INSERT INTO source_files VALUES (?,?,?)",
                        [file_id, asset_relative, sha256(destination / "manifest.json")],
                    )
                connection.execute(
                    "INSERT OR IGNORE INTO runs VALUES (?,?,?,?)",
                    [run.run_id, run.experiment_id, run.arm, run.repetition],
                )
                connection.execute(
                    "INSERT OR IGNORE INTO run_files VALUES (?,?,?)",
                    [run.run_id, file_id, source.name],
                )
                connection.commit()
            except BaseException:
                connection.rollback()
                raise
        if existing:
            # Only remove this call's freshly created, contained staging directory.
            if stage.resolve() != self._inside(f"staging/{attempt}"):
                raise WorkspaceError("Invalid staging path")
            shutil.rmtree(stage)
        return IngestResult(
            run=run,
            file_id=file_id,
            record_count=profile.record_count,
            reused_source=bool(existing),
            reused_mount=bool(mounted),
            source_sha256=profile.source_sha256,
        )

    def _load(self, row, verify_data=False):
        folder = self._inside(row["asset_path"])
        if sha256(folder / "manifest.json") != row["manifest_sha256"]:
            raise WorkspaceError("Source manifest integrity check failed")
        manifest = SourceManifest.model_validate_json(
            (folder / "manifest.json").read_text(encoding="utf-8")
        )
        if manifest.file_id != row["file_id"]:
            raise WorkspaceError("Source identity mismatch")
        if verify_data and (
            sha256(folder / "data.parquet") != manifest.data_sha256
            or sha256(folder / "blocks.parquet") != manifest.blocks_sha256
            or sha256(folder / "raw.csv") != manifest.profile.source_sha256
        ):
            raise WorkspaceError("Source asset integrity check failed")
        return folder, manifest

    def sources(self, run_id: str, file_id: str | None = None, verify_data=True):
        with closing(self._connect()) as connection:
            if not connection.execute("SELECT 1 FROM runs WHERE run_id=?", [run_id]).fetchone():
                raise WorkspaceError("Unknown run")
            rows = connection.execute(
                "SELECT s.*, m.original_name FROM source_files s JOIN run_files m USING(file_id) "
                "WHERE m.run_id=? ORDER BY s.file_id",
                [run_id],
            ).fetchall()
        if file_id:
            rows = [row for row in rows if row["file_id"] == file_id]
        if not rows:
            raise WorkspaceError("No matching source mounted in this run")
        return [(row["original_name"], *self._load(row, verify_data)) for row in rows]

    def describe(self, run_id: str):
        return {
            "run_id": run_id,
            "sources": [
                {
                    "file_id": m.file_id,
                    "original_name": name,
                    "profile": m.profile.model_dump(exclude={"columns"}),
                    "stored_column_count": len(m.stored_positions),
                }
                for name, _, m in self.sources(run_id)
            ],
        }

    def run_info(self, run_id: str) -> Run:
        with closing(self._connect()) as connection:
            row = connection.execute("SELECT * FROM runs WHERE run_id=?", [run_id]).fetchone()
        if row is None:
            raise WorkspaceError("Unknown run")
        return Run.model_validate(dict(row))

    def save_artifact(self, result: dict) -> dict:
        artifact_id = self.new_artifact_id()
        folder = self._inside("artifacts")
        folder.mkdir(exist_ok=True)
        result = {"artifact_id": artifact_id, **result}
        pending = folder / (artifact_id + ".pending")
        with pending.open("x", encoding="utf-8") as stream:
            json.dump(result, stream, ensure_ascii=False, indent=2, allow_nan=False)
        pending.rename(folder / (artifact_id + ".json"))
        return result
