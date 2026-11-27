"""SQLite FTS5 case retrieval with source/version filters and immutable review history."""

import json
import re
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from uuid import uuid4

from srs_agent.agent.contracts import AskRequest, Plan
from srs_agent.agent.gate import load_evidence, verify_evidence
from srs_agent.data.workspace import WorkspaceError

SCHEMA = """
CREATE TABLE IF NOT EXISTS cases(case_id TEXT PRIMARY KEY, current_revision INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS revisions(
 case_id TEXT NOT NULL REFERENCES cases(case_id), revision INTEGER NOT NULL,
 status TEXT NOT NULL, source_type TEXT NOT NULL, source_version TEXT NOT NULL,
 title TEXT NOT NULL, question TEXT NOT NULL, conclusion TEXT NOT NULL,
 reviewer TEXT NOT NULL, review_note TEXT NOT NULL, created_at TEXT NOT NULL,
 payload TEXT NOT NULL, PRIMARY KEY(case_id,revision));
CREATE VIRTUAL TABLE IF NOT EXISTS case_fts USING fts5(case_id UNINDEXED, title, question, conclusion);
"""


class CaseStore:
    def __init__(self, workspace):
        self.workspace = workspace
        self.path = workspace._inside("knowledge.sqlite3")

    def connect(self, write=False):
        if write:
            self.workspace.root.mkdir(parents=True, exist_ok=True)
            db = sqlite3.connect(self.path, timeout=15)
            db.executescript(SCHEMA)
        else:
            db = sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True, timeout=15)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        return db

    def current(self, case_id):
        if not re.fullmatch(r"case_[0-9a-f]{32}", case_id):
            raise WorkspaceError("Invalid case ID")
        with closing(self.connect()) as db:
            row = db.execute(
                "SELECT r.* FROM revisions r JOIN cases c ON r.case_id=c.case_id AND r.revision=c.current_revision WHERE r.case_id=?",
                [case_id],
            ).fetchone()
        if row is None:
            raise WorkspaceError("Unknown case")
        return dict(row)

    def _insert(self, db, row):
        db.execute(
            "INSERT INTO revisions VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            [
                row[k]
                for k in (
                    "case_id",
                    "revision",
                    "status",
                    "source_type",
                    "source_version",
                    "title",
                    "question",
                    "conclusion",
                    "reviewer",
                    "review_note",
                    "created_at",
                    "payload",
                )
            ],
        )
        db.execute(
            "UPDATE cases SET current_revision=? WHERE case_id=?", [row["revision"], row["case_id"]]
        )
        db.execute("DELETE FROM case_fts WHERE case_id=?", [row["case_id"]])
        if row["status"] == "APPROVED":
            db.execute(
                "INSERT INTO case_fts VALUES (?,?,?,?)",
                [row["case_id"], row["title"], row["question"], row["conclusion"]],
            )

    def draft(self, job_id, title, conclusion):
        from srs_agent.agent.engine import inputs, job_folder

        if (
            not title.strip()
            or len(title) > 200
            or not conclusion.strip()
            or len(conclusion) > 4000
        ):
            raise WorkspaceError("Provide title <=200 and conclusion <=4000 characters")
        folder = job_folder(self.workspace, job_id)
        state = json.loads((folder / "state.json").read_text(encoding="utf-8"))
        request = AskRequest.model_validate(state["request"])
        current, _ = inputs(self.workspace, request)
        if current != state["input_snapshot"] or not state["plan"]:
            raise WorkspaceError("Job inputs changed or plan is unavailable")
        plan = Plan.model_validate(state["plan"])
        evidence = []
        for goal in state["goals"]:
            if "artifact_id" not in goal:
                continue
            value, digest, _ = verify_evidence(
                self.workspace,
                request,
                plan.actions[goal["index"]],
                goal["artifact_id"],
                current,
                goal["artifact_sha256"],
            )
            evidence.append({"artifact_id": value["artifact_id"], "sha256": digest})
        if not evidence:
            raise WorkspaceError("A case draft requires verified factual evidence")
        row = {
            "case_id": "case_" + uuid4().hex,
            "revision": 1,
            "status": "DRAFT",
            "source_type": "L1_SRS",
            "source_version": "srs-csv.v1",
            "title": title.strip(),
            "question": request.question,
            "conclusion": conclusion.strip(),
            "reviewer": "",
            "review_note": "",
            "created_at": datetime.now(UTC).isoformat(),
            "payload": json.dumps(
                {
                    "job_id": job_id,
                    "request": request.model_dump(),
                    "plan": plan.model_dump(),
                    "input_snapshot": current,
                    "evidence": evidence,
                },
                ensure_ascii=False,
            ),
        }
        with closing(self.connect(write=True)) as db, db:
            db.execute("INSERT INTO cases VALUES (?,?)", [row["case_id"], 1])
            self._insert(db, row)
        return {k: v for k, v in row.items() if k != "payload"}

    def review(self, case_id, revision, decision, reviewer, note=""):
        if (
            decision not in ("approve", "reject", "revoke")
            or not reviewer.strip()
            or len(reviewer) > 100
            or len(note) > 2000
        ):
            raise WorkspaceError("Explicit reviewer, valid decision and bounded note required")
        current = self.current(case_id)
        if current["revision"] != revision:
            raise WorkspaceError("Case changed; review the current revision")
        if (decision == "revoke" and current["status"] != "APPROVED") or (
            decision != "revoke" and current["status"] != "DRAFT"
        ):
            raise WorkspaceError("Review transition does not apply to current status")
        if decision == "approve":
            self.verify_payload(current)
        row = {
            **current,
            "revision": revision + 1,
            "status": {"approve": "APPROVED", "reject": "REJECTED", "revoke": "REVOKED"}[decision],
            "reviewer": reviewer.strip(),
            "review_note": note,
            "created_at": datetime.now(UTC).isoformat(),
        }
        with closing(self.connect(write=True)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            version = db.execute(
                "SELECT current_revision FROM cases WHERE case_id=?", [case_id]
            ).fetchone()[0]
            if version != revision:
                raise WorkspaceError("Case changed concurrently; review again")
            self._insert(db, row)
        return {k: v for k, v in row.items() if k != "payload"}

    def verify_payload(self, row):
        payload = json.loads(row["payload"])
        for source in payload["input_snapshot"]:
            manifest = self.workspace.sources(source["run_id"], source["file_id"])[0][2]
            if (
                manifest.source_type,
                manifest.parser_version,
                manifest.profile.source_sha256,
                manifest.data_sha256,
                manifest.blocks_sha256,
            ) != (
                row["source_type"],
                row["source_version"],
                source["source_sha256"],
                source["data_sha256"],
                source["blocks_sha256"],
            ):
                raise WorkspaceError("Case source identity or version changed")
        for evidence in payload["evidence"]:
            load_evidence(self.workspace, evidence["artifact_id"], evidence["sha256"])
        return payload

    def search(self, query, *, source_type="L1_SRS", source_version="srs-csv.v1", limit=5):
        if not query.strip() or len(query) > 4000 or not 1 <= limit <= 20:
            raise WorkspaceError("Provide a bounded query and limit 1..20")
        if not self.path.exists():
            return []
        tokens = re.findall(r"[A-Za-z_][A-Za-z0-9_]*|[\u4e00-\u9fff]+|[0-9]+", query)[:20]
        match = " OR ".join('"' + word.replace('"', '""') + '"' for word in tokens)
        with closing(self.connect()) as db:
            ids = (
                [
                    row[0]
                    for row in db.execute(
                        "SELECT case_fts.case_id FROM case_fts JOIN cases c ON c.case_id=case_fts.case_id JOIN revisions r ON r.case_id=c.case_id AND r.revision=c.current_revision WHERE case_fts MATCH ? AND r.status='APPROVED' AND r.source_type=? AND r.source_version=? ORDER BY case_fts.rank LIMIT 100",
                        [match, source_type, source_version],
                    )
                ]
                if match
                else []
            )
            # Literal substring fallback allows Chinese phrases and short field names.
            rows = db.execute(
                "SELECT r.* FROM revisions r JOIN cases c ON r.case_id=c.case_id AND r.revision=c.current_revision WHERE r.status='APPROVED' AND r.source_type=? AND r.source_version=? ORDER BY r.created_at DESC",
                [source_type, source_version],
            ).fetchall()
        candidates = [
            dict(row)
            for row in rows
            if row["case_id"] in ids
            or query.casefold()
            in (row["title"] + " " + row["question"] + " " + row["conclusion"]).casefold()
        ]
        candidates.sort(
            key=lambda row: ids.index(row["case_id"]) if row["case_id"] in ids else len(ids)
        )
        result = []
        for row in candidates:
            try:
                payload = self.verify_payload(row)
            except (ValueError, OSError, KeyError):
                continue
            result.append(
                {
                    k: row[k]
                    for k in (
                        "case_id",
                        "revision",
                        "title",
                        "question",
                        "conclusion",
                        "source_type",
                        "source_version",
                        "reviewer",
                    )
                }
                | {"evidence": payload["evidence"]}
            )
            if len(result) == limit:
                break
        return result

    def history(self, case_id):
        self.current(case_id)
        with closing(self.connect()) as db:
            return [
                {k: v for k, v in dict(row).items() if k != "payload"}
                for row in db.execute(
                    "SELECT * FROM revisions WHERE case_id=? ORDER BY revision", [case_id]
                )
            ]
