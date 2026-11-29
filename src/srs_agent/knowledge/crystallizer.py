"""经验自进化飞轮模块（crystallizer.py）：
将已完成核验的分析轨迹与研发专家人工结论蒸馏为带版本审核状态机的 CaseCard、Playbook YAML 草稿与先验规则草稿。

安全护栏：
1. 草稿创建时状态为 DRAFT，严禁直接进入线上检索或自动篡改权威规则；
2. 仅当审核人显式执行 approve（且乐观锁 revision 匹配）后，才同步归档至 knowledge_assets/cases/ 并写入混合检索索引；
3. 支持 reject（驳回草稿）与 revoke（撤回已发布案例并立即从检索库下线）。
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from typing import Any, Literal

import yaml

from srs_agent.data.workspace import Workspace
from srs_agent.knowledge.playbook import load_all_playbooks
from srs_agent.knowledge.store import KnowledgeStore
from srs_agent.schemas import utc_now_iso

CaseDecision = Literal["approve", "reject", "revoke"]


@dataclass(frozen=True)
class CaseRecord:
    case_id: str
    analysis_id: str
    source_type: str
    title: str
    question: str
    expert_conclusion: str
    status: str  # DRAFT | APPROVED | REJECTED | REVOKED
    revision: int
    artifact_ids: list[str]
    proposed_playbook_yaml: str | None
    reviewer: str | None
    review_note: str | None
    updated_at: str


class ExperienceCrystallizer:
    """管理经验案例草稿生成、乐观锁版本审核与免改代码 Playbook 自进化落盘。"""

    def __init__(self, workspace: Workspace) -> None:
        self.workspace = workspace
        self.ks = KnowledgeStore(workspace)
        self._init_tables()

    def _init_tables(self) -> None:
        with self.workspace._sqlite_conn() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS kb_cases (
                    case_id TEXT PRIMARY KEY,
                    analysis_id TEXT NOT NULL,
                    source_type TEXT NOT NULL,
                    title TEXT NOT NULL,
                    question TEXT NOT NULL,
                    expert_conclusion TEXT NOT NULL,
                    status TEXT NOT NULL CHECK (status IN ('DRAFT', 'APPROVED', 'REJECTED', 'REVOKED')),
                    revision INTEGER NOT NULL DEFAULT 1,
                    artifact_ids_json TEXT NOT NULL,
                    proposed_playbook_id TEXT,
                    proposed_playbook_yaml TEXT,
                    reviewer TEXT,
                    review_note TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS kb_case_history (
                    history_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    case_id TEXT NOT NULL REFERENCES kb_cases(case_id) ON DELETE CASCADE,
                    revision INTEGER NOT NULL,
                    action TEXT NOT NULL,
                    actor TEXT NOT NULL,
                    note TEXT NOT NULL,
                    snapshot_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                """
            )

    def crystallize_experience(
        self,
        analysis_id: str,
        expert_conclusion: str,
        title: str | None = None,
        source_type: str = "l1_srs",
        propose_playbook_id: str | None = None,
        trigger_keywords: list[str] | None = None,
        author: str = "developer",
    ) -> CaseRecord:
        """从已完成的分析快照提取核验证据链，结合人工结论生成待审核 DRAFT 案例与可选新 Playbook 草稿。"""
        if not expert_conclusion.strip():
            raise ValueError("expert_conclusion must not be empty.")

        snap_path = self.workspace.root / "analyses" / f"{analysis_id}.json"
        if not snap_path.exists():
            raise FileNotFoundError(f"Completed analysis snapshot not found: {analysis_id}")
        snap = json.loads(snap_path.read_text(encoding="utf-8"))

        ctx = snap.get("context", {})
        question = str(ctx.get("question", ""))
        artifacts = snap.get("artifacts", [])
        if not artifacts:
            raise ValueError(f"Analysis '{analysis_id}' contains zero verified artifacts.")

        artifact_ids = [str(a["artifact_id"]) for a in artifacts]
        ev_types = list(dict.fromkeys(str(a["evidence_type"]) for a in artifacts))
        case_id = f"case_{uuid.uuid4().hex[:8]}"
        resolved_title = (title or question[:48] or f"SRS 诊断案例 {case_id}").strip()

        pb_yaml_str: str | None = None
        if propose_playbook_id:
            kws = trigger_keywords or [w for w in resolved_title.split() if len(w) >= 2] or [propose_playbook_id]
            pb_dict = {
                "playbook_id": propose_playbook_id,
                "name": resolved_title,
                "description": f"由案例 {case_id} 固化生成：{expert_conclusion[:80]}",
                "primary_grain": ctx.get("primary_grain", "segment_window"),
                "trigger_keywords": kws,
                "default_goals": [
                    {
                        "goal_id": f"goal_{idx + 1}",
                        "description": f"采集 {ev} 核验证据",
                        "required_evidence_types": [ev],
                    }
                    for idx, ev in enumerate(ev_types)
                ],
                "required_evidence": ev_types,
                "conditional_evidence": [],
            }
            pb_yaml_str = yaml.safe_dump(pb_dict, allow_unicode=True, sort_keys=False)

        now = utc_now_iso()
        rec_snapshot = {
            "case_id": case_id,
            "analysis_id": analysis_id,
            "source_type": source_type.lower(),
            "title": resolved_title,
            "question": question,
            "expert_conclusion": expert_conclusion.strip(),
            "status": "DRAFT",
            "revision": 1,
            "artifact_ids": artifact_ids,
            "proposed_playbook_id": propose_playbook_id,
            "proposed_playbook_yaml": pb_yaml_str,
        }

        with self.workspace._sqlite_conn() as conn:
            conn.execute(
                """
                INSERT INTO kb_cases (
                    case_id, analysis_id, source_type, title, question,
                    expert_conclusion, status, revision, artifact_ids_json,
                    proposed_playbook_id, proposed_playbook_yaml,
                    reviewer, review_note, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, 'DRAFT', 1, ?, ?, ?, NULL, NULL, ?, ?)
                """,
                (
                    case_id,
                    analysis_id,
                    source_type.lower(),
                    resolved_title,
                    question,
                    expert_conclusion.strip(),
                    json.dumps(artifact_ids),
                    propose_playbook_id,
                    pb_yaml_str,
                    now,
                    now,
                ),
            )
            conn.execute(
                """
                INSERT INTO kb_case_history (case_id, revision, action, actor, note, snapshot_json, created_at)
                VALUES (?, 1, 'create_draft', ?, 'Created draft from verified analysis', ?, ?)
                """,
                (case_id, author, json.dumps(rec_snapshot, ensure_ascii=False), now),
            )

        return self.get_case(case_id)

    def review_case(
        self,
        case_id: str,
        expected_revision: int,
        decision: CaseDecision,
        reviewer: str,
        note: str = "",
        publish_playbook_to_assets: bool = True,
    ) -> CaseRecord:
        """执行带乐观锁版本号校验的人工审核：approve 后入库检索并可免改代码激活新 Playbook。"""
        now = utc_now_iso()
        status_map = {
            "approve": "APPROVED",
            "reject": "REJECTED",
            "revoke": "REVOKED",
        }
        if decision not in status_map:
            raise ValueError(f"Unsupported review decision: {decision}")
        new_status = status_map[decision]

        with self.workspace._sqlite_conn() as conn:
            row = conn.execute("SELECT * FROM kb_cases WHERE case_id = ?", (case_id,)).fetchone()
            if row is None:
                raise KeyError(f"Case '{case_id}' does not exist.")
            cur_rev = int(row["revision"])
            if cur_rev != int(expected_revision):
                raise ValueError(
                    f"Revision conflict for '{case_id}': expected revision={expected_revision}, actual={cur_rev}."
                )
            next_rev = cur_rev + 1
            conn.execute(
                """
                UPDATE kb_cases
                SET status = ?, revision = ?, reviewer = ?, review_note = ?, updated_at = ?
                WHERE case_id = ?
                """,
                (new_status, next_rev, reviewer, note, now, case_id),
            )
            updated_row = dict(
                conn.execute("SELECT * FROM kb_cases WHERE case_id = ?", (case_id,)).fetchone()
            )
            conn.execute(
                """
                INSERT INTO kb_case_history (case_id, revision, action, actor, note, snapshot_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (case_id, next_rev, decision, reviewer, note, json.dumps(updated_row, ensure_ascii=False), now),
            )

        case_rec = self.get_case(case_id)
        kdir = self.workspace.settings.resolved_knowledge_dir()

        if new_status == "APPROVED":
            # 1. 落盘图文案例包 knowledge_assets/cases/<CASE_ID>/case.md
            case_dir = kdir / "cases" / case_id
            case_dir.mkdir(parents=True, exist_ok=True)
            md_lines = [
                f"# {case_rec.title}",
                "",
                f"- **case_id**: `{case_rec.case_id}`",
                f"- **source_type**: `{case_rec.source_type}`",
                f"- **analysis_id**: `{case_rec.analysis_id}`",
                f"- **reviewer**: `{reviewer}` (`revision={case_rec.revision}`)",
                f"- **supporting_artifacts**: `{', '.join(case_rec.artifact_ids)}`",
                "",
                "## 原始诊断问题",
                case_rec.question,
                "",
                "## 审核确认的专家结论",
                case_rec.expert_conclusion,
                "",
            ]
            (case_dir / "case.md").write_text("\n".join(md_lines), encoding="utf-8")

            # 2. 若附带新 Playbook YAML 且允许激活，写入 knowledge_assets/playbooks/ 并清缓存即时生效
            if publish_playbook_to_assets and case_rec.proposed_playbook_yaml:
                pb_obj = yaml.safe_load(case_rec.proposed_playbook_yaml)
                pb_id = str(pb_obj["playbook_id"])
                pb_file = kdir / "playbooks" / f"{pb_id}.yaml"
                pb_file.parent.mkdir(parents=True, exist_ok=True)
                pb_file.write_text(case_rec.proposed_playbook_yaml, encoding="utf-8")
                load_all_playbooks.cache_clear()
                self.ks.sync_builtin_knowledge()

            # 3. 写入分源隔离混合检索库
            self.ks.upsert_document(
                doc_id=f"case:{case_rec.source_type}:{case_rec.case_id}",
                source_type=case_rec.source_type,
                doc_kind="approved_case",
                title=case_rec.title,
                content=f"问题: {case_rec.question}\n经验结论: {case_rec.expert_conclusion}",
                metadata={
                    "case_id": case_rec.case_id,
                    "analysis_id": case_rec.analysis_id,
                    "revision": case_rec.revision,
                    "artifact_ids": case_rec.artifact_ids,
                },
            )
        else:
            # REJECTED 或 REVOKED：立即从在线混合检索索引移除
            self.ks.delete_document(f"case:{case_rec.source_type}:{case_rec.case_id}")

        return case_rec

    def get_case(self, case_id: str) -> CaseRecord:
        with self.workspace._sqlite_conn() as conn:
            r = conn.execute("SELECT * FROM kb_cases WHERE case_id = ?", (case_id,)).fetchone()
        if r is None:
            raise KeyError(f"Case '{case_id}' not found.")
        return CaseRecord(
            case_id=r["case_id"],
            analysis_id=r["analysis_id"],
            source_type=r["source_type"],
            title=r["title"],
            question=r["question"],
            expert_conclusion=r["expert_conclusion"],
            status=r["status"],
            revision=int(r["revision"]),
            artifact_ids=json.loads(r["artifact_ids_json"]),
            proposed_playbook_yaml=r["proposed_playbook_yaml"],
            reviewer=r["reviewer"],
            review_note=r["review_note"],
            updated_at=r["updated_at"],
        )

    def list_cases(self, status: str | None = None) -> list[CaseRecord]:
        with self.workspace._sqlite_conn() as conn:
            if status:
                rows = conn.execute(
                    "SELECT case_id FROM kb_cases WHERE status = ? ORDER BY updated_at DESC",
                    (status.upper(),),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT case_id FROM kb_cases ORDER BY updated_at DESC"
                ).fetchall()
        return [self.get_case(str(r["case_id"])) for r in rows]

    def get_case_history(self, case_id: str) -> list[dict[str, Any]]:
        with self.workspace._sqlite_conn() as conn:
            rows = conn.execute(
                "SELECT revision, action, actor, note, created_at FROM kb_case_history WHERE case_id = ? ORDER BY history_id",
                (case_id,),
            ).fetchall()
        return [dict(r) for r in rows]
