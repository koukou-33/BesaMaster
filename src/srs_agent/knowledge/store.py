"""分源强过滤混合知识检索模块（v5.1）：
- SQLite FTS5 全文检索（BM25） + 轻量确定性双粒度 N-Gram 向量余弦相似度 + RRF 融合排序；
- 单事务批量同步 515+ 字段字典、61 数组族、先验规则、特性规则与 Playbook（< 30ms）；
- 强制按挂载 source_types + common 命名空间隔离过滤。
"""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from typing import Any

import numpy as np

from srs_agent.data.workspace import Workspace
from srs_agent.knowledge.catalog import (
    load_domain_relations,
    load_feature_rules,
    load_field_catalog,
)
from srs_agent.knowledge.playbook import load_all_playbooks
from srs_agent.schemas import ToolArtifact, safe_json_dumps, utc_now_iso
from srs_agent.tools.registry import ArtifactStore, compute_semantic_fingerprint

EMBED_DIM = 256
TOKEN_RE = re.compile(r"[a-z0-9_\[\]]+|[\u4e00-\u9fff]", re.IGNORECASE)


def compute_local_embedding(text: str, dim: int = EMBED_DIM) -> np.ndarray:
    """生成零外部依赖的确定性双粒度（词元 + 字符 2/3-gram）哈希向量并做 L2 归一化。"""
    vec = np.zeros(dim, dtype=np.float32)
    norm_txt = (text or "").lower().strip()
    if not norm_txt:
        return vec

    tokens = TOKEN_RE.findall(norm_txt)
    features: list[tuple[str, float]] = [(tok, 1.5) for tok in tokens]
    compact = re.sub(r"\s+", "", norm_txt)
    for n in (2, 3):
        for i in range(max(0, len(compact) - n + 1)):
            features.append((compact[i : i + n], 1.0))

    for feat, weight in features:
        digest = hashlib.blake2b(feat.encode("utf-8"), digest_size=8).digest()
        h = int.from_bytes(digest, "little")
        idx = h % dim
        sign = 1.0 if ((h >> 8) & 1) == 0 else -1.0
        vec[idx] += sign * weight

    norm = float(np.linalg.norm(vec))
    if norm > 1e-8:
        vec /= norm
    return vec


def _tokenize_for_fts(text: str) -> str:
    """将中英文混合文本切分为空格分隔检索词以适配 SQLite 默认 unicode61 FTS5 分词器。"""
    norm_txt = (text or "").lower()
    ascii_words = re.findall(r"[a-z0-9_]+", norm_txt)
    cjk_chars = re.findall(r"[\u4e00-\u9fff]", norm_txt)
    cjk_bigrams = [cjk_chars[i] + cjk_chars[i + 1] for i in range(max(0, len(cjk_chars) - 1))]
    all_parts = ascii_words + cjk_chars + cjk_bigrams
    return " ".join(all_parts)


class KnowledgeStore:
    """支持按 source_types 严格命名空间隔离的 SQLite FTS5 + 轻量向量混合知识库。"""

    def __init__(self, workspace: Workspace) -> None:
        self.workspace = workspace
        self._init_tables()

    def _init_tables(self) -> None:
        with self.workspace._sqlite_conn() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS kb_documents (
                    doc_id TEXT PRIMARY KEY,
                    source_type TEXT NOT NULL,
                    doc_kind TEXT NOT NULL,
                    title TEXT NOT NULL,
                    content TEXT NOT NULL,
                    fts_tokens TEXT NOT NULL,
                    metadata_json TEXT NOT NULL,
                    embedding_blob BLOB NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_kb_source ON kb_documents(source_type, doc_kind);

                CREATE VIRTUAL TABLE IF NOT EXISTS kb_fts USING fts5(
                    doc_id UNINDEXED,
                    source_type UNINDEXED,
                    title,
                    fts_tokens
                );
                """
            )

    @staticmethod
    def _prepare_row(
        doc_id: str,
        source_type: str,
        doc_kind: str,
        title: str,
        content: str,
        metadata: dict[str, Any] | None,
        now: str,
    ) -> tuple[tuple[Any, ...], tuple[Any, ...]]:
        norm_source = source_type.lower().strip()
        full_text = f"{title}\n{content}"
        fts_toks = _tokenize_for_fts(full_text)
        emb = compute_local_embedding(full_text).tobytes()
        meta_str = safe_json_dumps(metadata or {})
        doc_tuple = (doc_id, norm_source, doc_kind, title, content, fts_toks, meta_str, emb, now)
        fts_tuple = (doc_id, norm_source, _tokenize_for_fts(title), fts_toks)
        return doc_tuple, fts_tuple

    def upsert_document(
        self,
        doc_id: str,
        source_type: str,
        doc_kind: str,
        title: str,
        content: str,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        doc_tuple, fts_tuple = self._prepare_row(
            doc_id, source_type, doc_kind, title, content, metadata, utc_now_iso()
        )
        with self.workspace._sqlite_conn() as conn:
            conn.execute("DELETE FROM kb_fts WHERE doc_id = ?", (doc_id,))
            conn.execute(
                """
                INSERT INTO kb_documents (
                    doc_id, source_type, doc_kind, title, content,
                    fts_tokens, metadata_json, embedding_blob, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(doc_id) DO UPDATE SET
                    source_type=excluded.source_type,
                    doc_kind=excluded.doc_kind,
                    title=excluded.title,
                    content=excluded.content,
                    fts_tokens=excluded.fts_tokens,
                    metadata_json=excluded.metadata_json,
                    embedding_blob=excluded.embedding_blob,
                    updated_at=excluded.updated_at
                """,
                doc_tuple,
            )
            conn.execute(
                "INSERT INTO kb_fts (doc_id, source_type, title, fts_tokens) VALUES (?, ?, ?, ?)",
                fts_tuple,
            )

    def delete_document(self, doc_id: str) -> None:
        with self.workspace._sqlite_conn() as conn:
            conn.execute("DELETE FROM kb_fts WHERE doc_id = ?", (doc_id,))
            conn.execute("DELETE FROM kb_documents WHERE doc_id = ?", (doc_id,))

    def sync_builtin_knowledge(self) -> int:
        """单事务批量将权威字段字典（515+ 字段 & 61 数组族）、先验规则、特性规则与 Playbook 写入混合索引。"""
        kdir = str(self.workspace.settings.resolved_knowledge_dir())
        now = utc_now_iso()
        doc_rows: list[tuple[Any, ...]] = []
        fts_rows: list[tuple[Any, ...]] = []

        def _stage(
            doc_id: str,
            source_type: str,
            doc_kind: str,
            title: str,
            content: str,
            metadata: dict[str, Any] | None,
        ) -> None:
            dt, ft = self._prepare_row(doc_id, source_type, doc_kind, title, content, metadata, now)
            doc_rows.append(dt)
            fts_rows.append(ft)

        # 1. 字段字典（l1_srs 与预留的 l2_537 各自严格绑定所属 source_type）
        for stype in ("l1_srs", "l2_537"):
            cat_file = Path(kdir) / "field_catalog" / stype / "v1.yaml"
            if not cat_file.exists():
                continue
            cat = load_field_catalog(stype, "v1", knowledge_dir=kdir)
            for fname, fspec in cat.fields.items():
                alias_txt = ", ".join(fspec.aliases)
                zh_part = f" ({fspec.zh_name})" if fspec.zh_name else ""
                body = (
                    f"字段: {fname}{zh_part} | 数据源: {stype} | 层级: {fspec.data_level} | "
                    f"物理角色: {fspec.physical_role} | 单位: {fspec.unit} | 状态: {fspec.status} | 别名: {alias_txt}"
                )
                _stage(
                    doc_id=f"field:{stype}:{fname}",
                    source_type=stype,
                    doc_kind="field_catalog",
                    title=f"{stype}.{fname} {fspec.zh_name}".strip(),
                    content=body,
                    metadata=fspec.model_dump(),
                )
            for aname, aspec in cat.array_families.items():
                zh_part = f" ({aspec.zh_name})" if aspec.zh_name else ""
                body = (
                    f"数组列族: {aname}{zh_part} | 长度: {aspec.length} | 存储: {aspec.storage} | "
                    f"层级: {aspec.data_level} | 单位: {aspec.unit}"
                )
                _stage(
                    doc_id=f"array:{stype}:{aname}",
                    source_type=stype,
                    doc_kind="array_family",
                    title=f"{stype}.{aname} {aspec.zh_name}".strip(),
                    content=body,
                    metadata=aspec.model_dump(),
                )

        # 2. 无线先验联动与物理硬边界
        dom_rels = load_domain_relations(kdir)
        for cr in dom_rels.get("coupling_rules", []):
            st = str(cr.get("source_type", "l1_srs")).lower()
            cid = str(cr["id"])
            _stage(
                doc_id=f"coupling_rule:{st}:{cid}",
                source_type=st,
                doc_kind="domain_relation",
                title=f"联动规则 {cr['metric_x']} <-> {cr['metric_y']}",
                content=str(cr.get("description", "")),
                metadata=cr,
            )

        # 3. SPF 特性生效规则
        spf = load_feature_rules("spf", kdir)
        if spf:
            st = str(spf.get("source_type", "l1_srs")).lower()
            chain_desc = " -> ".join(
                str(r.get("reason_zh", r.get("rule_id"))) for r in spf.get("prerequisite_chain", [])
            )
            _stage(
                doc_id=f"feature:{st}:spf",
                source_type=st,
                doc_kind="feature_rule",
                title=str(spf.get("name", "SPF 特性规则")),
                content=f"目标标志: {spf.get('target_field')} | 拆解链: {chain_desc}",
                metadata=spf,
            )

        # 4. 声明式 Playbooks（公共层 common）
        for pid, pbspec in load_all_playbooks(kdir).items():
            kw_str = ", ".join(pbspec.trigger_keywords)
            _stage(
                doc_id=f"playbook:common:{pid}",
                source_type="common",
                doc_kind="playbook",
                title=f"诊断剧本: {pbspec.name} ({pid})",
                content=f"{pbspec.description} | 触发词: {kw_str}",
                metadata=pbspec.model_dump(),
            )

        if doc_rows:
            doc_ids = [(r[0],) for r in doc_rows]
            with self.workspace._sqlite_conn() as conn:
                conn.executemany("DELETE FROM kb_fts WHERE doc_id = ?", doc_ids)
                conn.executemany(
                    """
                    INSERT INTO kb_documents (
                        doc_id, source_type, doc_kind, title, content,
                        fts_tokens, metadata_json, embedding_blob, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(doc_id) DO UPDATE SET
                        source_type=excluded.source_type,
                        doc_kind=excluded.doc_kind,
                        title=excluded.title,
                        content=excluded.content,
                        fts_tokens=excluded.fts_tokens,
                        metadata_json=excluded.metadata_json,
                        embedding_blob=excluded.embedding_blob,
                        updated_at=excluded.updated_at
                    """,
                    doc_rows,
                )
                conn.executemany(
                    "INSERT INTO kb_fts (doc_id, source_type, title, fts_tokens) VALUES (?, ?, ?, ?)",
                    fts_rows,
                )
        return len(doc_rows)

    def hybrid_search(
        self,
        query: str,
        source_type: str = "l1_srs",
        source_types: list[str] | None = None,
        top_k: int = 6,
        doc_kinds: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """执行分源强过滤（仅召回指定 source_types 与 common 命名空间）的 FTS5 + 向量 RRF 混合检索。"""
        with self.workspace._sqlite_conn() as conn:
            row_cnt = conn.execute("SELECT COUNT(*) FROM kb_documents").fetchone()[0]
        if int(row_cnt) == 0:
            self.sync_builtin_knowledge()

        req_sources = [s.lower().strip() for s in (source_types or [source_type]) if s and s.strip()]
        allowed_sources = tuple(dict.fromkeys(["common", *req_sources]))
        src_ph = ",".join("?" for _ in allowed_sources)

        q_tokens = _tokenize_for_fts(query)
        q_vec = compute_local_embedding(query)

        fts_ranks: dict[str, int] = {}
        with self.workspace._sqlite_conn() as conn:
            if q_tokens.strip():
                or_expr = " OR ".join(
                    f'"{tok}"' for tok in dict.fromkeys(q_tokens.split()) if tok
                )
                if or_expr:
                    fts_rows = conn.execute(
                        f"""
                        SELECT doc_id
                        FROM kb_fts
                        WHERE kb_fts MATCH ?
                          AND source_type IN ({src_ph})
                        ORDER BY rank
                        LIMIT 40
                        """,
                        (or_expr, *allowed_sources),
                    ).fetchall()
                    for rank_idx, r in enumerate(fts_rows, start=1):
                        fts_ranks[str(r["doc_id"])] = rank_idx

            kind_clause = ""
            params: list[Any] = list(allowed_sources)
            if doc_kinds:
                ph = ",".join("?" for _ in doc_kinds)
                kind_clause = f" AND doc_kind IN ({ph})"
                params.extend(doc_kinds)

            cand_rows = conn.execute(
                f"""
                SELECT doc_id, source_type, doc_kind, title, content, metadata_json, embedding_blob
                FROM kb_documents
                WHERE source_type IN ({src_ph}){kind_clause}
                """,
                tuple(params),
            ).fetchall()

        if not cand_rows:
            return []

        doc_map: dict[str, dict[str, Any]] = {}
        vec_scores: list[tuple[str, float]] = []
        for r in cand_rows:
            did = str(r["doc_id"])
            emb = np.frombuffer(r["embedding_blob"], dtype=np.float32)
            sim = float(np.dot(q_vec, emb)) if emb.size == q_vec.size else 0.0
            vec_scores.append((did, sim))
            doc_map[did] = {
                "doc_id": did,
                "source_type": r["source_type"],
                "doc_kind": r["doc_kind"],
                "title": r["title"],
                "content": r["content"],
                "metadata": json.loads(r["metadata_json"]),
                "vector_similarity": round(sim, 4),
            }

        vec_scores.sort(key=lambda x: x[1], reverse=True)
        vec_ranks = {did: idx for idx, (did, _) in enumerate(vec_scores, start=1)}

        rrf_k = 60.0
        scored_docs: list[dict[str, Any]] = []
        for did, info in doc_map.items():
            score = 0.0
            if did in fts_ranks:
                score += 1.2 / (rrf_k + fts_ranks[did])
            if did in vec_ranks and info["vector_similarity"] > 0.05:
                score += 1.0 / (rrf_k + vec_ranks[did])
            if score > 0:
                item = dict(info)
                item["rrf_score"] = round(score, 6)
                item["matched_by_fts"] = did in fts_ranks
                scored_docs.append(item)

        scored_docs.sort(
            key=lambda d: (d["rrf_score"], d["vector_similarity"]),
            reverse=True,
        )
        return scored_docs[: max(1, top_k)]


def search_knowledge_base(
    workspace: Workspace,
    query: str,
    source_type: str = "l1_srs",
    top_k: int = 6,
    doc_kinds: list[str] | None = None,
    source_types: list[str] | None = None,
) -> ToolArtifact:
    """混合知识检索底层兼容入口（产出 evidence_type='knowledge_retrieval'）。"""
    ks = KnowledgeStore(workspace)
    eff_sources = [s.lower() for s in (source_types or [source_type])]
    hits = ks.hybrid_search(
        query=query,
        source_type=eff_sources[0] if eff_sources else "l1_srs",
        source_types=eff_sources,
        top_k=top_k,
        doc_kinds=doc_kinds,
    )
    summary = {
        "query": query,
        "source_types_filter": eff_sources,
        "asset_types_filter": doc_kinds,
        "hit_count": len(hits),
        "hits": [
            {
                "doc_id": h["doc_id"],
                "source_type": h["source_type"],
                "doc_kind": h["doc_kind"],
                "title": h["title"],
                "content": h["content"],
                "rrf_score": h["rrf_score"],
            }
            for h in hits
        ],
    }
    sem_fp = compute_semantic_fingerprint(
        tool_name="search_knowledge",
        evidence_type="knowledge_retrieval",
        extra_semantic_key=f"q={query.strip().lower()}|src={','.join(sorted(eff_sources))}",
    )
    store = ArtifactStore(workspace)
    return store.save_artifact(
        tool_name="search_knowledge",
        evidence_type="knowledge_retrieval",
        grain="record",
        coverage_status="complete",
        query_params={
            "query": query,
            "source_types": sorted(eff_sources),
            "top_k": top_k,
            "asset_types": sorted(doc_kinds) if doc_kinds else None,
        },
        summary_dict=summary,
        row_count=len(hits),
        semantic_fingerprint=sem_fp,
        reuse_cached=False,
    )
