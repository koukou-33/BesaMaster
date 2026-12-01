"""6. search_knowledge（v5.1 正交工具 #6）：
分源 Hybrid RAG 知识检索工具：融合 SQLite FTS5 (BM25) 与轻量确定性向量余弦相似度，
按当前挂载 source_types 严格过滤检索字段语义、物理角色、Playbook 剧本、特性规则与历史案例。
"""

from __future__ import annotations

from srs_agent.data.workspace import Workspace
from srs_agent.knowledge.store import search_knowledge_base
from srs_agent.schemas import ToolArtifact


def search_knowledge(
    workspace: Workspace,
    query: str,
    asset_types: list[str] | None = None,
    source_types: list[str] | None = None,
    top_k: int = 6,
) -> ToolArtifact:
    """正交工具 #6：按挂载数据源命名空间与资产类型执行混合知识检索（产出 evidence_type='knowledge_retrieval'）。"""
    if not source_types:
        mounted = {
            st.lower()
            for r in workspace.list_runs()
            for st in r.source_types
        }
        eff_sources = sorted(mounted) if mounted else ["l1_srs"]
    else:
        eff_sources = [s.lower().strip() for s in source_types if s and s.strip()]

    return search_knowledge_base(
        workspace=workspace,
        query=query,
        source_type=eff_sources[0] if eff_sources else "l1_srs",
        source_types=eff_sources,
        top_k=max(1, int(top_k)),
        doc_kinds=asset_types,
    )
