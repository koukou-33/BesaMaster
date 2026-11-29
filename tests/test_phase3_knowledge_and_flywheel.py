"""Phase 3 端到端单元测试：
1. SQLite FTS5 + 轻量向量混合检索与 source_type 强命名空间隔离（l2_537 绝不污染 l1_srs）；
2. 多模态图表对比在纯文本模式下无损降级为 6 维波形特征 + 结构化形态描述；
3. 探索模式未知问题只交 FACT_ONLY 数据 -> 专家一键固化 crystallize_experience -> 乐观锁审核 approve -> 新 Playbook 免改代码二次提问自动命中 -> revoke 下线；
4. HTML 鼠标框选双区间驱动定向子群差异扫描。
"""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any

import pytest

from srs_agent.agent.graph import DiagnosticEngine
from srs_agent.config import Settings
from srs_agent.data.etl_srs import ingest_srs_csv
from srs_agent.data.workspace import Workspace, make_run_mount
from srs_agent.knowledge.crystallizer import ExperienceCrystallizer
from srs_agent.knowledge.playbook import load_all_playbooks
from srs_agent.knowledge.store import KnowledgeStore, search_knowledge_base
from srs_agent.tools import (
    compare_visual_charts,
    detect_change_points,
    scan_subgroup_divergence,
)
from tests.conftest import PROJECT_ROOT, write_synthetic_4186_csv


def test_hybrid_search_strict_source_type_isolation(temp_workspace: Workspace) -> None:
    ks = KnowledgeStore(temp_workspace)
    synced = ks.sync_builtin_knowledge()
    assert synced > 20

    # 注入一条属于 l2_537 的同名异义字段文档
    ks.upsert_document(
        doc_id="field:l2_537:s537_mcs_sched",
        source_type="l2_537",
        doc_kind="field_catalog",
        title="l2_537.mcsIndex L2调度阶数",
        content="537 调度跟踪专属字段 mcsIndex 与上下行 RB 分配",
        metadata={"source_type": "l2_537"},
    )

    # 在 l1_srs 命名空间下检索，严禁召回 l2_537 专属文档
    l1_hits = ks.hybrid_search("537 调度跟踪专属字段 mcsIndex", source_type="l1_srs", top_k=10)
    assert all(h["source_type"] in ("l1_srs", "common") for h in l1_hits)

    # 在 l2_537 命名空间下检索，应准确召回该文档且不混入 l1_srs 专属文档
    l2_hits = ks.hybrid_search("537 调度跟踪专属字段 mcsIndex", source_type="l2_537", top_k=5)
    assert any(h["doc_id"] == "field:l2_537:s537_mcs_sched" for h in l2_hits)
    assert all(h["source_type"] in ("l2_537", "common") for h in l2_hits)

    # 验证中文别名混合检索召回 usrRsrp / srsMaxTmDelay
    art = search_knowledge_base(temp_workspace, query="最大时延扩展 DS 信号强度", source_type="l1_srs")
    doc_ids = [h["doc_id"] for h in art.summary_dict["hits"]]
    assert "field:l1_srs:srsMaxTmDelay" in doc_ids


def test_exploratory_fact_only_to_crystallize_flywheel_and_box_select(
    tmp_path: Path,
    real_4186_headers: list[str],
) -> None:
    # 复制独立知识目录避免单测修改 Git 跟踪的 knowledge_assets/
    temp_kdir = tmp_path / "knowledge_copy"
    shutil.copytree(PROJECT_ROOT / "knowledge_assets", temp_kdir)
    load_all_playbooks.cache_clear()

    ws = Workspace(
        Settings(
            SRS_WORKSPACE_DIR=tmp_path / "ws_p3",
            SRS_DUCKDB_TEMP_DIR=tmp_path / "ws_p3" / "tmp",
            SRS_KNOWLEDGE_DIR=temp_kdir,
        )
    )

    rows: list[dict[int | str, Any]] = []
    for k in range(28):
        in_b2 = k >= 14
        rows.append(
            {
                "uwTtiCnt1": 1 + k,
                "frmNum": k,
                "crnti": 6100,
                "ueLayerNum": 4 if (k % 2 == 0) else 2,
                "resourceId": 0,
                "usrRsrp": -86.0 if in_b2 else -95.0,
                "preSinr": 16.0 if in_b2 else 10.0,
            }
        )
    csv_p = write_synthetic_4186_csv(tmp_path / "p3.csv", real_4186_headers, rows)
    ingest_srs_csv(csv_p, make_run_mount("p3_run", "exp_p3"), ws)
    runs = ws.list_runs(["p3_run"])

    # 1. 首次提出完全未知的新场景问句 -> 走探索模式，强制输出 FACT_ONLY_NEED_EXPERT
    eng1 = DiagnosticEngine(ws, offline_mode=True)
    r1 = eng1.run_diagnosis("排查特殊走廊驻波综合现象", runs=runs)
    assert r1["context"]["execution_mode"] == "EXPLORATORY"
    assert r1["final_report"]["output_mode"] == "FACT_ONLY_NEED_EXPERT"
    assert r1["final_report"]["direct_answer"] is None

    # 2. 研发专家补充人工结论，生成 DRAFT 案例并衍生新剧本 corridor_standing_wave
    cryst = ExperienceCrystallizer(ws)
    draft = cryst.crystallize_experience(
        analysis_id=r1["analysis_id"],
        expert_conclusion="走廊驻波导致特定位置 RSRP 与 SINR 呈周期性阶跃，需核查窗口序列。",
        title="走廊驻波综合排查",
        propose_playbook_id="corridor_standing_wave",
        trigger_keywords=["走廊驻波"],
    )
    assert draft.status == "DRAFT"
    assert draft.revision == 1

    # 未审核通过前严禁出现在混合检索结果中
    ks = KnowledgeStore(ws)
    assert not any(
        h["doc_kind"] == "approved_case"
        for h in ks.hybrid_search("走廊驻波", source_type="l1_srs")
    )

    # 乐观锁防并发覆盖校验：错误的 revision 必须抛异常
    with pytest.raises(ValueError, match="Revision conflict"):
        cryst.review_case(draft.case_id, expected_revision=99, decision="approve", reviewer="lead")

    # 3. 审核通过 (approve)：自动写入 case.md + playbooks/corridor_standing_wave.yaml 并建立检索索引
    approved = cryst.review_case(
        draft.case_id,
        expected_revision=1,
        decision="approve",
        reviewer="lead_engineer",
        note="Verified against field corridor test",
    )
    assert approved.status == "APPROVED"
    assert approved.revision == 2
    assert (temp_kdir / "playbooks" / "corridor_standing_wave.yaml").exists()
    assert (temp_kdir / "cases" / draft.case_id / "case.md").exists()
    assert any(
        h["doc_kind"] == "approved_case"
        for h in ks.hybrid_search("走廊驻波", source_type="l1_srs")
    )

    # 4. 免改代码二次提问同一类问题：自动命中新固化的 Playbook 产出 CONCLUSIVE 报告！
    eng2 = DiagnosticEngine(ws, offline_mode=True)
    r2 = eng2.run_diagnosis("请帮我分析走廊驻波现象", runs=runs)
    assert r2["context"]["execution_mode"] == "PLAYBOOK"
    assert r2["context"]["matched_playbook_id"] == "corridor_standing_wave"
    assert r2["final_report"]["output_mode"] == "CONCLUSIVE"

    # 5. 验证 revoke 撤回后立即从检索下线
    revoked = cryst.review_case(
        draft.case_id,
        expected_revision=2,
        decision="revoke",
        reviewer="lead_engineer",
        note="Superseded",
    )
    assert revoked.status == "REVOKED"
    assert not any(
        h["doc_kind"] == "approved_case"
        for h in ks.hybrid_search("走廊驻波", source_type="l1_srs")
    )

    # 6. 验证视觉对比工具 6 维无损降级与 HTML 框选双区间子群扫描
    cp1 = detect_change_points(ws, run_id="p3_run", metric="usrRsrp")
    cp2 = detect_change_points(ws, run_id="p3_run", metric="preSinr")
    vis_art = compare_visual_charts(ws, cp1.artifact_id, cp2.artifact_id)
    assert vis_art.summary_dict["execution_mode"] == "deterministic_6d_fallback"
    assert "均值=" in vis_art.summary_dict["caption_a"]

    box_sub = scan_subgroup_divergence(
        ws,
        metric="usrRsrp",
        run_id="p3_run",
        window_a=(0, 280),
        window_b=(280, 560),
        min_samples=4,
    )
    assert box_sub.summary_dict["evaluated_subgroups_count"] >= 2
    load_all_playbooks.cache_clear()
