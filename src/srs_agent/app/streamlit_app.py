"""Streamlit 开发者工作台（streamlit_app.py）：
集成混合文件/文件夹容错流式导入、自然语言闭环诊断与 HITL 恢复、内嵌全量 WebGL (Scattergl) 图表与框选区间深挖、以及混合知识检索与经验飞轮审核。
"""

from __future__ import annotations

from pathlib import Path

import streamlit as st
import streamlit.components.v1 as components

from srs_agent.agent.graph import DiagnosticEngine
from srs_agent.agent.nl_intent import auto_mount_paths_from_prompt, infer_udt_stitching_intent
from srs_agent.config import get_settings
from srs_agent.data.etl_srs import ingest_srs_inputs
from srs_agent.data.workspace import Workspace, make_run_mount
from srs_agent.knowledge.crystallizer import ExperienceCrystallizer
from srs_agent.knowledge.store import KnowledgeStore
from srs_agent.schemas import ScopeFilter, sanitize_json_value
from srs_agent.tools import (
    detect_change_points,
    explain_result,
    inspect_datasets_and_schema,
    scan_subgroup_divergence,
)


def render_workbench() -> None:
    st.set_page_config(
        page_title="5G NR SRS 基带智能诊断工作台 (v4.7)",
        layout="wide",
    )
    st.title("5G NR SRS 基带智能诊断工作台 (v4.7)")

    ws_dir_input = st.sidebar.text_input(
        "本地工作区路径 (SRS_WORKSPACE_DIR)",
        value=str(get_settings().workspace_dir),
    )
    ws = Workspace(get_settings(workspace_dir=ws_dir_input))
    runs = ws.list_runs()
    run_ids = [r.run_id for r in runs]

    st.sidebar.markdown(f"**已挂载轮次数**: `{len(runs)}`")
    offline_toggle = st.sidebar.checkbox(
        "离线确定性编排模式 (不调远程模型 API)",
        value=not ws.settings.has_live_llm_config,
    )

    tab_ingest, tab_diag, tab_chart, tab_kb = st.tabs(
        [
            "1. 数据导入与画像",
            "2. 智能闭环诊断 (LangGraph)",
            "3. 全量 WebGL 图表与框选深挖",
            "4. 知识检索与经验飞轮",
        ]
    )

    # --- Tab 1: 数据导入与 Schema 画像 ---
    with tab_ingest:
        st.subheader("挂载 NR_SRS 宽表数据（支持单/多文件路径与外场文件夹混合输入）")
        col1, col2, col3, col4 = st.columns(4)
        exp_id = col1.text_input("Experiment ID", value="exp_01")
        new_run_id = col2.text_input("Run ID", value="run_01")
        arm_val = col3.selectbox("Arm 分组", options=["SINGLE", "A", "B", "BATCH"])
        rep_val = col4.number_input("Repetition", min_value=1, value=1, step=1)

        input_paths_raw = st.text_area(
            "本地 CSV 文件或文件夹路径（每行或分号分隔一个路径，支持混合传入）",
            value=str(Path(__file__).resolve().parents[3] / "NR_SRS_05-26_17-22-05.csv"),
            height=80,
        )
        opt1, opt2 = st.columns([1, 2])
        rec_flag = opt1.checkbox("递归扫描子文件夹", value=True)
        glob_in = opt2.text_input("可选：文件夹自定义匹配通配符 (留空默认匹配 NR_SRS*.csv)", value="")

        if st.button("执行容错流式 ETL 导入"):
            raw_list = [
                seg.strip()
                for line in input_paths_raw.splitlines()
                for seg in line.split(";")
                if seg.strip()
            ]
            mount = make_run_mount(
                run_id=new_run_id,
                experiment_id=exp_id,
                arm=arm_val,  # type: ignore[arg-type]
                repetition=int(rep_val),
                input_paths=raw_list,
            )
            batch_res = ingest_srs_inputs(
                input_paths=raw_list,
                run_mount=mount,
                workspace=ws,
                recursive=rec_flag,
                glob_pattern=glob_in.strip() or None,
            )
            if batch_res.run_status == "READY":
                st.success(
                    f"导入完成：run={batch_res.run_id} (status=READY), 成功文件数={len(batch_res.ingested_files)}"
                )
            elif batch_res.run_status == "PARTIAL_READY":
                st.warning(
                    f"部分成功：run={batch_res.run_id} (status=PARTIAL_READY), "
                    f"健康文件={len(batch_res.ingested_files)}, 隔离损坏文件={len(batch_res.failed_files)}"
                )
            else:
                st.error(f"导入失败：run={batch_res.run_id} (status=FAILED)")
            st.json(
                sanitize_json_value(
                    {
                        "run_id": batch_res.run_id,
                        "run_status": batch_res.run_status,
                        "ingested_files": [s.__dict__ for s in batch_res.ingested_files],
                        "failed_files": batch_res.failed_files,
                        "deduplicated_paths": batch_res.deduplicated_paths,
                    }
                )
            )

        if run_ids:
            st.divider()
            sel_inspect_runs = st.multiselect("查看已挂载轮次画像", options=run_ids, default=run_ids[:2])
            if st.button("刷新 Schema 与覆盖窗口画像") and sel_inspect_runs:
                schema_art = inspect_datasets_and_schema(ws, run_ids=sel_inspect_runs)
                st.json(sanitize_json_value(schema_art.summary_dict))

    # --- Tab 2: 智能闭环诊断与 HITL 恢复 ---
    with tab_diag:
        st.subheader("自然语言对话诊断（支持直接写本地路径自动导入 + UDT 单用户重接拼接）")
        sel_runs = st.multiselect(
            "选择已挂载轮次（若下方提问中直接写了目录/文件路径如 D:/Tmp，将自动导入并挂载，无需手选）",
            options=run_ids,
            default=run_ids[:1],
        )
        c_cell, c_rnti, c_slot, c_udt = st.columns(4)
        f_cell = c_cell.text_input("限定小区 logicCellId (可选)", value="")
        f_rnti = c_rnti.text_input("限定用户 C-RNTI (可选)", value="")
        f_slot = c_slot.text_input("限定时隙窗 start:end (可选)", value="")
        udt_override = c_udt.checkbox("强制开启 UDT 跨 C-RNTI 重接拼接", value=False)

        question = st.text_area(
            "输入自然语言诊断问题",
            value="我在D:/Tmp下放置了一份数据，是一个用户的所有数据，分析其TA在这段时间中的变化",
        )
        if st.button("启动闭环诊断"):
            auto_out = auto_mount_paths_from_prompt(question, ws)
            if auto_out.runs:
                mounts = auto_out.runs
                st.info(f"已从自然语言自动识别并挂载路径 `{auto_out.detected_paths}` -> `run={mounts[0].run_id}`")
            else:
                mounts = ws.list_runs(sel_runs) if sel_runs else []

            if not mounts:
                st.error("未找到可用数据轮次：请在问题中提供真实存在的本地目录/文件路径，或先在页签 1 导入。")
            else:
                slot_tuple = None
                if ":" in f_slot:
                    p = f_slot.split(":")
                    slot_tuple = (int(p[0]), int(p[1]))
                use_udt = udt_override or infer_udt_stitching_intent(question)
                if use_udt:
                    st.info("已启用 UDT 单用户模式：跨重接 C-RNTI 按统一 radio_slot 串联连续轨迹。")
                scope = ScopeFilter(
                    logic_cell_ids=[int(f_cell)] if f_cell.strip() else None,
                    crntis=[int(f_rnti)] if f_rnti.strip() else None,
                    slot_range=slot_tuple,
                    stitch_across_crnti=use_udt,
                )
                eng = DiagnosticEngine(ws, offline_mode=offline_toggle)
                out = eng.run_diagnosis(question=question, runs=mounts, scope=scope)
                st.session_state["last_diagnosis"] = out

        last_diag = st.session_state.get("last_diagnosis")
        if last_diag:
            st.caption(f"Analysis ID: `{last_diag['analysis_id']}` | Status: `{last_diag['status']}`")
            if last_diag["status"] == "INTERRUPTED":
                st.warning(f"需要人工确认：{last_diag['interrupt'].get('question')}")
                reply_val = st.text_input("输入确认回复以从 SqliteSaver 断点恢复")
                if st.button("恢复执行") and reply_val:
                    eng = DiagnosticEngine(ws, offline_mode=offline_toggle)
                    resumed = eng.resume_diagnosis(last_diag["analysis_id"], reply_val)
                    st.session_state["last_diagnosis"] = resumed
                    st.rerun()
            elif last_diag.get("final_report"):
                st.markdown(last_diag["final_report"]["rendered_markdown"])

    # --- Tab 3: 全量 WebGL 图表内嵌与框选区间深挖 ---
    with tab_chart:
        st.subheader("独立 WebGL (Scattergl) 全量折线图与框选回查")
        if run_ids:
            c1, c2 = st.columns(2)
            chart_run = c1.selectbox("选择轮次", options=run_ids)
            chart_metric = c2.text_input("选择绑定的时序指标", value="usrRsrp")
            if st.button("生成/加载全量分线 WebGL 图表"):
                cp_art = detect_change_points(ws, run_id=chart_run, metric=chart_metric)
                st.session_state["active_chart_html"] = cp_art.chart_html_path
                st.session_state["active_chart_art_id"] = cp_art.artifact_id

            html_p = st.session_state.get("active_chart_html")
            if html_p and Path(html_p).exists():
                st.info(f"当前内嵌全量交互图表：`{html_p}`（支持滚轮无损放大、点击溯源与右上角 Box Select 框选）")
                components.html(Path(html_p).read_text(encoding="utf-8"), height=660, scrolling=True)

            st.divider()
            st.markdown("#### 框选区间 / 单点毫秒级深挖回调")
            d1, d2, d3 = st.columns(3)
            rec_id_in = d1.text_input("按 record_id 单点回查", value="")
            box_a_in = d2.text_input("区间 A (start:end，用于 a2 vs b2 对比)", value="")
            box_b_in = d3.text_input("区间 B (start:end，用于 a2 vs b2 对比)", value="")

            if st.button("执行单点原始宽表回查 (<100ms)") and rec_id_in.strip():
                drill = explain_result(ws, record_id=int(rec_id_in.strip()))
                st.json(sanitize_json_value(drill))

            if st.button("对框选双区间执行子群差异扫描 (a2 vs b2)") and ":" in box_a_in and ":" in box_b_in:
                wa = tuple(int(x) for x in box_a_in.split(":"))
                wb = tuple(int(x) for x in box_b_in.split(":"))
                sub_art = scan_subgroup_divergence(
                    ws,
                    metric=chart_metric,
                    run_id=chart_run,
                    window_a=(wa[0], wa[1]),
                    window_b=(wb[0], wb[1]),
                    min_samples=3,
                )
                st.json(sanitize_json_value(sub_art.summary_dict))

    # --- Tab 4: 混合知识检索与经验飞轮固化 ---
    with tab_kb:
        st.subheader("分源强过滤混合检索 (FTS5 + Vector RRF)")
        ks = KnowledgeStore(ws)
        k1, k2 = st.columns([3, 1])
        kb_q = k1.text_input("输入检索词（字段别名 / 物理规则 / 历史案例）", value="SPF 未生效 门限")
        kb_src = k2.selectbox("数据源命名空间隔离", options=["l1_srs", "l2_537"])
        if st.button("检索知识库"):
            hits = ks.hybrid_search(kb_q, source_type=kb_src)
            st.json(sanitize_json_value(hits))

        st.divider()
        st.subheader("一键经验固化与人工审核状态机")
        cryst = ExperienceCrystallizer(ws)
        f1, f2 = st.columns(2)
        ana_id_in = f1.text_input(
            "待固化的 Analysis ID",
            value=(st.session_state.get("last_diagnosis") or {}).get("analysis_id", ""),
        )
        pb_prop_in = f2.text_input("可选：衍生新 Playbook ID（免改代码自进化）", value="")
        conclusion_in = st.text_area("研发专家确认结论与成立条件")
        if st.button("生成待审核案例草稿 (DRAFT)") and ana_id_in and conclusion_in:
            draft = cryst.crystallize_experience(
                analysis_id=ana_id_in.strip(),
                expert_conclusion=conclusion_in.strip(),
                propose_playbook_id=pb_prop_in.strip() or None,
            )
            st.success(f"已创建草稿：{draft.case_id} (status={draft.status}, rev={draft.revision})")

        cases = cryst.list_cases()
        if cases:
            st.markdown("##### 案例审核队列")
            for c in cases[:10]:
                st.write(
                    f"- `{c.case_id}` | **{c.title}** | 状态: `{c.status}` | rev=`{c.revision}` | 来源分析: `{c.analysis_id}`"
                )
                if c.status == "DRAFT" and st.button(
                    f"审核通过并发布入库 ({c.case_id})", key=f"app_{c.case_id}"
                ):
                    cryst.review_case(
                        c.case_id,
                        c.revision,
                        "approve",
                        reviewer="expert_ui",
                        note="Approved via workbench",
                    )
                    st.rerun()


if __name__ == "__main__":
    render_workbench()
