"""Jinja2 确定性报告渲染器（CONCLUSIVE / FACT_ONLY_NEED_EXPERT / PARTIAL_BUDGET）。"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from jinja2 import Environment, FileSystemLoader

from srs_agent.schemas import AnalysisContext, FinalReport, OutputMode, ToolArtifact, VerifiedClaim


def build_deterministic_claims_from_artifacts(
    artifacts: list[ToolArtifact],
) -> list[VerifiedClaim]:
    """直接从已落盘核验的 ToolArtifact 摘要生成零幻觉基础断言（无模型时可独立成文，有模型时作为保底）。"""
    claims: list[VerifiedClaim] = []
    seq = 1

    for art in artifacts:
        sd = art.summary_dict
        aid = art.artifact_id

        if art.evidence_type == "schema_overview":
            l1 = sd.get("sources", {}).get("L1_SRS", {})
            files = l1.get("files", [])
            active_cnt = l1.get("active_main_columns_count", 0)
            drop_cnt = l1.get("dropped_all_null_count", 0)
            audit_tot = l1.get("structure_audit_totals", {})
            short_cnt = int(audit_tot.get("short_row_cnt", 0))
            rej_cnt = int(audit_tot.get("rejected_row_cnt", 0))
            extra_note = ""
            if short_cnt > 0 or rej_cnt > 0:
                extra_note = f"（短行补空 {short_cnt} 行，损坏拒收 {rej_cnt} 行）"
            stmt = (
                f"已挂载 {len(files)} 份 L1_SRS 数据文件（共 {art.row_count} 行）{extra_note}，"
                f"保留非空主表字段 {active_cnt} 列，裁剪全空列 {drop_cnt} 列，覆盖状态为 {art.coverage_status}。"
            )
            claims.append(
                VerifiedClaim(
                    claim_id=f"clm_{seq:03d}",
                    evidence_kind="fact",
                    artifact_ids=[aid],
                    statement=stmt,
                    metrics={
                        "row_count": art.row_count,
                        "active_cols": active_cnt,
                        "dropped_cols": drop_cnt,
                        "short_row_cnt": short_cnt,
                        "rejected_row_cnt": rej_cnt,
                    },
                )
            )
            seq += 1

        elif art.evidence_type == "ab_main_diff":
            metric = sd.get("metric", "")
            unit = sd.get("unit", "raw")
            main_d = sd.get("ab_main_diff", {})
            dm = main_d.get("delta_mean_b_minus_a")
            strat_d = sd.get("ab_stratified_diff", {}).get("stratified_weighted_delta")
            conf = sd.get("ab_confounder_check", {})
            warn_txt = "发现背景混杂差异告警" if conf.get("has_confounder_warning") else "背景混杂指标均衡"
            stmt = (
                f"指标 `{metric}` ({unit}) 的 B-A 整体均值变化为 {dm}，"
                f"RSRP 共同支持域分层加权差异为 {strat_d}（{warn_txt}）。"
            )
            claims.append(
                VerifiedClaim(
                    claim_id=f"clm_{seq:03d}",
                    evidence_kind="fact",
                    artifact_ids=[aid],
                    statement=stmt,
                    metrics={"delta_mean": dm, "stratified_weighted_delta": strat_d},
                    units={str(metric): str(unit)},
                )
            )
            seq += 1

        elif art.evidence_type == "changepoint_scan":
            metric = sd.get("metric", "")
            cp_cnt = int(sd.get("change_point_count", 0))
            s_cnt = int(sd.get("series_count", 0))
            tops = sd.get("top_change_points", [])
            udt_flag = bool(sd.get("udt_stitched", False))
            udt_prefix = ""
            extra_udt_metrics: dict[str, Any] = {}
            if udt_flag:
                rnti_cnt = int(sd.get("distinct_crnti_count", 0))
                rec_cnt = int(sd.get("reconnection_count", 0))
                udt_prefix = (
                    f"已开启 UDT 单用户模式跨 {rnti_cnt} 个 C-RNTI 拼接连续轨迹（检出 {rec_cnt} 次重接切换），"
                )
                extra_udt_metrics = {
                    "distinct_crnti_count": rnti_cnt,
                    "reconnection_count": rec_cnt,
                }
            wf_map = sd.get("series_waveforms", {})
            wf_note = ""
            if wf_map:
                first_wf = next(iter(wf_map.values()))
                if first_wf.get("min_val") is not None and first_wf.get("max_val") is not None:
                    wf_note = (
                        f"（首序列范围 [{first_wf['min_val']}, {first_wf['max_val']}]，"
                        f"均值={first_wf['mean']}，斜率={first_wf['slope_per_sec']}/s）"
                    )
            if tops:
                t0 = tops[0]
                stmt = (
                    f"{udt_prefix}按 `{sd.get('data_level')}` 分线（共 {s_cnt} 条序列）扫描 `{metric}`{wf_note}，"
                    f"检出 {cp_cnt} 处显著突变，首位突变位于 radio_slot={t0['change_slot']} "
                    f"（类型={t0['kind']}，均值变化={t0['delta_mean']}，z={t0['z_score']}）。"
                )
                metrics_map: dict[str, Any] = {
                    "change_point_count": cp_cnt,
                    "top_change_slot": t0["change_slot"],
                    "delta_mean": t0["delta_mean"],
                    **extra_udt_metrics,
                }
            else:
                stmt = (
                    f"{udt_prefix}按 `{sd.get('data_level')}` 分线（共 {s_cnt} 条序列）扫描 `{metric}`{wf_note}，"
                    f"未检出超阈值突变点。"
                )
                metrics_map = {"change_point_count": 0, "series_count": s_cnt, **extra_udt_metrics}
            claims.append(
                VerifiedClaim(
                    claim_id=f"clm_{seq:03d}",
                    evidence_kind="fact",
                    artifact_ids=[aid],
                    statement=stmt,
                    metrics=metrics_map,
                )
            )
            seq += 1

        elif art.evidence_type == "subgroup_divergence_scan":
            metric = sd.get("metric", "")
            subs = sd.get("top_divergent_subgroups", [])
            if subs:
                top = subs[0]
                stmt = (
                    f"多维子群扫描在 `{metric}` 上捕获最显著差异切片 `{top['subgroup']}`："
                    f"均值由 {top['mean_a']} 变为 {top['mean_b']}（Δ={top['delta_mean']}），"
                    f"P99 由 {top['p99_a']} 变为 {top['p99_b']}，一阶差分抖动由 {top['jitter_a']} 变为 {top['jitter_b']} "
                    f"（效应量得分={top['effect_score']}）。"
                )
                claims.append(
                    VerifiedClaim(
                        claim_id=f"clm_{seq:03d}",
                        evidence_kind="fact",
                        artifact_ids=[aid],
                        statement=stmt,
                        metrics={
                            "effect_score": top["effect_score"],
                            "delta_mean": top["delta_mean"],
                        },
                    )
                )
                seq += 1

        elif art.evidence_type == "metric_coupling_analysis":
            mx, my = sd.get("metric_x"), sd.get("metric_y")
            rho = sd.get("spearman_zero_lag")
            yard = sd.get("expectation_yardstick", {})
            t3 = yard.get("tier3_first_principles", {})
            kind = (
                "principle_inference"
                if t3.get("status") == "CONSISTENT_WITH_PRINCIPLE"
                else "statistical_association"
            )
            stmt = (
                f"`{mx}` 与 `{my}` 配对样本 {sd.get('paired_count')} 条，零时滞 Spearman ρ={rho}，"
                f"前后半段均值变化 Δx={sd.get('delta_x_second_vs_first_half')}、Δy={sd.get('delta_y_second_vs_first_half')}；"
                f"预期标尺判定：{t3.get('status')}（{t3.get('explanation')}）。"
            )
            claims.append(
                VerifiedClaim(
                    claim_id=f"clm_{seq:03d}",
                    evidence_kind=kind,  # type: ignore[arg-type]
                    artifact_ids=[aid],
                    statement=stmt,
                    metrics={"paired_count": sd.get("paired_count"), "spearman_zero_lag": rho},
                )
            )
            seq += 1

        elif art.evidence_type == "activation_summary":
            metric = sd.get("metric", "")
            act = sd.get("activation_summary", {})
            rec_lv = act.get("record_level", {})
            cyc_lv = act.get("cycle_dedup_level", {})
            seg_lv = act.get("segment_level", {})
            off_bd = sd.get("off_group_breakdown", {})

            if art.coverage_status in ("partial", "unknown"):
                stmt = (
                    f"指标 `{metric}` 处于 `{art.coverage_status}` 覆盖状态（禁报精确总体占比）："
                    f"已观察下界 TRUE={rec_lv.get('observed_lower_bound_cnt')} 条、"
                    f"FALSE={rec_lv.get('false_cnt')} 条、流控剔除={rec_lv.get('flow_dropped_cnt')} 条。"
                )
                metrics_act: dict[str, Any] = {
                    "observed_true_cnt": rec_lv.get("observed_lower_bound_cnt"),
                    "false_cnt": rec_lv.get("false_cnt"),
                }
            else:
                stmt = (
                    f"指标 `{metric}` 在完整覆盖下的精确占比：条目级={rec_lv.get('exact_ratio')}，"
                    f"轮发周期去重级={cyc_lv.get('exact_ratio')}，连接段级={seg_lv.get('exact_ratio')}；"
                    f"未生效样本残余未解释占比={off_bd.get('residual_unexplained_ratio')}。"
                )
                metrics_act = {
                    "record_exact_ratio": rec_lv.get("exact_ratio"),
                    "cycle_exact_ratio": cyc_lv.get("exact_ratio"),
                }
            claims.append(
                VerifiedClaim(
                    claim_id=f"clm_{seq:03d}",
                    evidence_kind="fact",
                    artifact_ids=[aid],
                    statement=stmt,
                    metrics=metrics_act,
                )
            )
            seq += 1

    return claims


def render_final_report(
    context: AnalysisContext,
    output_mode: OutputMode,
    stop_reason: str,
    claims: list[VerifiedClaim],
    artifacts: list[ToolArtifact],
    direct_answer: str | None = None,
    boundary_and_gaps: list[str] | None = None,
    code_handoff_payload: dict[str, Any] | None = None,
    suggested_expert_actions: list[str] | None = None,
) -> FinalReport:
    """使用 Jinja2 模板将已通过核验的结构化断言渲染为确定性 Markdown 报告。"""
    # FACT_ONLY 模式下强制关闭直接归因回答
    effective_direct = None if output_mode != "CONCLUSIVE" else direct_answer

    run_desc = (
        ", ".join(
            f"{r.run_id}({r.arm}{',' + r.status if r.status != 'READY' else ''})"
            for r in context.runs
        )
        or "none"
    )
    chart_paths = [a.chart_html_path for a in artifacts if a.chart_html_path]

    cov_set = {a.coverage_status for a in artifacts}
    has_partial_run = any(r.status != "READY" for r in context.runs)
    if "partial" in cov_set or has_partial_run:
        overall_cov = "partial"
    elif "unknown" in cov_set and "complete" not in cov_set:
        overall_cov = "unknown"
    else:
        overall_cov = "complete"

    subgroup_rows: list[dict[str, Any]] = []
    for a in artifacts:
        if a.evidence_type == "subgroup_divergence_scan":
            subgroup_rows = list(a.summary_dict.get("top_divergent_subgroups", []))[:5]
            break

    drill_cmds: list[str] = []
    for a in artifacts:
        if a.evidence_type in ("subgroup_divergence_scan", "changepoint_scan"):
            drill_cmds.append(
                f"查看 `{a.artifact_id}` 极值原始行：`srs-agent explain --artifact {a.artifact_id} --role top_outliers --limit 5`"
            )
        if a.chart_html_path:
            drill_cmds.append(f"打开全量 WebGL 交互图：`{a.chart_html_path}`")
    if not drill_cmds and artifacts:
        drill_cmds.append(f"查看产物详情：`{artifacts[-1].artifact_id}`")

    actions = list(suggested_expert_actions or [])
    if output_mode != "CONCLUSIVE" and not actions:
        if code_handoff_payload:
            actions.append(
                "已生成 Code Agent 在线排查交接载荷，建议结合基带 C/C++ 源码核查门限限幅、平滑滤波或隐藏互斥条件。"
            )
        actions.append(
            f"人工确认根因后执行 `srs-agent crystallize --analysis {context.analysis_id} --conclusion \"<经验结论>\"` 沉淀为可复用案例与规则草稿。"
        )

    gaps = list(boundary_and_gaps or [])
    for r in context.runs:
        if r.status == "PARTIAL_READY":
            p_msg = f"轮次 `{r.run_id}` 处于 `PARTIAL_READY` 状态（部分输入文件解析失败已隔离），当前结论仅覆盖健康落盘文件。"
            if p_msg not in gaps:
                gaps.append(p_msg)
    for a in artifacts:
        for lim in a.limitations:
            if lim not in gaps:
                gaps.append(lim)

    tpl_dir = Path(__file__).resolve().parent / "templates"
    env = Environment(loader=FileSystemLoader(str(tpl_dir)), autoescape=False)
    tpl_name = "report.md.j2" if output_mode == "CONCLUSIVE" else "fact_only.md.j2"
    tpl = env.get_template(tpl_name)

    prelim = FinalReport(
        analysis_id=context.analysis_id,
        output_mode=output_mode,
        stop_reason=stop_reason,
        direct_answer=effective_direct,
        verified_claims=claims,
        boundary_and_gaps=gaps,
        code_handoff_payload=code_handoff_payload,
        suggested_expert_actions=actions,
        rendered_markdown="",
    )

    md = tpl.render(
        report=prelim,
        run_summary_line=run_desc,
        overall_coverage=overall_cov,
        primary_grain=context.primary_grain,
        chart_paths=chart_paths,
        subgroup_table_rows=subgroup_rows,
        drilldown_commands=drill_cmds,
    ).strip() + "\n"

    return prelim.model_copy(update={"rendered_markdown": md})
