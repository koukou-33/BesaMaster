"""Typer CLI 入口：覆盖全量确定性命令（ingest 混合文件/文件夹容错导入 / inspect / ab / changepoints / subgroups / coupling / activation / windows / explain / deep-dive / sql / diagnose / resume / search-kb / compare-charts / crystallize / case-review / workbench / handoff / import-catalog-patch / eval）。"""

from __future__ import annotations

from pathlib import Path
from typing import Annotated, Any

import typer

from srs_agent import __version__
from srs_agent.agent.code_handoff import (
    build_online_code_handoff_bundle,
    validate_and_apply_code_catalog_patch,
)
from srs_agent.agent.graph import DiagnosticEngine
from srs_agent.agent.nl_intent import auto_mount_paths_from_prompt
from srs_agent.app.chat_shell import run_interactive_session
from srs_agent.config import get_settings
from srs_agent.data.etl_srs import ingest_srs_inputs
from srs_agent.data.workspace import Workspace, make_run_mount
from srs_agent.knowledge.crystallizer import CaseDecision, ExperienceCrystallizer
from srs_agent.llm.client import OpenAICompatibleClient
from srs_agent.schemas import ArmType, ScopeFilter, ToolArtifact, safe_json_dumps
from srs_agent.tools import (
    analyze_ab_comparison,
    analyze_metric_coupling,
    analyze_nonzero_activation,
    compare_visual_charts,
    detect_change_points,
    explain_result,
    inspect_datasets_and_schema,
    query_windows,
    run_safe_sql,
    scan_subgroup_divergence,
    search_knowledge_base,
)

app = typer.Typer(
    name="srs-agent",
    help="5G NR SRS 基带智能诊断 Agent 系统（v4.7）命令行工具",
    no_args_is_help=True,
)


def _parse_slot_range(slot_range: str | None) -> tuple[int, int] | None:
    if not slot_range:
        return None
    parts = slot_range.strip().split(":")
    if len(parts) != 2:
        raise typer.BadParameter("slot-range must follow '<start>:<end>' half-open format.")
    s, e = int(parts[0]), int(parts[1])
    if e <= s:
        raise typer.BadParameter("slot-range end must be strictly greater than start.")
    return (s, e)


def _build_scope(
    cell: int | None = None,
    cell_key: str | None = None,
    crnti: int | None = None,
    segment_id: str | None = None,
    resource_id: int | None = None,
    domain_id: str | None = None,
    slot_range: str | None = None,
    stitch_across_crnti: bool = False,
) -> ScopeFilter:
    return ScopeFilter(
        logic_cell_ids=[cell] if cell is not None else None,
        cell_keys=[cell_key] if cell_key else None,
        crntis=[crnti] if crnti is not None else None,
        segment_ids=[segment_id] if segment_id else None,
        resource_ids=[resource_id] if resource_id is not None else None,
        domain_id=domain_id,
        slot_range=_parse_slot_range(slot_range),
        stitch_across_crnti=stitch_across_crnti,
    )


def _emit_artifact(artifact: ToolArtifact, as_json: bool) -> None:
    if as_json:
        typer.echo(artifact.model_dump_json(indent=2))
        return
    typer.echo(
        f"[{artifact.tool_name}] artifact_id={artifact.artifact_id} | "
        f"coverage={artifact.coverage_status} | rows={artifact.row_count}"
    )
    if artifact.chart_html_path:
        typer.echo(f"  chart_html : {artifact.chart_html_path}")
    if artifact.parquet_path:
        typer.echo(f"  parquet    : {artifact.parquet_path}")
    if artifact.limitations:
        for lim in artifact.limitations:
            typer.echo(f"  limitation : {lim}")
    typer.echo(safe_json_dumps(artifact.summary_dict, indent=2))


@app.command("version")
def cmd_version() -> None:
    """显示当前系统版本号。"""
    typer.echo(f"srs-agent {__version__}")


@app.command("ingest")
def cmd_ingest(
    input_paths: Annotated[
        list[Path],
        typer.Argument(help="待导入的一个或多个 CSV 文件路径或文件夹路径（支持混合传入）"),
    ],
    run: Annotated[str, typer.Option("--run", help="目标轮次 ID")],
    experiment: Annotated[str, typer.Option("--experiment", help="所属实验 ID")] = "default_exp",
    arm: Annotated[ArmType, typer.Option("--arm", help="实验分组：SINGLE/A/B/BATCH")] = "SINGLE",
    repetition: Annotated[int, typer.Option("--repetition", help="同组重复轮次序号")] = 1,
    recursive: Annotated[
        bool, typer.Option("--recursive/--no-recursive", help="对传入文件夹是否递归扫描子目录")
    ] = True,
    glob_pattern: Annotated[
        str | None, typer.Option("--glob", help="可选：覆盖文件夹默认文件匹配通配符")
    ] = None,
    encoding: Annotated[str | None, typer.Option("--encoding", help="显式指定 CSV 编码")] = None,
    workspace_dir: Annotated[Path | None, typer.Option("--workspace", help="工作区目录")] = None,
    as_json: Annotated[bool, typer.Option("--json", help="输出纯 JSON")] = False,
) -> None:
    """混合接收单/多文件路径与文件夹路径，执行容错流式导入、短行补空、坏行隔离与有序 Parquet 落盘。"""
    ws = Workspace(get_settings(workspace_dir=workspace_dir))
    mount = make_run_mount(
        run_id=run,
        experiment_id=experiment,
        arm=arm,
        repetition=repetition,
        input_paths=[str(p) for p in input_paths],
    )
    batch_res = ingest_srs_inputs(
        input_paths=input_paths,
        run_mount=mount,
        workspace=ws,
        recursive=recursive,
        glob_pattern=glob_pattern,
        explicit_encoding=encoding,
    )
    payload = {
        "run_id": batch_res.run_id,
        "run_status": batch_res.run_status,
        "ingested_files": [s.__dict__ for s in batch_res.ingested_files],
        "failed_files": batch_res.failed_files,
        "deduplicated_paths": batch_res.deduplicated_paths,
        "ignored_dir_files_count": len(batch_res.ignored_dir_files),
    }
    if as_json:
        typer.echo(safe_json_dumps(payload, indent=2))
    else:
        typer.echo(
            f"[ingest] run={batch_res.run_id} status={batch_res.run_status} "
            f"ok_files={len(batch_res.ingested_files)} failed_files={len(batch_res.failed_files)} "
            f"dedup_skipped={len(batch_res.deduplicated_paths)}"
        )
        for s in batch_res.ingested_files:
            typer.echo(
                f"  + file_id={s.file_id} rows={s.valid_rows}/{s.total_rows} "
                f"(flow_dropped={s.flow_dropped_rows}, short_padded={s.short_row_cnt}, "
                f"rejected={s.rejected_row_cnt}) kept_cols={s.kept_main_columns} "
                f"dropped_null_cols={s.dropped_null_columns} align={s.align_status} coverage={s.coverage_status}"
            )
        for bad in batch_res.failed_files:
            typer.echo(f"  ! isolated_failed_file={bad['path']} | reason={bad['reason']}")
    if batch_res.run_status == "FAILED":
        raise typer.Exit(code=1)


@app.command("inspect")
def cmd_inspect(
    run: Annotated[list[str] | None, typer.Option("--run", help="筛选指定 run_id")] = None,
    show_dropped: Annotated[bool, typer.Option("--show-dropped", help="包含被裁剪全空列清单")] = False,
    workspace_dir: Annotated[Path | None, typer.Option("--workspace", help="工作区目录")] = None,
    as_json: Annotated[bool, typer.Option("--json", help="输出纯 JSON")] = False,
) -> None:
    """查看已挂载数据集（含 PARTIAL_READY 与异常短行/坏行审计）、时钟对齐状态、覆盖窗口与字段字典。"""
    ws = Workspace(get_settings(workspace_dir=workspace_dir))
    art = inspect_datasets_and_schema(ws, run_ids=run, include_dropped_columns=show_dropped)
    _emit_artifact(art, as_json)


@app.command("ab")
def cmd_ab(
    run_a: Annotated[list[str], typer.Option("--run-a", help="A 组 run_id（可重复传多个）")],
    run_b: Annotated[list[str], typer.Option("--run-b", help="B 组 run_id（可重复传多个）")],
    metric: Annotated[str, typer.Option("--metric", help="目标指标列名或中文别名")],
    stratify_by: Annotated[str, typer.Option("--stratify-by", help="分层指标")] = "usrRsrp",
    bin_width: Annotated[float, typer.Option("--bin-width", help="分层桶宽")] = 5.0,
    cell: Annotated[int | None, typer.Option("--cell", help="按 logicCellId 筛选")] = None,
    crnti: Annotated[int | None, typer.Option("--crnti", help="按 crnti 筛选")] = None,
    workspace_dir: Annotated[Path | None, typer.Option("--workspace", help="工作区目录")] = None,
    as_json: Annotated[bool, typer.Option("--json", help="输出纯 JSON")] = False,
) -> None:
    """非同期 A/B 测试对比分析（含混杂体检、RSRP 共同支持域分层与 WebGL HTML 图）。"""
    ws = Workspace(get_settings(workspace_dir=workspace_dir))
    scope = _build_scope(cell=cell, crnti=crnti)
    art = analyze_ab_comparison(
        ws,
        run_ids_a=run_a,
        run_ids_b=run_b,
        metric=metric,
        scope=scope,
        stratify_metric=stratify_by,
        bin_width=bin_width,
    )
    _emit_artifact(art, as_json)


@app.command("changepoints")
def cmd_changepoints(
    run: Annotated[str, typer.Option("--run", help="目标 run_id")],
    metric: Annotated[str, typer.Option("--metric", help="目标指标名或别名")],
    cell: Annotated[int | None, typer.Option("--cell", help="按 logicCellId 筛选")] = None,
    crnti: Annotated[int | None, typer.Option("--crnti", help="按 crnti 筛选")] = None,
    resource_id: Annotated[int | None, typer.Option("--resource-id", help="按 resourceId 筛选")] = None,
    slot_range: Annotated[str | None, typer.Option("--slot-range", help="start:end 区间")] = None,
    udt: Annotated[
        bool, typer.Option("--udt/--no-udt", help="UDT 单用户模式：跨重接 C-RNTI 直接拼接连续轨迹")
    ] = False,
    workspace_dir: Annotated[Path | None, typer.Option("--workspace", help="工作区目录")] = None,
    as_json: Annotated[bool, typer.Option("--json", help="输出纯 JSON")] = False,
) -> None:
    """按 data_level 分线扫描突变点，生成全量 WebGL HTML 交互图与 6 维波形特征摘要。"""
    ws = Workspace(get_settings(workspace_dir=workspace_dir))
    scope = _build_scope(
        cell=cell,
        crnti=crnti,
        resource_id=resource_id,
        slot_range=slot_range,
        stitch_across_crnti=udt,
    )
    art = detect_change_points(ws, run_id=run, metric=metric, scope=scope)
    _emit_artifact(art, as_json)


@app.command("subgroups")
def cmd_subgroups(
    metric: Annotated[str, typer.Option("--metric", help="目标指标名")],
    run_a: Annotated[list[str] | None, typer.Option("--run-a", help="A 组 run_id")] = None,
    run_b: Annotated[list[str] | None, typer.Option("--run-b", help="B 组 run_id")] = None,
    run: Annotated[str | None, typer.Option("--run", help="单轮前后对比的 run_id")] = None,
    split_slot: Annotated[int | None, typer.Option("--split-slot", help="前后切分 radio_slot")] = None,
    min_samples: Annotated[int, typer.Option("--min-samples", help="子群单侧最小样本数")] = 10,
    cell: Annotated[int | None, typer.Option("--cell", help="按 logicCellId 筛选")] = None,
    workspace_dir: Annotated[Path | None, typer.Option("--workspace", help="工作区目录")] = None,
    as_json: Annotated[bool, typer.Option("--json", help="输出纯 JSON")] = False,
) -> None:
    """多维细分差异扫描：自动定位整体均值掩盖下的局部异常子群（a2 vs b2）。"""
    ws = Workspace(get_settings(workspace_dir=workspace_dir))
    scope = _build_scope(cell=cell)
    art = scan_subgroup_divergence(
        ws,
        metric=metric,
        run_ids_a=run_a,
        run_ids_b=run_b,
        run_id=run,
        split_slot=split_slot,
        scope=scope,
        min_samples=min_samples,
    )
    _emit_artifact(art, as_json)


@app.command("coupling")
def cmd_coupling(
    run: Annotated[str, typer.Option("--run", help="目标 run_id")],
    metric_x: Annotated[str, typer.Option("--metric-x", help="指标 X（如 taValue / srsUeNiDb）")],
    metric_y: Annotated[str, typer.Option("--metric-y", help="指标 Y（如 srsMaxTmDelay / preSinr）")],
    third_metric: Annotated[list[str] | None, typer.Option("--third-metric", help="三角验证第三指标")] = None,
    cell: Annotated[int | None, typer.Option("--cell", help="按 logicCellId 筛选")] = None,
    crnti: Annotated[int | None, typer.Option("--crnti", help="按 crnti 筛选")] = None,
    slot_range: Annotated[str | None, typer.Option("--slot-range", help="start:end 区间")] = None,
    workspace_dir: Annotated[Path | None, typer.Option("--workspace", help="工作区目录")] = None,
    as_json: Annotated[bool, typer.Option("--json", help="输出纯 JSON")] = False,
) -> None:
    """单份数据内多指标联动分析与 3 级物理/统计预期标尺校验。"""
    ws = Workspace(get_settings(workspace_dir=workspace_dir))
    scope = _build_scope(cell=cell, crnti=crnti, slot_range=slot_range)
    art = analyze_metric_coupling(
        ws,
        run_id=run,
        metric_x=metric_x,
        metric_y=metric_y,
        third_metrics=third_metric,
        scope=scope,
    )
    _emit_artifact(art, as_json)


@app.command("activation")
def cmd_activation(
    run: Annotated[list[str], typer.Option("--run", help="一个或多个目标 run_id")],
    metric: Annotated[str, typer.Option("--metric", help="目标指标名（如 codeUsrSpfFlag）")],
    feature: Annotated[str | None, typer.Option("--feature", help="外挂特性拆解规则（如 spf）")] = None,
    assumed_complete: Annotated[bool, typer.Option("--assumed-complete", help="显式按已观察完整处理")] = False,
    cell: Annotated[int | None, typer.Option("--cell", help="按 logicCellId 筛选")] = None,
    workspace_dir: Annotated[Path | None, typer.Option("--workspace", help="工作区目录")] = None,
    as_json: Annotated[bool, typer.Option("--json", help="输出纯 JSON")] = False,
) -> None:
    """指标非零占比 / 生效比例统计（条目级 + 轮发去重级 + 连接段级）及未生效原因拆解。"""
    ws = Workspace(get_settings(workspace_dir=workspace_dir))
    scope = _build_scope(cell=cell)
    art = analyze_nonzero_activation(
        ws,
        run_ids=run,
        metric=metric,
        scope=scope,
        feature_id=feature,
        assumed_complete=assumed_complete,
    )
    _emit_artifact(art, as_json)


@app.command("windows")
def cmd_windows(
    run: Annotated[str, typer.Option("--run", help="目标 run_id")],
    metric: Annotated[str, typer.Option("--metric", help="目标指标名")],
    window_slots: Annotated[int, typer.Option("--window-slots", help="左闭右开窗口步长")] = 2000,
    cell: Annotated[int | None, typer.Option("--cell", help="按 logicCellId 筛选")] = None,
    workspace_dir: Annotated[Path | None, typer.Option("--workspace", help="工作区目录")] = None,
    as_json: Annotated[bool, typer.Option("--json", help="输出纯 JSON")] = False,
) -> None:
    """按固定左闭右开 radio_slot 窗口输出序列统计与覆盖状态。"""
    ws = Workspace(get_settings(workspace_dir=workspace_dir))
    scope = _build_scope(cell=cell)
    art = query_windows(ws, run_id=run, metric=metric, window_slots=window_slots, scope=scope)
    _emit_artifact(art, as_json)


@app.command("explain")
def cmd_explain(
    record_id: Annotated[int | None, typer.Option("--record-id", help="精确记录主键 record_id")] = None,
    artifact: Annotated[str | None, typer.Option("--artifact", help="关联产物 ID")] = None,
    run: Annotated[str | None, typer.Option("--run", help="关联 run_id")] = None,
    slot_range: Annotated[str | None, typer.Option("--slot-range", help="框选区间 start:end")] = None,
    role: Annotated[str | None, typer.Option("--role", help="产物角色（如 top_outliers）")] = None,
    limit: Annotated[int, typer.Option("--limit", help="最大返回条数")] = 5,
    context_rows: Annotated[int, typer.Option("--context-rows", help="前后上下文帧数")] = 3,
    include_empty: Annotated[bool, typer.Option("--include-empty", help="包含值为 NULL 的保留列")] = False,
    workspace_dir: Annotated[Path | None, typer.Option("--workspace", help="工作区目录")] = None,
) -> None:
    """毫秒级回查原始宽表记录、长数组预览与前后上下文。"""
    ws = Workspace(get_settings(workspace_dir=workspace_dir))
    res = explain_result(
        ws,
        record_id=record_id,
        artifact_id=artifact,
        run_id=run,
        slot_range=_parse_slot_range(slot_range),
        role=role,
        limit=limit,
        context_rows=context_rows,
        include_empty=include_empty,
    )
    typer.echo(safe_json_dumps(res, indent=2))


@app.command("deep-dive")
def cmd_deep_dive(
    run: Annotated[str, typer.Option("--run", help="目标 run_id")],
    slot_range: Annotated[str, typer.Option("--slot-range", help="框选左闭右开区间 start:end")],
    metric: Annotated[str | None, typer.Option("--metric", help="可选：同步对该区间做分线波形与突变扫描")] = None,
    cell: Annotated[int | None, typer.Option("--cell", help="按 logicCellId 筛选")] = None,
    crnti: Annotated[int | None, typer.Option("--crnti", help="按 crnti 筛选")] = None,
    limit: Annotated[int, typer.Option("--limit", help="回查原始宽表样本条数")] = 10,
    workspace_dir: Annotated[Path | None, typer.Option("--workspace", help="工作区目录")] = None,
) -> None:
    """针对 WebGL 图表鼠标框选的 radio_slot 区间一键执行原始宽表样本回查与局部波形深挖。"""
    ws = Workspace(get_settings(workspace_dir=workspace_dir))
    sr = _parse_slot_range(slot_range)
    assert sr is not None
    drill = explain_result(ws, run_id=run, slot_range=sr, limit=limit)
    out: dict[str, Any] = {
        "run_id": run,
        "slot_range": list(sr),
        "raw_records_drilldown": drill,
    }
    if metric:
        scope = _build_scope(cell=cell, crnti=crnti, slot_range=slot_range)
        cp_art = detect_change_points(ws, run_id=run, metric=metric, scope=scope)
        out["scoped_waveform_artifact_id"] = cp_art.artifact_id
        out["scoped_chart_html"] = cp_art.chart_html_path
        out["scoped_waveform_summary"] = cp_art.summary_dict
    typer.echo(safe_json_dumps(out, indent=2))


@app.command("sql")
def cmd_sql(
    query: Annotated[str, typer.Argument(help="只读探索 SELECT 语句（仅限安全视图）")],
    run: Annotated[list[str] | None, typer.Option("--run", help="限定挂载 run_id")] = None,
    max_rows: Annotated[int, typer.Option("--max-rows", help="最大返回行数")] = 100,
    workspace_dir: Annotated[Path | None, typer.Option("--workspace", help="工作区目录")] = None,
    as_json: Annotated[bool, typer.Option("--json", help="输出纯 JSON")] = False,
) -> None:
    """在只读安全视图上执行经 sqlglot AST 审计的 SQL 查询（支持查询 v_rejected_rows 隔离坏行）。"""
    ws = Workspace(get_settings(workspace_dir=workspace_dir))
    art = run_safe_sql(ws, sql=query, run_ids=run, max_rows=max_rows)
    _emit_artifact(art, as_json)


@app.command("model-check")
def cmd_model_check(
    workspace_dir: Annotated[Path | None, typer.Option("--workspace", help="工作区目录")] = None,
) -> None:
    """发送无数据合成探测请求校验内部 OpenAI 兼容模型连通性。"""
    settings = get_settings(workspace_dir=workspace_dir)
    client = OpenAICompatibleClient(settings=settings, max_calls=2)
    res = client.probe_connectivity()
    typer.echo(safe_json_dumps(res, indent=2))


@app.command("chat")
def cmd_chat(
    offline: Annotated[bool, typer.Option("--offline", help="强制使用本地确定性规则编排")] = False,
    workspace_dir: Annotated[Path | None, typer.Option("--workspace", help="工作区目录")] = None,
) -> None:
    """唤起类 codeagent 的多轮自然语言交互式诊断终端（等同直接运行 `srsagent`）。"""
    ws = Workspace(get_settings(workspace_dir=workspace_dir))
    run_interactive_session(workspace=ws, offline=offline)


@app.command("diagnose")
def cmd_diagnose(
    question: Annotated[str, typer.Argument(help="自然语言诊断问题（支持直接在句子中附带目录/文件路径）")],
    run: Annotated[list[str] | None, typer.Option("--run", help="挂载的 run_id（省略时支持从问题文本自动提取路径挂载）")] = None,
    cell: Annotated[int | None, typer.Option("--cell", help="按 logicCellId 筛选")] = None,
    crnti: Annotated[int | None, typer.Option("--crnti", help="按 crnti 筛选")] = None,
    slot_range: Annotated[str | None, typer.Option("--slot-range", help="区间 start:end")] = None,
    udt: Annotated[
        bool, typer.Option("--udt/--no-udt", help="显式强制开启 UDT 单用户跨 C-RNTI 重接拼接（默认按语境自动识别）")
    ] = False,
    offline: Annotated[bool, typer.Option("--offline", help="强制使用本地确定性规则编排（不调远程模型）")] = False,
    workspace_dir: Annotated[Path | None, typer.Option("--workspace", help="工作区目录")] = None,
    as_json: Annotated[bool, typer.Option("--json", help="输出完整 JSON 结构")] = False,
) -> None:
    """执行 LangGraph 3 节点闭环智能诊断并输出核验后的 Markdown 报告。"""
    ws = Workspace(get_settings(workspace_dir=workspace_dir))
    if run:
        mounts = ws.list_runs(run_ids=run)
    else:
        auto_out = auto_mount_paths_from_prompt(question, ws)
        mounts = auto_out.runs if auto_out.runs else ws.list_runs()
    if not mounts:
        raise typer.BadParameter(
            "No runs found. Pass `--run`, include a valid path in your question (e.g. '我在D:/Tmp下放了数据...'), or run `srs-agent ingest`."
        )
    scope = _build_scope(
        cell=cell,
        crnti=crnti,
        slot_range=slot_range,
        stitch_across_crnti=udt,
    )
    engine = DiagnosticEngine(ws, offline_mode=offline)
    result = engine.run_diagnosis(question=question, runs=mounts, scope=scope)
    if as_json or result["status"] != "COMPLETED":
        typer.echo(safe_json_dumps(result, indent=2))
    else:
        typer.echo(result["final_report"]["rendered_markdown"])


@app.command("resume")
def cmd_resume(
    analysis_id: Annotated[str, typer.Argument(help="被中断挂起的 analysis_id")],
    reply: Annotated[str, typer.Option("--reply", help="人工确认回复内容")],
    offline: Annotated[bool, typer.Option("--offline", help="离线模式")] = False,
    workspace_dir: Annotated[Path | None, typer.Option("--workspace", help="工作区目录")] = None,
    as_json: Annotated[bool, typer.Option("--json", help="输出完整 JSON")] = False,
) -> None:
    """基于 SqliteSaver 检查点恢复被 HITL 中断挂起的诊断任务。"""
    ws = Workspace(get_settings(workspace_dir=workspace_dir))
    engine = DiagnosticEngine(ws, offline_mode=offline)
    result = engine.resume_diagnosis(analysis_id=analysis_id, human_input=reply)
    if as_json:
        typer.echo(safe_json_dumps(result, indent=2))
    else:
        typer.echo(result["final_report"]["rendered_markdown"])


@app.command("search-kb")
def cmd_search_kb(
    query: Annotated[str, typer.Argument(help="检索关键词或自然语言描述")],
    source_type: Annotated[str, typer.Option("--source-type", help="严格过滤命名空间")] = "l1_srs",
    top_k: Annotated[int, typer.Option("--top-k", help="返回结果数")] = 6,
    workspace_dir: Annotated[Path | None, typer.Option("--workspace", help="工作区目录")] = None,
    as_json: Annotated[bool, typer.Option("--json", help="输出纯 JSON")] = False,
) -> None:
    """执行分源强过滤 SQLite FTS5 + 向量混合检索。"""
    ws = Workspace(get_settings(workspace_dir=workspace_dir))
    art = search_knowledge_base(ws, query=query, source_type=source_type, top_k=top_k)
    _emit_artifact(art, as_json)


@app.command("compare-charts")
def cmd_compare_charts(
    artifact_a: Annotated[str, typer.Option("--artifact-a", help="图表产物 A ID")],
    artifact_b: Annotated[str, typer.Option("--artifact-b", help="图表产物 B ID")],
    workspace_dir: Annotated[Path | None, typer.Option("--workspace", help="工作区目录")] = None,
    as_json: Annotated[bool, typer.Option("--json", help="输出纯 JSON")] = False,
) -> None:
    """对比两份时序/图表产物的 6 维波形形态与描述摘要。"""
    ws = Workspace(get_settings(workspace_dir=workspace_dir))
    art = compare_visual_charts(ws, artifact_id_a=artifact_a, artifact_id_b=artifact_b)
    _emit_artifact(art, as_json)


@app.command("crystallize")
def cmd_crystallize(
    analysis: Annotated[str, typer.Option("--analysis", help="来源 analysis_id")],
    conclusion: Annotated[str, typer.Option("--conclusion", help="研发专家确认的经验结论")],
    title: Annotated[str | None, typer.Option("--title", help="案例标题")] = None,
    propose_playbook: Annotated[str | None, typer.Option("--propose-playbook", help="衍生新 Playbook ID")] = None,
    workspace_dir: Annotated[Path | None, typer.Option("--workspace", help="工作区目录")] = None,
) -> None:
    """将已完成诊断的分析证据链与人工结论固化为待审核案例草稿（DRAFT）。"""
    ws = Workspace(get_settings(workspace_dir=workspace_dir))
    cryst = ExperienceCrystallizer(ws)
    rec = cryst.crystallize_experience(
        analysis_id=analysis,
        expert_conclusion=conclusion,
        title=title,
        propose_playbook_id=propose_playbook,
    )
    typer.echo(safe_json_dumps(rec.__dict__, indent=2))


@app.command("case-review")
def cmd_case_review(
    case_id: Annotated[str, typer.Argument(help="待审核 case_id")],
    revision: Annotated[int, typer.Option("--revision", help="当前预期版本号（乐观锁）")],
    decision: Annotated[CaseDecision, typer.Option("--decision", help="approve / reject / revoke")],
    reviewer: Annotated[str, typer.Option("--reviewer", help="审核人标识")] = "developer",
    note: Annotated[str, typer.Option("--note", help="审核备注")] = "",
    workspace_dir: Annotated[Path | None, typer.Option("--workspace", help="工作区目录")] = None,
) -> None:
    """审核经验案例草稿（approve 通过后自动入库混合检索并激活新 Playbook）。"""
    ws = Workspace(get_settings(workspace_dir=workspace_dir))
    cryst = ExperienceCrystallizer(ws)
    rec = cryst.review_case(
        case_id=case_id,
        expected_revision=revision,
        decision=decision,
        reviewer=reviewer,
        note=note,
    )
    typer.echo(safe_json_dumps(rec.__dict__, indent=2))


@app.command("workbench")
def cmd_workbench(
    port: Annotated[int, typer.Option("--port", help="本地监听端口")] = 8501,
) -> None:
    """启动本地 Streamlit 开发者诊断工作台。"""
    import subprocess
    import sys

    script_path = Path(__file__).resolve().parent / "streamlit_app.py"
    subprocess.run(
        [
            sys.executable,
            "-m",
            "streamlit",
            "run",
            str(script_path),
            "--server.address=127.0.0.1",
            f"--server.port={port}",
        ],
        check=True,
    )


@app.command("handoff")
def cmd_handoff(
    analysis: Annotated[str, typer.Option("--analysis", help="目标 analysis_id")],
    note: Annotated[str, typer.Option("--note", help="补充给 Code Agent 的排查说明")] = "",
    output_zip: Annotated[Path | None, typer.Option("--output-zip", help="自定义输出 ZIP 路径")] = None,
    workspace_dir: Annotated[Path | None, typer.Option("--workspace", help="工作区目录")] = None,
) -> None:
    """生成面向只读 Code Agent 的在线源码排查交接包（含 SHA-256 证据清单，不含原始 CSV/密钥）。"""
    ws = Workspace(get_settings(workspace_dir=workspace_dir))
    bundle = build_online_code_handoff_bundle(
        ws,
        analysis_id=analysis,
        developer_note=note,
        output_zip_path=output_zip,
    )
    typer.echo(safe_json_dumps(bundle, indent=2))


@app.command("import-catalog-patch")
def cmd_import_catalog_patch(
    patch_file: Annotated[Path, typer.Argument(help="Code Agent 导出的 JSON/YAML 字段标定补丁路径")],
    apply: Annotated[bool, typer.Option("--apply", help="确认写入字段字典（默认仅 dry-run 预览）")] = False,
    workspace_dir: Annotated[Path | None, typer.Option("--workspace", help="工作区目录")] = None,
) -> None:
    """校验并导入由 Code Agent 从基带源码提取的字段字典补丁（code_ref / unit / scale）。"""
    import yaml

    settings = get_settings(workspace_dir=workspace_dir)
    payload = yaml.safe_load(patch_file.read_text(encoding="utf-8"))
    res = validate_and_apply_code_catalog_patch(
        payload,
        knowledge_dir=settings.resolved_knowledge_dir(),
        dry_run=not apply,
    )
    typer.echo(safe_json_dumps(res, indent=2))


@app.command("eval")
def cmd_eval(
    output_dir: Annotated[Path | None, typer.Option("--output-dir", help="评测报告输出目录")] = None,
    live_llm: Annotated[bool, typer.Option("--live-llm", help="使用实时模型执行与打分")] = False,
) -> None:
    """运行 24 条黄金评测集并输出三层防幻觉与轨迹效率量化基线报告。"""
    from evals.run_eval import run_evaluation_suite

    res = run_evaluation_suite(output_dir=output_dir, use_live_llm=live_llm)
    typer.echo(safe_json_dumps(res, indent=2))


def main() -> None:
    app()


if __name__ == "__main__":
    main()
