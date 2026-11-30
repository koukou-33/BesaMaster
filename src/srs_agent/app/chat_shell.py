"""类 codeagent 的交互式自然语言终端对话入口（`srsagent`）。

特性：
1. 直接在终端输入 `srsagent` 即可唤起多轮交互式分析对话框；亦支持 `srsagent "我在D:/Tmp下放置了一份数据..."` 单句直跑；
2. 自动从自然语言提问中提取本地目录/文件路径（如 `D:/Tmp`），后台透明完成宽容流式 ETL 入库与 SHA-256 缓存复用，免去手动 `ingest`；
3. 自动识别 UDT（单用户测试 / “一个用户的所有数据”）语义，开启跨 C-RNTI 重接连续轨迹拼接并在 WebGL 图表高亮标注每次重接切换；
4. 会话内自动记忆当前挂载的数据集与最新生成的全量 WebGL 交互图，支持多轮追问、HITL 断点问答与 `/open` 一键弹窗看图。
"""

from __future__ import annotations

import os
import subprocess
import sys
import webbrowser
from pathlib import Path
from typing import Annotated, Literal

import typer

from srs_agent import __version__
from srs_agent.agent.graph import DiagnosticEngine
from srs_agent.agent.nl_intent import auto_mount_paths_from_prompt, infer_udt_stitching_intent
from srs_agent.config import get_settings
from srs_agent.data.workspace import Workspace
from srs_agent.schemas import RunMount, ScopeFilter, safe_json_dumps

UdtPolicy = Literal["auto", "on", "off"]

chat_app = typer.Typer(
    name="srsagent",
    help="5G NR SRS 智能诊断交互式自然语言对话终端（支持路径自动挂载与 UDT 跨 C-RNTI 重接拼接）",
    add_completion=False,
)


def _open_in_browser(html_path: str) -> None:
    p = Path(html_path).resolve()
    if not p.exists():
        typer.echo(f"[提示] 图表文件不存在：{p}")
        return
    if hasattr(os, "startfile"):
        os.startfile(str(p))  # type: ignore[attr-defined]
    else:
        webbrowser.open(p.as_uri())


def execute_natural_turn(
    prompt_text: str,
    workspace: Workspace,
    active_runs: list[RunMount],
    udt_policy: UdtPolicy = "auto",
    offline: bool = False,
    open_chart: bool = False,
    as_json: bool = False,
) -> tuple[dict, list[RunMount], str | None]:
    """执行单轮自然语言分析：路径自动挂载 -> UDT 意图绑定 -> LangGraph 闭环诊断。
    返回 (诊断结果字典, 更新后的活跃 Run 列表, 最新生成的 WebGL HTML 图路径)。
    """
    mount_out = auto_mount_paths_from_prompt(prompt_text, workspace)

    if mount_out.missing_paths and not mount_out.runs and not active_runs:
        raise ValueError(
            f"在提问中识别到路径 {mount_out.missing_paths}，但该路径在磁盘上不存在，请检查路径拼写。"
        )

    if mount_out.runs:
        active_runs = mount_out.runs
        if not as_json:
            r0 = active_runs[0]
            if mount_out.reused_existing_run:
                typer.echo(
                    f"  [自动挂载] 命中已缓存数据集 run={r0.run_id} (status={r0.status}, 路径={mount_out.detected_paths})"
                )
            elif mount_out.ingest_batch is not None:
                b = mount_out.ingest_batch
                tot_valid = sum(s.valid_rows for s in b.ingested_files)
                tot_rows = sum(s.total_rows for s in b.ingested_files)
                typer.echo(
                    f"  [自动导入] 已流式挂载 {mount_out.detected_paths} -> run={b.run_id} "
                    f"(status={b.run_status}, 健康文件={len(b.ingested_files)}, 有效行={tot_valid}/{tot_rows})"
                )
                for bad in b.failed_files:
                    typer.echo(f"  [隔离告警] 跳过损坏文件 {bad['path']}: {bad['reason']}")
    elif not active_runs:
        all_ws_runs = workspace.list_runs()
        if all_ws_runs:
            active_runs = [all_ws_runs[-1]]
            if not as_json:
                typer.echo(
                    f"  [会话挂载] 未指定新路径，默认挂载工作区最近轮次 run={active_runs[0].run_id}"
                )
        else:
            raise ValueError(
                "当前会话尚未挂载数据。请在提问中直接写出数据目录或文件路径（例如：'我在D:/Tmp下放置了一份数据，分析TA变化'）。"
            )

    use_udt = (
        True
        if udt_policy == "on"
        else (False if udt_policy == "off" else infer_udt_stitching_intent(prompt_text))
    )
    if use_udt and not as_json:
        typer.echo(
            "  [UDT 模式] 已启用单用户跨 C-RNTI 重接连续拼接（按统一 radio_slot 串联重接轨迹并标注切换点）"
        )

    scope = ScopeFilter(stitch_across_crnti=use_udt)
    engine = DiagnosticEngine(workspace, offline_mode=offline)
    diag = engine.run_diagnosis(question=prompt_text, runs=active_runs, scope=scope)

    latest_chart: str | None = None
    for art in diag.get("artifacts", []):
        if art.get("chart_html_path"):
            latest_chart = str(art["chart_html_path"])

    if open_chart and latest_chart:
        _open_in_browser(latest_chart)

    return diag, active_runs, latest_chart


def _print_help() -> None:
    typer.echo(
        "\n可用快捷指令：\n"
        "  直接输入自然语言问题即可分析（支持在句子中直接带路径，如 D:/Tmp 或 E:\\data\\NR_SRS.csv）\n"
        "  /open            在浏览器中打开最近一次生成的全量 WebGL 交互折线图\n"
        "  /runs            查看当前会话挂载的数据轮次与工作区全部轮次\n"
        "  /udt [auto|on|off] 查看或切换 UDT 单用户跨 C-RNTI 重接拼接策略（默认 auto 自动识别）\n"
        "  /ui              启动本地浏览器图形化工作台 (Streamlit)\n"
        "  /clear           清空当前会话绑定的数据集上下文\n"
        "  /exit 或 quit    退出 srsagent 对话框\n"
    )


def run_interactive_session(
    workspace: Workspace,
    initial_udt: UdtPolicy = "auto",
    offline: bool = False,
) -> None:
    """运行多轮交互式 REPL 对话循环。"""
    llm_mode_desc = (
        f"在线模型 ({workspace.settings.model_for_role('analyzer')})"
        if (not offline and workspace.settings.has_live_llm_config)
        else "本地确定性编排引擎 (未配 API Key 或已开 --offline)"
    )
    typer.echo("=" * 74)
    typer.echo(f"  srsagent 交互式基带诊断终端 (v{__version__})")
    typer.echo(f"  工作区: {workspace.root} | 推理模式: {llm_mode_desc}")
    typer.echo("  提示: 直接描述数据路径与问题，例如：")
    typer.echo('        "我在D:/Tmp下放置了一份数据，是一个用户的所有数据，分析其TA在这段时间中的变化"')
    typer.echo("  输入 /help 查看快捷命令，输入 /open 打开交互波形图，输入 /exit 退出。")
    typer.echo("=" * 74)

    active_runs: list[RunMount] = []
    last_chart_html: str | None = None
    pending_interrupt_id: str | None = None
    udt_policy: UdtPolicy = initial_udt

    while True:
        prompt_label = "clarify> " if pending_interrupt_id else "\nsrsagent> "
        try:
            user_in = input(prompt_label).strip()
        except (EOFError, KeyboardInterrupt):
            typer.echo("\n已退出 srsagent。")
            break

        if not user_in:
            continue

        low = user_in.lower()
        if low in ("/exit", "/quit", "exit", "quit", ":q"):
            typer.echo("已退出 srsagent。")
            break
        if low in ("/help", "?"):
            _print_help()
            continue
        if low == "/clear":
            active_runs = []
            pending_interrupt_id = None
            typer.echo("  [会话] 已清空当前挂载轮次上下文。")
            continue
        if low == "/runs":
            all_r = workspace.list_runs()
            typer.echo(f"  当前会话绑定: {[r.run_id for r in active_runs] or '未绑定'}")
            for r in all_r:
                typer.echo(f"  - {r.run_id} | arm={r.arm} | status={r.status} | inputs={r.input_paths}")
            continue
        if low.startswith("/udt"):
            parts = low.split()
            if len(parts) == 2 and parts[1] in ("auto", "on", "off"):
                udt_policy = parts[1]  # type: ignore[assignment]
            typer.echo(f"  [UDT 策略] 当前为: {udt_policy}")
            continue
        if low == "/open":
            if last_chart_html:
                typer.echo(f"  正在浏览器中打开: {last_chart_html}")
                _open_in_browser(last_chart_html)
            else:
                typer.echo("  [提示] 当前会话尚未生成图表。")
            continue
        if low == "/ui":
            script_path = Path(__file__).resolve().parent / "streamlit_app.py"
            subprocess.Popen([sys.executable, "-m", "streamlit", "run", str(script_path)])
            typer.echo("  [UI] 已在后台唤起浏览器诊断工作台 (http://127.0.0.1:8501)。")
            continue

        # 若上一轮处于 HITL interrupt 等待确认状态，直接恢复断点
        if pending_interrupt_id is not None:
            try:
                engine = DiagnosticEngine(workspace, offline_mode=offline)
                resumed = engine.resume_diagnosis(pending_interrupt_id, user_in)
                pending_interrupt_id = None
                typer.echo("\n" + resumed["final_report"]["rendered_markdown"])
            except Exception as exc:  # noqa: BLE001
                pending_interrupt_id = None
                typer.echo(f"  [恢复失败] {exc}")
            continue

        try:
            diag, active_runs, chart_path = execute_natural_turn(
                prompt_text=user_in,
                workspace=workspace,
                active_runs=active_runs,
                udt_policy=udt_policy,
                offline=offline,
            )
            if chart_path:
                last_chart_html = chart_path

            if diag["status"] == "INTERRUPTED":
                pending_interrupt_id = str(diag["analysis_id"])
                intr = diag.get("interrupt", {})
                typer.echo(f"\n  [需要确认] {intr.get('question')}")
                if intr.get("options"):
                    typer.echo(f"  可选回复: {intr['options']}")
            else:
                typer.echo("\n" + diag["final_report"]["rendered_markdown"])
                if last_chart_html:
                    typer.echo(f"💡 输入 `/open` 可直接在浏览器打开全量交互波形图: {last_chart_html}")
        except Exception as exc:  # noqa: BLE001
            typer.echo(f"  [执行提示] {exc}")


@chat_app.command()
def cli_entry(
    prompt: Annotated[
        str | None,
        typer.Argument(
            help="可选：直接传入一句自然语言开始单次诊断；留空则进入类 codeagent 的多轮交互对话框"
        ),
    ] = None,
    udt: Annotated[
        UdtPolicy,
        typer.Option("--udt", help="UDT 单用户跨 C-RNTI 重接拼接策略：auto(默认自动识别) / on / off"),
    ] = "auto",
    open_ui: Annotated[
        bool,
        typer.Option("--ui", help="直接唤起本地图形化 Web 对话工作台 (Streamlit)"),
    ] = False,
    open_chart: Annotated[
        bool,
        typer.Option("--open-chart", help="单次模式下诊断完成后自动在浏览器打开生成的 WebGL 波形图"),
    ] = False,
    offline: Annotated[
        bool,
        typer.Option("--offline", help="强制使用本地确定性规则引擎（不调远程模型 API）"),
    ] = False,
    workspace_dir: Annotated[
        Path | None,
        typer.Option("--workspace", help="工作区目录"),
    ] = None,
    as_json: Annotated[
        bool,
        typer.Option("--json", help="单次模式下输出纯 JSON 结构"),
    ] = False,
) -> None:
    """唤起 `srsagent` 自然语言诊断对话框（或直接执行单句自然语言分析）。"""
    if open_ui:
        script_path = Path(__file__).resolve().parent / "streamlit_app.py"
        subprocess.run(
            [sys.executable, "-m", "streamlit", "run", str(script_path), "--server.address=127.0.0.1"],
            check=True,
        )
        return

    ws = Workspace(get_settings(workspace_dir=workspace_dir))
    if prompt is not None and prompt.strip():
        diag, _, _ = execute_natural_turn(
            prompt_text=prompt.strip(),
            workspace=ws,
            active_runs=[],
            udt_policy=udt,
            offline=offline,
            open_chart=open_chart,
            as_json=as_json,
        )
        if as_json or diag["status"] != "COMPLETED":
            typer.echo(safe_json_dumps(diag, indent=2))
        else:
            typer.echo(diag["final_report"]["rendered_markdown"])
        return

    run_interactive_session(workspace=ws, initial_udt=udt, offline=offline)


def main() -> None:
    chat_app()


if __name__ == "__main__":
    main()
