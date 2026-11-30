"""Plotly Scattergl（WebGL）全量不降采样独立 HTML 导出与 4 整数轻量指针溯源模块。"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import plotly.graph_objects as go
import plotly.io as pio
from jinja2 import Environment, FileSystemLoader, select_autoescape

from srs_agent.schemas import safe_json_dumps


@dataclass(frozen=True)
class HighlightZone:
    """图上高亮标注的半透明时间窗（如突变点区间或 a2/b2 异常段）。"""

    start_slot: int
    end_slot: int
    label: str
    color: str = "rgba(244, 63, 94, 0.16)"


@dataclass(frozen=True)
class TraceSeriesInput:
    """单条分线序列数据（customdata 严格仅含 4 个紧凑整数指针）。"""

    name: str
    radio_slots: list[int]
    values: list[float]
    record_ids: list[int]
    file_indices: list[int]
    file_row_ids: list[int]
    hover_extras: list[str] | None = None
    step_line: bool = False


def _inject_gap_breaks(
    trace: TraceSeriesInput,
    max_line_gap_slots: int | None,
) -> tuple[list[int | None], list[float | None], list[list[int] | None], list[str | None]]:
    """当同序列相邻点超过视觉断线阈值时插入 None 断开连线，防止跨长空窗拉出虚假斜线。"""
    xs: list[int | None] = []
    ys: list[float | None] = []
    cds: list[list[int] | None] = []
    texts: list[str | None] = []

    n = len(trace.radio_slots)
    for i in range(n):
        if (
            i > 0
            and max_line_gap_slots is not None
            and max_line_gap_slots > 0
            and (trace.radio_slots[i] - trace.radio_slots[i - 1]) > max_line_gap_slots
        ):
            xs.append(None)
            ys.append(None)
            cds.append(None)
            texts.append(None)
        xs.append(int(trace.radio_slots[i]))
        ys.append(float(trace.values[i]))
        cds.append(
            [
                int(trace.record_ids[i]),
                int(trace.file_indices[i]),
                int(trace.file_row_ids[i]),
                int(trace.radio_slots[i]),
            ]
        )
        texts.append(trace.hover_extras[i] if trace.hover_extras else "")
    return xs, ys, cds, texts


def render_scattergl_html(
    output_path: Path | str,
    artifact_id: str,
    title: str,
    metric_name: str,
    unit: str,
    split_policy: str,
    traces: Sequence[TraceSeriesInput],
    file_map: dict[int, str],
    run_ids: Sequence[str] = (),
    highlights: Sequence[HighlightZone] = (),
    max_line_gap_slots: int | None = 4_000,
    warn_max_points: int = 500_000,
) -> Path:
    """渲染独立离线 WebGL（go.Scattergl）交互式 HTML 图表。"""
    total_points = sum(len(t.radio_slots) for t in traces)
    if total_points > warn_max_points:
        raise ValueError(
            f"Chart point count ({total_points}) exceeds safety limit ({warn_max_points}). "
            f"Please narrow scope by cell_key, crnti, or slot_range."
        )

    fig = go.Figure()
    y_label = f"{metric_name} ({unit})" if unit and unit != "raw" else f"{metric_name} [raw]"

    for tr in traces:
        if not tr.radio_slots:
            continue
        xs, ys, cds, texts = _inject_gap_breaks(tr, max_line_gap_slots=max_line_gap_slots)
        line_cfg: dict[str, Any] = {"width": 1.4}
        if tr.step_line:
            line_cfg["shape"] = "hv"

        fig.add_trace(
            go.Scattergl(
                name=tr.name,
                x=xs,
                y=ys,
                mode="lines+markers",
                marker={"size": 4},
                line=line_cfg,
                customdata=cds,
                text=texts,
                hovertemplate=(
                    "<b>%{fullData.name}</b><br>"
                    "radio_slot: %{customdata[3]} %{text}<br>"
                    f"{metric_name}: %{{y}} {unit}<br>"
                    "file_idx#row: %{customdata[1]}:%{customdata[2]} "
                    "(record_id: %{customdata[0]})<extra></extra>"
                ),
            )
        )

    for hz in highlights:
        fig.add_vrect(
            x0=hz.start_slot,
            x1=hz.end_slot,
            fillcolor=hz.color,
            line_width=1,
            line_color="rgba(244, 63, 94, 0.55)",
            annotation_text=hz.label,
            annotation_position="top left",
        )

    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor="#1e293b",
        plot_bgcolor="#0f172a",
        margin={"l": 60, "r": 24, "t": 36, "b": 48},
        xaxis_title="radio_slot (30kHz: 2,000 slots = 1.0 s)",
        yaxis_title=y_label,
        hovermode="closest",
        dragmode="zoom",
        legend={"orientation": "h", "yanchor": "bottom", "y": 1.02, "xanchor": "left", "x": 0},
    )

    plotly_div = pio.to_html(
        fig,
        include_plotlyjs=True,
        full_html=False,
        config={
            "scrollZoom": True,
            "displaylogo": False,
            "modeBarButtonsToAdd": ["select2d"],
        },
    )

    tpl_dir = Path(__file__).resolve().parent / "templates"
    env = Environment(
        loader=FileSystemLoader(str(tpl_dir)),
        autoescape=select_autoescape(["html", "xml"]),
    )
    tpl = env.get_template("chart_wrapper.html.j2")
    html_text = tpl.render(
        title=title,
        artifact_id=artifact_id,
        total_points=total_points,
        split_policy=split_policy,
        plotly_div_html=plotly_div,
        artifact_id_json=safe_json_dumps(artifact_id),
        run_ids_json=safe_json_dumps(list(run_ids)),
        metric_json=safe_json_dumps(metric_name),
        file_map_json=safe_json_dumps({str(k): v for k, v in file_map.items()}),
    )

    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(html_text, encoding="utf-8")
    return out


def build_series_traces_from_rows(
    rows: Sequence[dict[str, Any]],
    metric_col: str,
    data_level: str,
    file_id_to_name: dict[str, str],
    stitch_across_crnti: bool = False,
) -> tuple[list[TraceSeriesInput], dict[int, str], str]:
    """根据字段 data_level 自动执行折线分线契约：
    - 常规模式：resource 级按 (segment_id, resourceId) 拆分为独立曲线消除多天线轮发假锯齿；ue 级按 segment_id 绘阶跃线；
    - UDT 单用户模式 (stitch_across_crnti=True)：不同 crnti 代表同一物理用户重接/切换，跨 crnti 按 (domain_id, resourceId) 或 domain_id 直接时序拼接。
    """
    file_map: dict[int, str] = {}
    fid_to_idx: dict[str, int] = {}
    for idx, (fid, fname) in enumerate(sorted(file_id_to_name.items())):
        fid_to_idx[fid] = idx
        file_map[idx] = fname

    if stitch_across_crnti:
        if data_level == "cell":
            split_policy = "cell: cell_key"
        elif data_level == "ue":
            split_policy = "UDT single-UE stitched: domain_id (cross-CRNTI step)"
        else:
            split_policy = f"UDT single-UE stitched ({data_level}): (domain_id, resourceId) [cross-CRNTI]"
    elif data_level == "resource":
        split_policy = "resource: (segment_id, resourceId)"
    elif data_level == "ue":
        split_policy = "ue: segment_id (step)"
    elif data_level == "cell":
        split_policy = "cell: cell_key"
    else:
        split_policy = f"{data_level}: (segment_id, resourceId)"

    grouped: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        val = r.get(metric_col)
        rslot = r.get("radio_slot")
        if val is None or rslot is None:
            continue
        run_prefix = f"{r.get('run_id')} | " if r.get("run_id") else ""
        if data_level == "cell":
            gkey = f"{run_prefix}{r.get('cell_key', 'cell')}"
        elif stitch_across_crnti:
            dom = r.get("domain_id") or "dom"
            if data_level == "ue":
                gkey = f"{run_prefix}UDT_UE ({dom})"
            else:
                res = r.get("resourceId", "na")
                gkey = f"{run_prefix}UDT_UE ({dom}) | res={res}"
        elif data_level == "ue":
            gkey = f"{run_prefix}{r.get('segment_id') or r.get('crnti', 'ue')}"
        else:
            seg = r.get("segment_id") or f"rnti_{r.get('crnti', 'na')}"
            res = r.get("resourceId", "na")
            gkey = f"{run_prefix}{seg} | res={res}"
        grouped.setdefault(gkey, []).append(r)

    traces: list[TraceSeriesInput] = []
    for gname, grows in sorted(grouped.items()):
        grows.sort(key=lambda x: (int(x["radio_slot"]), int(x["file_row_id"])))
        rslots: list[int] = []
        vals: list[float] = []
        rec_ids: list[int] = []
        f_idxs: list[int] = []
        f_rows: list[int] = []
        extras: list[str] = []

        for item in grows:
            fid = str(item.get("file_id", ""))
            if fid not in fid_to_idx:
                new_idx = len(fid_to_idx)
                fid_to_idx[fid] = new_idx
                file_map[new_idx] = fid
            rslots.append(int(item["radio_slot"]))
            vals.append(float(item[metric_col]))
            rec_ids.append(int(item["record_id"]))
            f_idxs.append(fid_to_idx[fid])
            f_rows.append(int(item["file_row_id"]))
            sfn = item.get("frmNum")
            slot_in_f = item.get("slot_in_frame")
            t_str = item.get("uwTime") or ""
            rnti_tag = (
                f" crnti={item.get('crnti')}"
                if (stitch_across_crnti and item.get("crnti") is not None)
                else ""
            )
            ext = f"| {t_str} SFN={sfn}/{slot_in_f}{rnti_tag}" if sfn is not None else rnti_tag
            extras.append(ext)

        traces.append(
            TraceSeriesInput(
                name=gname,
                radio_slots=rslots,
                values=vals,
                record_ids=rec_ids,
                file_indices=f_idxs,
                file_row_ids=f_rows,
                hover_extras=extras,
                step_line=(data_level == "ue"),
            )
        )

    return traces, file_map, split_policy
