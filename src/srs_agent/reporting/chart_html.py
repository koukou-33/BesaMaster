"""Plotly Scattergl（WebGL）全量不降采样纯散点（mode='markers'）多子图共享 X 轴独立 HTML 导出模块（v5.1）：
1. 强制纯散点不连线（mode='markers'），忠实保留 DRX 休眠、流控截断、轮发空档与 SFN 断点；
2. 支持 1～3 个指标排布为共享 radio_slot X 轴的上下联动子图；
3. 底层保持 radio_slot 线性坐标，前端结合 EPOCH_ANCHOR 自适应渲染双行刻度（>2s 显示 HH:MM:SS + F:frm，≤2s 自动展开毫秒与 F:frm/slot）；
4. 物理极端值（is_extreme_value=true）以红色空心菱形高亮叠加，且每点 customdata 严格仅存 4 整数轻量指针 [record_id, file_idx, file_row_id, radio_slot]。
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import plotly.graph_objects as go
import plotly.io as pio
from jinja2 import Environment, FileSystemLoader, select_autoescape
from plotly.subplots import make_subplots

from srs_agent.schemas import DrillLevel, safe_json_dumps

_TIME_HMS_RE = re.compile(r"(\d{1,2}):(\d{2}):(\d{2})(?:\.(\d{1,6}))?")

_COLOR_PALETTE = (
    "#38bdf8",
    "#34d399",
    "#fb923c",
    "#c084fc",
    "#f472b6",
    "#facc15",
    "#60a5fa",
    "#2dd4bf",
    "#a78bfa",
    "#fb7185",
    "#4ade80",
    "#fdba74",
)


@dataclass(frozen=True)
class HighlightZone:
    """图上高亮标注的半透明时间窗（如突变点区间、重接空档或 a2/b2 异常段）。"""

    start_slot: int
    end_slot: int
    label: str
    color: str = "rgba(251, 191, 36, 0.13)"


@dataclass(frozen=True)
class TraceSeriesInput:
    """单条分色散点序列数据（customdata 严格仅含 4 个紧凑整数指针）。"""

    name: str
    radio_slots: list[int]
    values: list[float]
    record_ids: list[int]
    file_indices: list[int]
    file_row_ids: list[int]
    hover_extras: list[str] | None = None
    is_extreme_overlay: bool = False
    color: str | None = None


@dataclass(frozen=True)
class SubplotMetricSpec:
    """多指标共享 X 轴上下联动子图中的单个指标子图定义。"""

    metric_name: str
    unit: str
    traces: Sequence[TraceSeriesInput]
    subtitle: str | None = None


def parse_uwtime_sec_of_day(uw_time: Any) -> float | None:
    """将 '09:04:12.345' 或 '09:04:12:345' 解析为当日秒数（浮点毫秒精度）。"""
    if uw_time is None:
        return None
    txt = str(uw_time).strip()
    if not txt:
        return None
    # 兼容部分基带日志的 HH:MM:SS:mmm 格式
    parts_colon = txt.split(":")
    if len(parts_colon) == 4 and "." not in txt:
        txt = f"{parts_colon[0]}:{parts_colon[1]}:{parts_colon[2]}.{parts_colon[3]}"
    m = _TIME_HMS_RE.search(txt)
    if not m:
        return None
    hh = int(m.group(1))
    mm = int(m.group(2))
    ss = int(m.group(3))
    frac = m.group(4)
    frac_sec = float(f"0.{frac}") if frac else 0.0
    if not (0 <= hh < 24 and 0 <= mm < 60 and 0 <= ss < 60):
        return None
    return round(hh * 3600.0 + mm * 60.0 + ss + frac_sec, 6)


def extract_epoch_anchor_from_rows(
    rows: Sequence[dict[str, Any]],
    slots_per_sec: float = 2000.0,
) -> dict[str, Any]:
    """从有效数据行提取首个 (radio_slot, uwTime) 时钟锚点供前端零冗余换算双行刻度。"""
    min_slot: int | None = None
    for r in rows:
        rs = r.get("radio_slot")
        if rs is None:
            continue
        slot_i = int(rs)
        if min_slot is None or slot_i < min_slot:
            min_slot = slot_i
        sec = parse_uwtime_sec_of_day(r.get("uwTime"))
        if sec is not None:
            return {
                "baseSlot": slot_i,
                "baseSecOfDay": sec,
                "slotsPerSec": float(slots_per_sec),
                "hasWallTime": True,
            }
    return {
        "baseSlot": int(min_slot or 0),
        "baseSecOfDay": 0.0,
        "slotsPerSec": float(slots_per_sec),
        "hasWallTime": False,
    }


def _build_pointer_customdata(tr: TraceSeriesInput) -> list[list[int]]:
    return [
        [
            int(tr.record_ids[i]),
            int(tr.file_indices[i]),
            int(tr.file_row_ids[i]),
            int(tr.radio_slots[i]),
        ]
        for i in range(len(tr.radio_slots))
    ]


def _compute_initial_dual_ticks(
    x_min: int,
    x_max: int,
    epoch_anchor: dict[str, Any],
) -> tuple[list[int], list[str]]:
    lo = min(x_min, x_max)
    hi = max(x_min, x_max)
    span = max(1, hi - lo)
    slots_per_sec = float(epoch_anchor.get("slotsPerSec", 2000.0))
    show_ms = (span / slots_per_sec) <= 2.0
    has_wall = bool(epoch_anchor.get("hasWallTime", False))
    base_slot = int(epoch_anchor.get("baseSlot", lo))
    base_sec = float(epoch_anchor.get("baseSecOfDay", 0.0))

    vals: list[int] = []
    texts: list[str] = []
    for i in range(7):
        r = round(lo + (i / 6.0) * span)
        vals.append(r)
        in_cycle = r % 20480
        frm = in_cycle // 20
        slot_in_f = in_cycle % 20
        sub_row = f"F:{frm}/{slot_in_f}" if show_ms else f"F:{frm}"
        if has_wall:
            total_ms = round(base_sec * 1000.0 + (r - base_slot) * (1000.0 / slots_per_sec))
            day_ms = total_ms % 86_400_000
            h = day_ms // 3_600_000
            m = (day_ms % 3_600_000) // 60_000
            s = (day_ms % 60_000) // 1_000
            ms = day_ms % 1_000
            top_row = f"{h:02d}:{m:02d}:{s:02d}.{ms:03d}" if show_ms else f"{h:02d}:{m:02d}:{s:02d}"
        else:
            top_row = f"slot {r}"
        texts.append(f"{top_row}<br>{sub_row}")
    return vals, texts


def render_multi_scattergl_html(
    output_path: Path | str,
    artifact_id: str,
    title: str,
    subplots: Sequence[SubplotMetricSpec],
    split_policy: str,
    file_map: dict[int, str],
    run_ids: Sequence[str] = (),
    highlights: Sequence[HighlightZone] = (),
    epoch_anchor: dict[str, Any] | None = None,
    warn_max_points: int = 500_000,
) -> Path:
    """渲染 1～3 个指标共享 radio_slot X 轴联动的纯散点 WebGL (go.Scattergl, mode='markers') 独立 HTML。"""
    if not subplots:
        raise ValueError("At least one SubplotMetricSpec is required.")
    if len(subplots) > 3:
        raise ValueError("plot_scatter supports at most 3 stacked subplots to preserve readability.")

    total_points = sum(
        len(tr.radio_slots)
        for sp in subplots
        for tr in sp.traces
        if not tr.is_extreme_overlay
    )
    if total_points > warn_max_points:
        raise ValueError(
            f"Chart point count ({total_points}) exceeds safety limit ({warn_max_points}). "
            f"Please narrow scope by logicCellId, crnti/segment_id, or slot_range."
        )

    n_rows = len(subplots)
    titles = [
        sp.subtitle
        or (
            f"图 {idx}: {sp.metric_name} ({sp.unit})"
            if sp.unit and sp.unit != "raw"
            else f"图 {idx}: {sp.metric_name} [raw]"
        )
        for idx, sp in enumerate(subplots, start=1)
    ]
    fig = make_subplots(
        rows=n_rows,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.07 if n_rows > 1 else 0.0,
        subplot_titles=titles,
    )

    color_lookup: dict[str, str] = {}
    shown_legend_groups: set[str] = set()
    all_slots: list[int] = []

    for row_idx, sp in enumerate(subplots, start=1):
        unit_str = sp.unit if sp.unit and sp.unit != "raw" else "raw"
        y_label = f"{sp.metric_name} ({unit_str})" if unit_str != "raw" else f"{sp.metric_name} [raw]"
        fig.update_yaxes(title_text=y_label, row=row_idx, col=1, gridcolor="#1e293b")

        for tr in sp.traces:
            if not tr.radio_slots:
                continue
            all_slots.extend(int(s) for s in tr.radio_slots)
            cds = _build_pointer_customdata(tr)
            texts = tr.hover_extras if tr.hover_extras else [""] * len(tr.radio_slots)
            legend_key = "extreme_overlay" if tr.is_extreme_overlay else tr.name
            show_leg = legend_key not in shown_legend_groups
            shown_legend_groups.add(legend_key)

            if tr.is_extreme_overlay:
                marker_cfg: dict[str, Any] = {
                    "symbol": "diamond-open",
                    "size": 9,
                    "color": "#f43f5e",
                    "line": {"width": 1.8, "color": "#f43f5e"},
                }
            else:
                if tr.color:
                    col_hex = tr.color
                else:
                    if tr.name not in color_lookup:
                        color_lookup[tr.name] = _COLOR_PALETTE[len(color_lookup) % len(_COLOR_PALETTE)]
                    col_hex = color_lookup[tr.name]
                marker_cfg = {
                    "symbol": "circle",
                    "size": 5,
                    "color": col_hex,
                    "opacity": 0.82,
                }

            fig.add_trace(
                go.Scattergl(
                    name=tr.name,
                    legendgroup=legend_key,
                    showlegend=show_leg,
                    x=[int(x) for x in tr.radio_slots],
                    y=[float(y) for y in tr.values],
                    mode="markers",  # v5.1 铁律：纯散点不连线！
                    marker=marker_cfg,
                    customdata=cds,
                    text=texts,
                    hovertemplate=(
                        "<b>%{fullData.name}</b><br>"
                        "radio_slot: %{customdata[3]} %{text}<br>"
                        f"{sp.metric_name}: %{{y}} {sp.unit}<br>"
                        "源文件#行: %{customdata[1]}:%{customdata[2]} "
                        "(record_id: %{customdata[0]})<extra></extra>"
                    ),
                ),
                row=row_idx,
                col=1,
            )

    for hz in highlights:
        fig.add_vrect(
            x0=hz.start_slot,
            x1=hz.end_slot,
            fillcolor=hz.color,
            line_width=1,
            line_dash="dash",
            line_color="rgba(248, 113, 113, 0.65)",
            annotation_text=hz.label,
            annotation_position="top left",
        )

    x_min = min(all_slots) if all_slots else 0
    x_max = max(all_slots) if all_slots else 2000
    if x_max <= x_min:
        x_max = x_min + 200
    pad_slots = max(20, int((x_max - x_min) * 0.015))
    default_x_range = [x_min - pad_slots, x_max + pad_slots]

    eff_anchor = epoch_anchor or {
        "baseSlot": x_min,
        "baseSecOfDay": 0.0,
        "slotsPerSec": 2000.0,
        "hasWallTime": False,
    }
    init_vals, init_texts = _compute_initial_dual_ticks(
        default_x_range[0], default_x_range[1], eff_anchor
    )

    for r_i in range(1, n_rows + 1):
        fig.update_xaxes(gridcolor="#1e293b", row=r_i, col=1)
    fig.update_xaxes(
        range=default_x_range,
        tickmode="array",
        tickvals=init_vals,
        ticktext=init_texts,
        title_text="时间 / 无线帧时隙（底层线性坐标 radio_slot，0.5ms/slot）",
        row=n_rows,
        col=1,
    )

    chart_min_height = 460 if n_rows == 1 else (620 if n_rows == 2 else 780)
    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor="#0b1220",
        plot_bgcolor="#0f172a",
        height=chart_min_height,
        margin={"l": 64, "r": 24, "t": 44, "b": 56},
        hovermode="closest",
        dragmode="zoom",
        legend={"orientation": "h", "yanchor": "bottom", "y": 1.03, "xanchor": "left", "x": 0},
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

    bottom_xaxis_key = "xaxis" if n_rows == 1 else f"xaxis{n_rows}"
    metric_names = [sp.metric_name for sp in subplots]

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
        chart_min_height_px=chart_min_height,
        plotly_div_html=plotly_div,
        metrics_csv=",".join(metric_names),
        artifact_id_json=safe_json_dumps(artifact_id),
        run_ids_json=safe_json_dumps(list(run_ids)),
        metrics_json=safe_json_dumps(metric_names),
        file_map_json=safe_json_dumps({str(k): v for k, v in file_map.items()}),
        epoch_anchor_json=safe_json_dumps(eff_anchor),
        default_x_range_json=safe_json_dumps(default_x_range),
        bottom_xaxis_key_json=safe_json_dumps(bottom_xaxis_key),
    )

    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(html_text, encoding="utf-8")
    return out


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
    epoch_anchor: dict[str, Any] | None = None,
    warn_max_points: int = 500_000,
    **_legacy_kwargs: Any,
) -> Path:
    """单指标纯散点 HTML 快捷入口（底层委托给 render_multi_scattergl_html）。"""
    return render_multi_scattergl_html(
        output_path=output_path,
        artifact_id=artifact_id,
        title=title,
        subplots=[SubplotMetricSpec(metric_name=metric_name, unit=unit, traces=traces)],
        split_policy=split_policy,
        file_map=file_map,
        run_ids=run_ids,
        highlights=highlights,
        epoch_anchor=epoch_anchor,
        warn_max_points=warn_max_points,
    )


def build_scatter_traces_from_rows(
    rows: Sequence[dict[str, Any]],
    metric_col: str,
    data_level: str,
    file_id_to_name: dict[str, str],
    drill_level: DrillLevel = "resource",
    color_by: str | None = None,
    stitch_across_crnti: bool = False,
    extreme_bounds: dict[str, float] | tuple[float, float] | None = None,
) -> tuple[list[TraceSeriesInput], dict[int, str], str, int]:
    """按 color_by 或 (drill_level + data_level) 将有效观测点拆分为纯散点分色序列，并叠加物理极端值空心菱形层。"""
    file_map: dict[int, str] = {}
    fid_to_idx: dict[str, int] = {}
    for idx, (fid, fname) in enumerate(sorted(file_id_to_name.items())):
        fid_to_idx[fid] = idx
        file_map[idx] = fname

    multi_run = len({str(r.get("run_id", "")) for r in rows if r.get("run_id")}) > 1

    if color_by:
        split_policy = f"color_by={color_by}"
    elif stitch_across_crnti:
        split_policy = (
            "UDT single-UE stitched: cell_key"
            if (drill_level == "cell" or data_level == "cell")
            else (
                "UDT single-UE stitched: domain_id"
                if (drill_level == "segment" or data_level == "ue")
                else "UDT single-UE stitched: (domain_id, resourceId)"
            )
        )
    elif drill_level == "cell" or data_level == "cell":
        split_policy = "cell: logicCellId"
    elif drill_level == "segment" or data_level == "ue":
        split_policy = "segment: segment_id"
    elif drill_level == "freq_rb":
        split_policy = "freq_rb: RB[start..end)"
    else:
        split_policy = "resource: (segment_id, resourceId)"

    grouped: dict[str, list[dict[str, Any]]] = {}
    extreme_rows: list[dict[str, Any]] = []

    for r in rows:
        val = r.get(metric_col)
        rslot = r.get("radio_slot")
        if val is None or rslot is None:
            continue
        fval = float(val)
        run_prefix = f"{r.get('run_id')} | " if multi_run and r.get("run_id") else ""

        if color_by:
            if color_by == "rb_band":
                rbs = r.get("freqUserRbStart", "na")
                rbn = r.get("freqUserRbNum", "na")
                gkey = f"{run_prefix}RB[{rbs},+{rbn})"
            else:
                gkey = f"{run_prefix}{color_by}={r.get(color_by, 'na')}"
        elif drill_level == "cell" or data_level == "cell":
            lcid = r.get("logicCellId")
            gkey = f"{run_prefix}cell={lcid}" if lcid is not None else f"{run_prefix}{r.get('cell_key', 'cell')}"
        elif stitch_across_crnti:
            dom = r.get("domain_id") or "dom"
            if drill_level == "segment" or data_level == "ue":
                gkey = f"{run_prefix}UDT_UE ({dom})"
            elif drill_level == "freq_rb":
                rbs = r.get("freqUserRbStart", "na")
                rbn = r.get("freqUserRbNum", "na")
                gkey = f"{run_prefix}UDT_UE | RB[{rbs},+{rbn})"
            else:
                gkey = f"{run_prefix}UDT_UE ({dom}) | res={r.get('resourceId', 'na')}"
        elif drill_level == "segment" or data_level == "ue":
            gkey = f"{run_prefix}{r.get('segment_id') or r.get('crnti', 'ue')}"
        elif drill_level == "freq_rb":
            rbs = r.get("freqUserRbStart", "na")
            rbn = r.get("freqUserRbNum", "na")
            gkey = f"{run_prefix}RB[{rbs},+{rbn})"
        else:
            seg = r.get("segment_id") or f"rnti_{r.get('crnti', 'na')}"
            res = r.get("resourceId", "na")
            gkey = f"{run_prefix}{seg} | res={res}"

        grouped.setdefault(gkey, []).append(r)

        is_ext = bool(r.get("is_extreme_value", False))
        if extreme_bounds is not None:
            if isinstance(extreme_bounds, dict):
                lo_b = extreme_bounds.get("low")
                hi_b = extreme_bounds.get("high")
                if lo_b is not None and fval < float(lo_b):
                    is_ext = True
                if hi_b is not None and fval > float(hi_b):
                    is_ext = True
            elif len(extreme_bounds) >= 2:
                lo_b, hi_b = extreme_bounds[0], extreme_bounds[1]
                is_ext = is_ext or (fval < float(lo_b) or fval > float(hi_b))
        if is_ext:
            extreme_rows.append(r)

    def _pack_trace(name: str, items: list[dict[str, Any]], is_ext_overlay: bool = False) -> TraceSeriesInput:
        items_sorted = sorted(items, key=lambda x: (int(x["radio_slot"]), int(x["file_row_id"])))
        rslots: list[int] = []
        vals: list[float] = []
        rec_ids: list[int] = []
        f_idxs: list[int] = []
        f_rows: list[int] = []
        extras: list[str] = []
        for item in items_sorted:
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
            rnti_tag = f" crnti={item.get('crnti')}" if item.get("crnti") is not None else ""
            res_tag = f" res={item.get('resourceId')}" if item.get("resourceId") is not None else ""
            ext = (
                f"| {t_str} F:{sfn}/{slot_in_f}{rnti_tag}{res_tag}"
                if sfn is not None
                else f"{rnti_tag}{res_tag}"
            )
            extras.append(ext)
        return TraceSeriesInput(
            name=name,
            radio_slots=rslots,
            values=vals,
            record_ids=rec_ids,
            file_indices=f_idxs,
            file_row_ids=f_rows,
            hover_extras=extras,
            is_extreme_overlay=is_ext_overlay,
        )

    traces: list[TraceSeriesInput] = [
        _pack_trace(gname, grows, is_ext_overlay=False)
        for gname, grows in sorted(grouped.items())
    ]
    if extreme_rows:
        traces.append(_pack_trace("物理极端值 (is_extreme_value)", extreme_rows, is_ext_overlay=True))

    return traces, file_map, split_policy, len(extreme_rows)


# 保持旧函数名兼容别名（内部同样输出纯散点分色序列）
def build_series_traces_from_rows(
    rows: Sequence[dict[str, Any]],
    metric_col: str,
    data_level: str,
    file_id_to_name: dict[str, str],
    stitch_across_crnti: bool = False,
) -> tuple[list[TraceSeriesInput], dict[int, str], str]:
    traces, file_map, split_policy, _ = build_scatter_traces_from_rows(
        rows=rows,
        metric_col=metric_col,
        data_level=data_level,
        file_id_to_name=file_id_to_name,
        drill_level="resource" if data_level == "resource" else ("segment" if data_level == "ue" else "cell"),
        stitch_across_crnti=stitch_across_crnti,
    )
    return traces, file_map, split_policy
