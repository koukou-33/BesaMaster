"""Deterministic HTML: every displayed metric comes from a verified artifact."""

import html
import json


def escaped(value):
    return html.escape(str(value))


def render_report(folder, state, evidence):
    sections = []
    for goal in state["goals"]:
        action = goal["action"]
        title = f"{action['tool']} · {action['metric']} · {goal['status']}"
        body = "<p>尚无经过核验的工具证据。</p>"
        if goal["index"] in evidence:
            value, path = evidence[goal["index"]]
            summary = {
                k: value[k]
                for k in (
                    "statistics",
                    "counts",
                    "arms",
                    "equal_run_means",
                    "pooled_difference_b_minus_a",
                    "common_support_difference_b_minus_a",
                    "candidate_count",
                    "events_truncated",
                )
                if k in value
            }
            if "events" in value:
                summary["events_first_20"] = value["events"][:20]
            if action["tool"] == "coupling":
                summary["segments_first_20"] = [
                    {
                        k: s[k]
                        for k in (
                            "cell",
                            "crnti",
                            "start_slot",
                            "end_slot",
                            "best_exploratory_lag",
                            "third_metric_same_time",
                        )
                    }
                    for s in value["segments"][:20]
                ]
            body = (
                "<pre>"
                + escaped(json.dumps(summary, ensure_ascii=False, indent=2, allow_nan=False))
                + "</pre>"
            )
            body += f'<p>证据 <a href="{escaped(path.as_uri())}">{escaped(value["artifact_id"])}</a></p>'
            if action["tool"] == "chart":
                chart = path.parent / "chart.html"
                body += f'<p><a href="{escaped(chart.as_uri())}">打开离线图表与框选面板</a></p>'
            body += (
                "<ul>"
                + "".join("<li>" + escaped(v) + "</li>" for v in value.get("limitations", []))
                + "</ul>"
            )
        sections.append("<section><h2>" + escaped(title) + "</h2>" + body + "</section>")
    notes = state.get("plan", {}).get("needs_expert", []) if state.get("plan") else []
    document = """<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>BesaMaster 分析报告</title><style>body{font:15px/1.65 Segoe UI,Microsoft YaHei,sans-serif;background:#f2f5f9;color:#19364d;margin:0}main{max-width:1100px;margin:auto;padding:28px}section{background:white;border:1px solid #d8e1ea;border-radius:10px;padding:20px;margin:18px 0}h1{font-size:26px}h2{font-size:18px}pre{background:#f6f8fb;padding:14px;white-space:pre-wrap;overflow-wrap:anywhere;font-size:12px}a{color:#145b89}li{overflow-wrap:anywhere}.status{padding:12px;background:#e4eef6;border-radius:8px}</style><main>"""
    document += (
        "<h1>BesaMaster · 事实分析报告</h1><p>" + escaped(state["request"]["question"]) + "</p>"
    )
    document += (
        '<div class="status">停止状态：' + escaped(state["status"]) + " · 输出模式：FACT_ONLY</div>"
    )
    document += "<p>数字由本地确定性工具生成并绑定证据；模型仅参与计划。VERIFIED_FACTS 表示已核验观测事实，不代表物理根因、业务规则或整个问题已经得到结论。</p>"
    document += "".join(sections)
    if notes:
        document += (
            "<section><h2>模型提出的待确认建议（未验证）</h2><ul>"
            + "".join("<li>" + escaped(n) + "</li>" for n in notes)
            + "</ul></section>"
        )
    references = state.get("catalog", {}).get("approved_examples", [])
    if references:
        document += (
            "<section><h2>规划时参考的已审核历史案例</h2><p>历史经验用于规划，不是当前数据的证明。</p><ul>"
            + "".join(
                "<li>"
                + escaped(r["title"])
                + " · "
                + escaped(r["case_id"])
                + " / revision "
                + escaped(r["revision"])
                + "</li>"
                for r in references
            )
            + "</ul></section>"
        )
    document += (
        "<section><h2>已冻结的分析范围</h2><pre>"
        + escaped(json.dumps(state["request"], ensure_ascii=False, indent=2))
        + "</pre></section>"
    )
    document += (
        "<p>任务 "
        + escaped(state["job_id"])
        + " · 字段单位/哨兵未确认；段级与跨时钟结论见项目待确认清单。</p></main></html>"
    )
    pending = folder / "report.pending"
    pending.write_text(document, encoding="utf-8")
    pending.replace(folder / "report.html")
    return folder / "report.html"
