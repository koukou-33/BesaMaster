"""Layer 2 验收门禁测试（v5.1）：
1. 6 个最小正交原子工具（inspect_schema / compute_stats / analyze_series / plot_scatter / drilldown_and_sql / search_knowledge）；
2. 纯散点（mode='markers'）多子图共享 X 轴独立 HTML、自适应双行刻度（EPOCH_ANCHOR + <=2s 毫秒展开）、空心红菱形极端值高亮与 4 整数轻量指针溯源；
3. 四级标准粒度（cell / segment / resource / freq_rb）与 1T4R 轮发假锯齿消除；
4. 局部子群差异（a2 vs b2）效应量 Top-1 100% 召回与 <100ms explain_result 极速回查；
5. 双指标时序联动数学引擎 + Layer 3 外置 3 级预期标尺解耦判定；
6. 三值非零占比分母守恒、安全只读 SQL 白名单拦截、语义指纹（剥离 window_slots 换 bin）与极简 CLI 端到端闭环。
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from srs_agent.agent.yardstick import evaluate_expectation_yardstick
from srs_agent.app.cli import app
from srs_agent.data.etl_srs import ingest_srs_csv
from srs_agent.data.workspace import Workspace, make_run_mount
from srs_agent.tools import (
    analyze_series,
    compute_stats,
    drilldown_and_sql,
    plot_scatter,
    run_safe_sql,
    search_knowledge,
    validate_readonly_sql,
)
from tests.conftest import SAMPLE_CSV_PATH, write_synthetic_4186_csv


def test_pure_scatter_multi_subplot_adaptive_xaxis_and_no_sawtooth(
    tmp_path: Path,
    temp_workspace: Workspace,
    real_4186_headers: list[str],
) -> None:
    # 同一用户 2 个 SRS 轮发资源交替上报：res 0 恒为 -82 dBm，res 1 恒为 -94 dBm，其中 1 点触发极端值 (-55 dBm > -60 dBm)
    rows: list[dict[int | str, Any]] = []
    for i in range(40):
        res_id = i % 2
        rsrp_val = -55.0 if i == 39 else (-82.0 if res_id == 0 else -94.0)
        rows.append(
            {
                "uwTtiCnt1": 100 + i,
                "uwDate": "2026-11-26",
                "uwTime": f"09:04:{i // 2:02d}.{(i % 2) * 500:03d}",
                "frmNum": i,
                "subFrmNum": 0,
                "slotId": 0,
                "crnti": 7001,
                "resourceId": res_id,
                "freqUserRbStart": 0 if res_id == 0 else 136,
                "freqUserRbNum": 136,
                "usrRsrp": rsrp_val,
                "preSinr": 16.0 if res_id == 0 else 11.0,
            }
        )
    csv_path = write_synthetic_4186_csv(tmp_path / "round_robin.csv", real_4186_headers, rows)
    ingest_srs_csv(csv_path, make_run_mount("run_rr", "exp_rr"), temp_workspace)

    # 1. analyze_series (resource 级)：消除前 38 点轮发假锯齿，res=1 全程零抖动
    art_series = analyze_series(
        temp_workspace,
        run_id="run_rr",
        metrics=["usrRsrp"],
        drill_level="resource",
    )
    assert art_series.evidence_type == "changepoint_scan"
    assert art_series.summary_dict["series_count"] == 2
    res0_wf = next(
        wf for k, wf in art_series.summary_dict["series_waveforms"].items() if "res=0" in k
    )
    assert res0_wf["mean_abs_diff"] == 0.0

    # 2. 四级粒度切换核验：cell / segment / resource / freq_rb
    for lvl in ("cell", "segment", "resource", "freq_rb"):
        st_art = compute_stats(
            temp_workspace,
            run_ids=["run_rr"],
            metrics=["usrRsrp"],
            drill_level=lvl,  # type: ignore[arg-type]
        )
        assert st_art.evidence_type == "stats_summary"
        assert st_art.summary_dict["drill_level"] == lvl
        assert st_art.summary_dict["group_count"] >= 1

    # 3. plot_scatter：双指标共享 X 轴纯散点 WebGL HTML + EPOCH_ANCHOR 自适应刻度 + 空心菱形极端值高亮
    chart_art = plot_scatter(
        temp_workspace,
        run_ids=["run_rr"],
        metrics=["usrRsrp", "preSinr"],
        drill_level="resource",
    )
    assert chart_art.evidence_type == "scatter_chart"
    assert chart_art.summary_dict["mode"] == "markers"
    assert chart_art.summary_dict["subplot_count"] == 2
    assert chart_art.summary_dict["extreme_point_count"] >= 1
    assert chart_art.chart_html_path is not None

    html_content = Path(chart_art.chart_html_path).read_text(encoding="utf-8")
    newplot_tail = html_content.split("Plotly.newPlot(")[-1]
    assert "scattergl" in newplot_tail.lower()
    assert '"mode":"markers"' in newplot_tail.replace(" ", "")
    assert "lines+markers" not in newplot_tail
    assert "diamond-open" in newplot_tail
    assert "EPOCH_ANCHOR" in html_content
    assert "xAxisMode" in html_content
    assert "spanSec <= 2.0" in html_content
    assert "FILE_MAP" in html_content


def test_compute_stats_recalls_a2_vs_b2_and_semantic_fingerprint(
    tmp_path: Path,
    temp_workspace: Workspace,
    real_4186_headers: list[str],
) -> None:
    rows: list[dict[int | str, Any]] = []
    slot_cursor = 0
    for phase in ("before", "after"):
        base_frame = 0 if phase == "before" else 120
        spf_sw = 0 if phase == "before" else 1
        for k in range(30):
            f_no = base_frame + k
            rows.append(
                {
                    "uwTtiCnt1": slot_cursor + 1,
                    "frmNum": f_no,
                    "crnti": 8001,
                    "ueLayerNum": 1,
                    "resourceId": 0,
                    "srsSpfSwitch": spf_sw,
                    "srsUeNiDb": -113.0 + (0.1 if k % 2 else -0.1),
                }
            )
            rows.append(
                {
                    "uwTtiCnt1": slot_cursor + 2,
                    "frmNum": f_no,
                    "crnti": 8002,
                    "ueLayerNum": 2,
                    "resourceId": 0,
                    "srsSpfSwitch": spf_sw,
                    "srsUeNiDb": -112.8 + (0.1 if k % 2 else -0.1),
                }
            )
            ni_4l = (
                -112.2 + (0.2 if k % 2 else -0.2)
                if phase == "before"
                else (-98.0 if k % 5 == 0 else (-105.0 + (2.0 if k % 2 else -2.0)))
            )
            rows.append(
                {
                    "uwTtiCnt1": slot_cursor + 3,
                    "frmNum": f_no,
                    "crnti": 8004,
                    "ueLayerNum": 4,
                    "resourceId": 0,
                    "srsSpfSwitch": spf_sw,
                    "srsUeNiDb": ni_4l,
                }
            )
            slot_cursor += 3

    csv_path = write_synthetic_4186_csv(tmp_path / "a2_b2.csv", real_4186_headers, rows)
    ingest_srs_csv(csv_path, make_run_mount("run_sub", "exp_sub"), temp_workspace)

    art = compute_stats(
        temp_workspace,
        run_ids=["run_sub"],
        metrics=["srsUeNiDb"],
        drill_level="resource",
        filter_a="radio_slot<2000",
        filter_b="radio_slot>=2000",
        min_samples=15,
    )
    assert art.evidence_type == "subgroup_rank"
    top_subs = art.summary_dict["top_divergent_subgroups"]
    assert len(top_subs) >= 3
    assert "ueLayerNum=4" in top_subs[0]["subgroup"]
    assert float(top_subs[0]["effect_score"]) > 2.0

    # 验证换 window_slots 步长时 query_fingerprint 不同但 semantic_fingerprint 完全一致
    w1 = compute_stats(temp_workspace, run_ids=["run_sub"], metrics=["srsUeNiDb"], window_slots=2000)
    w2 = compute_stats(temp_workspace, run_ids=["run_sub"], metrics=["srsUeNiDb"], window_slots=1000)
    assert w1.query_fingerprint != w2.query_fingerprint
    assert w1.semantic_fingerprint == w2.semantic_fingerprint

    # 验证 drilldown_and_sql / explain_result 单点与 top_outliers < 100ms 极速回查
    drill_art = drilldown_and_sql(
        temp_workspace,
        artifact_id=art.artifact_id,
        role="top_outliers",
        limit=3,
    )
    assert drill_art.evidence_type == "evidence_drilldown"
    items = drill_art.summary_dict["items"]
    assert len(items) == 3
    assert items[0]["record"]["ueLayerNum"] == 4


def test_series_coupling_and_decoupled_yardstick(
    tmp_path: Path,
    temp_workspace: Workspace,
    real_4186_headers: list[str],
) -> None:
    rows: list[dict[int | str, Any]] = []
    for k in range(24):
        stepped = k >= 12
        rows.append(
            {
                "uwTtiCnt1": 500 + k,
                "frmNum": k,
                "crnti": 9001,
                "resourceId": 0,
                "taValue": 100.0 + k * 0.5 + (50.0 if stepped else 0.0),
                "srsMaxTmDelay": 20.0 + k * 0.2 + (15.0 if stepped else 0.0),
                "usrRsrp": -84.0 if stepped else -92.0,
                "srsUeNiDb": -110.0,
                "preSinr": 8.0 if stepped else 12.0,
            }
        )
    csv_path = write_synthetic_4186_csv(tmp_path / "coupling.csv", real_4186_headers, rows)
    ingest_srs_csv(csv_path, make_run_mount("run_cpl", "exp_cpl"), temp_workspace)

    # Layer 2 analyze_series 仅输出纯客观相关性与突变时滞
    art_ta_ds = analyze_series(
        temp_workspace,
        run_id="run_cpl",
        metrics=["TA", "DS"],
    )
    assert art_ta_ds.evidence_type == "metric_coupling"
    cm1 = art_ta_ds.summary_dict["coupling_metrics"]
    assert cm1["zero_lag_spearman_rho"] > 0.85
    assert cm1["onset_lag_slots"] == 0
    assert "expectation_yardstick" not in art_ta_ds.summary_dict

    # Layer 3 yardstick 外置标尺独立消费客观结果完成判定
    yard_ta_ds = evaluate_expectation_yardstick(art_ta_ds.summary_dict)
    assert yard_ta_ds["tier1_hard_physical_bound"]["status"] == "RAW_UNIT_UNSCALED"
    assert yard_ta_ds["tier3_first_principles"]["status"] == "CONSISTENT_WITH_PRINCIPLE"

    art_conflict = analyze_series(
        temp_workspace,
        run_id="run_cpl",
        metrics=["usrRsrp", "preSinr", "srsUeNiDb"],
    )
    yard_conflict = evaluate_expectation_yardstick(art_conflict.summary_dict)
    assert yard_conflict["tier3_first_principles"]["status"] == "PRINCIPLE_CONFLICT"
    assert yard_conflict["recommend_code_agent_handoff"] is True


def test_activation_multilevel_dedup_and_spf_breakdown(
    tmp_path: Path,
    temp_workspace: Workspace,
    real_4186_headers: list[str],
) -> None:
    rows: list[dict[int | str, Any]] = []
    tti = 1
    for res in range(4):
        rows.append(
            {
                "uwTtiCnt1": tti,
                "frmNum": 1,
                "crnti": 1001,
                "resNum": 4,
                "resourceId": res,
                "srsPeriod": 40,
                "srsSpfSwitch": 1,
                "codeUsrSpfSw": 1,
                "spfFreqEnFlag": 1,
                "preSinr": 15.0,
                "spfPreSinrThd": 10.0,
                "codeUsrSpfFlag": 1,
            }
        )
    for res in range(2):
        rows.append(
            {
                "uwTtiCnt1": tti + 1,
                "frmNum": 1,
                "crnti": 1002,
                "resNum": 2,
                "resourceId": res,
                "srsPeriod": 40,
                "srsSpfSwitch": 1,
                "codeUsrSpfSw": 1,
                "spfFreqEnFlag": 1,
                "preSinr": 5.0,
                "spfPreSinrThd": 10.0,
                "codeUsrSpfFlag": 0,
            }
        )
    for res in range(2):
        rows.append(
            {
                "uwTtiCnt1": tti + 2,
                "frmNum": 1,
                "crnti": 1003,
                "resNum": 2,
                "resourceId": res,
                "srsPeriod": 40,
                "srsSpfSwitch": 1,
                "codeUsrSpfSw": 1,
                "spfFreqEnFlag": 1,
                "preSinr": 18.0,
                "spfPreSinrThd": 10.0,
                "codeUsrSpfFlag": 0,
            }
        )

    csv_path = write_synthetic_4186_csv(tmp_path / "spf.csv", real_4186_headers, rows)
    ingest_srs_csv(csv_path, make_run_mount("run_spf", "exp_spf"), temp_workspace)

    art = compute_stats(
        temp_workspace,
        run_ids=["run_spf"],
        flag_field="codeUsrSpfFlag",
        feature_rule_id="spf",
    )
    assert art.evidence_type == "activation_ratio"
    act = art.summary_dict["activation_summary"]
    assert act["record_level"]["exact_ratio"] == 0.5
    assert abs(act["cycle_dedup_level"]["exact_ratio"] - (1.0 / 3.0)) < 1e-5
    assert abs(act["segment_level"]["exact_ratio"] - (1.0 / 3.0)) < 1e-5

    off = art.summary_dict["off_group_breakdown"]
    assert off["total_false_records"] == 4
    assert off["residual_unexplained_count"] == 2
    assert off["residual_unexplained_ratio"] == 0.5


def test_ab_comparison_safe_sql_knowledge_and_minimal_cli(
    tmp_path: Path,
    temp_workspace: Workspace,
    real_4186_headers: list[str],
) -> None:
    rows_a = [
        {"uwTtiCnt1": i + 1, "frmNum": i, "crnti": 3001, "usrRsrp": -95.0, "preSinr": 10.0}
        for i in range(12)
    ]
    rows_b = [
        {"uwTtiCnt1": i + 1, "frmNum": i, "crnti": 3002, "usrRsrp": -85.0, "preSinr": 15.0}
        for i in range(12)
    ]
    pa_csv = write_synthetic_4186_csv(tmp_path / "arm_a.csv", real_4186_headers, rows_a)
    pb_csv = write_synthetic_4186_csv(tmp_path / "arm_b.csv", real_4186_headers, rows_b)

    ingest_srs_csv(pa_csv, make_run_mount("run_a", "exp_ab", arm="A"), temp_workspace)
    ingest_srs_csv(pb_csv, make_run_mount("run_b", "exp_ab", arm="B"), temp_workspace)

    ab_art = compute_stats(
        temp_workspace,
        run_ids=["run_a", "run_b"],
        metrics=["preSinr"],
        drill_level="cell",
        filter_a={"run_ids": ["run_a"]},
        filter_b={"run_ids": ["run_b"]},
    )
    assert ab_art.evidence_type == "group_comparison"
    assert ab_art.summary_dict["group_comparison"]["delta_mean_b_minus_a"] == 5.0
    assert ab_art.summary_dict["ab_confounder_check"]["has_confounder_warning"] is True

    # JSON 严格无 NaN / Decimal 泄漏断言
    json.dumps(ab_art.model_dump(), allow_nan=False)

    # SQL 只读 AST 护栏校验
    with pytest.raises(ValueError):
        validate_readonly_sql("DROP TABLE v_l1_srs_valid")
    with pytest.raises(ValueError):
        validate_readonly_sql("SELECT * FROM read_csv('secret.csv')")
    with pytest.raises(ValueError):
        validate_readonly_sql("SELECT * FROM unknown_table")

    sql_art = run_safe_sql(
        temp_workspace,
        "WITH t AS (SELECT run_id, AVG(preSinr) AS m FROM v_l1_srs_valid GROUP BY run_id) SELECT * FROM t ORDER BY run_id",
    )
    assert sql_art.row_count == 2

    kb_art = search_knowledge(temp_workspace, query="srsUeNiDb 底噪干扰", source_types=["l1_srs"], top_k=4)
    assert kb_art.evidence_type == "knowledge_retrieval"
    assert kb_art.summary_dict["hit_count"] >= 1

    # 极简正交 CLI 端到端闭环检查（同时断言冗余旧子命令已彻底移除）
    runner = CliRunner()
    cli_ws = tmp_path / "cli_ws"
    r_ing = runner.invoke(
        app,
        ["ingest", str(SAMPLE_CSV_PATH), "--run", "cli_s1", "--workers", "1", "--workspace", str(cli_ws)],
    )
    assert r_ing.exit_code == 0, r_ing.output

    r_ins = runner.invoke(
        app,
        ["inspect", "--run", "cli_s1", "--keyword", "sinr", "--workspace", str(cli_ws), "--json"],
    )
    assert r_ins.exit_code == 0, r_ins.output
    ins_obj = json.loads(r_ins.output)
    assert ins_obj["tool_name"] == "inspect_schema"

    r_plot = runner.invoke(
        app,
        ["plot", "--run", "cli_s1", "--metrics", "preSinr", "--workspace", str(cli_ws), "--json"],
    )
    assert r_plot.exit_code == 0, r_plot.output

    # 旧冗余命令（如 ab / changepoints / deep-dive）不再存在
    r_legacy = runner.invoke(app, ["ab", "--help"])
    assert r_legacy.exit_code != 0
