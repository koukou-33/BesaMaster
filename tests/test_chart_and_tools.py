"""测试 Scattergl 分线消假锯齿、a2 vs b2 子群扫描、TA+DS 联动与预期标尺、三值非零占比拆解、安全 SQL 与 CLI。"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from srs_agent.app.cli import app
from srs_agent.data.etl_srs import ingest_srs_csv
from srs_agent.data.workspace import Workspace, make_run_mount
from srs_agent.tools import (
    analyze_ab_comparison,
    analyze_metric_coupling,
    analyze_nonzero_activation,
    detect_change_points,
    explain_result,
    run_safe_sql,
    scan_subgroup_divergence,
    validate_readonly_sql,
)
from tests.conftest import SAMPLE_CSV_PATH, write_synthetic_4186_csv


def test_resource_id_split_eliminates_round_robin_sawtooth(
    tmp_path: Path,
    temp_workspace: Workspace,
    real_4186_headers: list[str],
) -> None:
    # 同一用户 2 个 SRS 轮发资源交替上报：res 0 恒为 -82 dBm，res 1 恒为 -94 dBm
    # 若不分线会产生 12 dB 剧烈假锯齿；按 (segment_id, resourceId) 分线后每条线零抖动且无假变点
    rows: list[dict[int | str, Any]] = []
    for i in range(40):
        res_id = i % 2
        rows.append(
            {
                "uwTtiCnt1": 100 + i,
                "frmNum": i,
                "subFrmNum": 0,
                "slotId": 0,
                "crnti": 7001,
                "resourceId": res_id,
                "usrRsrp": -82.0 if res_id == 0 else -94.0,
            }
        )
    csv_path = write_synthetic_4186_csv(tmp_path / "round_robin.csv", real_4186_headers, rows)
    ingest_srs_csv(csv_path, make_run_mount("run_rr", "exp_rr"), temp_workspace)

    art = detect_change_points(temp_workspace, run_id="run_rr", metric="usrRsrp")
    assert art.summary_dict["series_count"] == 2
    assert art.summary_dict["change_point_count"] == 0
    for wf in art.summary_dict["series_waveforms"].values():
        assert wf["mean_abs_diff"] == 0.0

    assert art.chart_html_path is not None
    html_content = Path(art.chart_html_path).read_text(encoding="utf-8")
    assert "scattergl" in html_content.lower()
    assert "FILE_MAP" in html_content
    assert "plotly_selected" in html_content


def test_subgroup_scan_recalls_a2_vs_b2_and_drilldown(
    tmp_path: Path,
    temp_workspace: Workspace,
    real_4186_headers: list[str],
) -> None:
    # 构造开关切换前后数据 (split_slot = 2000)：
    # ueLayerNum=1 与 ueLayerNum=2 占大多数样本，切换前后底噪平稳 (-113 dBm)；
    # 仅 ueLayerNum=4 子群 (a2 vs b2) 在切换后底噪从 -112 dBm 恶化抬升至 -104 dBm 并伴随尖峰振荡
    rows: list[dict[int | str, Any]] = []
    slot_cursor = 0
    for phase in ("before", "after"):
        base_frame = 0 if phase == "before" else 120  # 120 * 20 = 2400 > 2000
        spf_sw = 0 if phase == "before" else 1
        for k in range(30):
            f_no = base_frame + k
            # 1流与2流正常背景用户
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
            # 4流目标子群 (a2 vs b2)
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

    art = scan_subgroup_divergence(
        temp_workspace,
        metric="srsUeNiDb",
        run_id="run_sub",
        split_slot=2000,
        min_samples=15,
    )
    top_subs = art.summary_dict["top_divergent_subgroups"]
    assert len(top_subs) >= 3
    # Top-1 必须命中包含 ueLayerNum=4 的异常切片
    assert "ueLayerNum=4" in top_subs[0]["subgroup"]
    assert float(top_subs[0]["effect_score"]) > 2.0

    # 验证基于 artifact_id 的 top_outliers 极速回查
    drill = explain_result(
        temp_workspace,
        artifact_id=art.artifact_id,
        role="top_outliers",
        limit=3,
    )
    assert len(drill["items"]) == 3
    assert drill["items"][0]["record"]["ueLayerNum"] == 4


def test_ta_ds_coupling_and_principle_conflict_detection(
    tmp_path: Path,
    temp_workspace: Workspace,
    real_4186_headers: list[str],
) -> None:
    rows: list[dict[int | str, Any]] = []
    for k in range(24):
        stepped = k >= 12
        # 1) TA 与 DS 同步阶跃；2) usrRsrp 上升 +8dB、NI 不变，但 preSinr 反而下跌 -4dB（违背第一性原理！）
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

    # 校验 TA + DS 同步变化识别与 raw 未定标安全保护
    art_ta_ds = analyze_metric_coupling(
        temp_workspace,
        run_id="run_cpl",
        metric_x="TA",
        metric_y="DS",
    )
    s1 = art_ta_ds.summary_dict
    assert s1["spearman_zero_lag"] > 0.85
    assert s1["onset_lag_slots_y_minus_x"] == 0
    assert (
        s1["expectation_yardstick"]["tier1_hard_physical_bound"]["status"]
        == "RAW_UNIT_UNSCALED"
    )
    assert (
        s1["expectation_yardstick"]["tier3_first_principles"]["status"]
        == "CONSISTENT_WITH_PRINCIPLE"
    )

    # 校验 RSRP↑ & NI≈ 但 SINR↓ 触发 PRINCIPLE_CONFLICT 与 Code Agent 交接建议
    art_conflict = analyze_metric_coupling(
        temp_workspace,
        run_id="run_cpl",
        metric_x="usrRsrp",
        metric_y="preSinr",
        third_metrics=["srsUeNiDb"],
    )
    yard = art_conflict.summary_dict["expectation_yardstick"]
    assert yard["tier3_first_principles"]["status"] == "PRINCIPLE_CONFLICT"
    assert yard["recommend_code_agent_handoff"] is True


def test_activation_multilevel_dedup_and_spf_breakdown(
    tmp_path: Path,
    temp_workspace: Workspace,
    real_4186_headers: list[str],
) -> None:
    # UE1 (1T4R: 4 个 resourceId，全部激活 codeUsrSpfFlag=1)
    # UE2 (2T4R: 2 个 resourceId，未激活 codeUsrSpfFlag=0，原因为 preSinr < spfPreSinrThd)
    # UE3 (2T4R: 2 个 resourceId，满足全部 5 条件但 codeUsrSpfFlag=0，归入 residual_unexplained)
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

    art = analyze_nonzero_activation(
        temp_workspace,
        run_ids=["run_spf"],
        metric="codeUsrSpfFlag",
        feature_id="spf",
    )
    act = art.summary_dict["activation_summary"]
    # 条目级因 1T4R 占 4 行，占比为 4 / 8 = 0.5；而轮发周期去重级与连接段级均为 1 / 3 = 0.333333
    assert act["record_level"]["exact_ratio"] == 0.5
    assert abs(act["cycle_dedup_level"]["exact_ratio"] - (1.0 / 3.0)) < 1e-5
    assert abs(act["segment_level"]["exact_ratio"] - (1.0 / 3.0)) < 1e-5

    off = art.summary_dict["off_group_breakdown"]
    assert off["total_false_records"] == 4
    assert off["residual_unexplained_count"] == 2
    assert off["residual_unexplained_ratio"] == 0.5


def test_ab_comparison_safe_sql_and_cli_roundtrip(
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

    ab_art = analyze_ab_comparison(
        temp_workspace,
        run_ids_a=["run_a"],
        run_ids_b=["run_b"],
        metric="preSinr",
    )
    assert ab_art.summary_dict["ab_main_diff"]["delta_mean_b_minus_a"] == 5.0
    # 背景 RSRP 相差 +10 dB，必须触发混杂因素告警
    assert ab_art.summary_dict["ab_confounder_check"]["has_confounder_warning"] is True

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

    # CLI 端到端闭环检查
    runner = CliRunner()
    cli_ws = tmp_path / "cli_ws"
    r_ing = runner.invoke(
        app,
        ["ingest", str(SAMPLE_CSV_PATH), "--run", "cli_s1", "--workspace", str(cli_ws)],
    )
    assert r_ing.exit_code == 0, r_ing.output

    r_ins = runner.invoke(app, ["inspect", "--run", "cli_s1", "--workspace", str(cli_ws), "--json"])
    assert r_ins.exit_code == 0, r_ins.output
