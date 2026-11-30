"""专项测试 `srsagent` 交互式自然语言对话终端、中英粘连路径自动挂载与 UDT 单用户跨 C-RNTI 重接连续拼接。"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from typer.testing import CliRunner

from srs_agent.agent.nl_intent import extract_paths_from_text, infer_udt_stitching_intent
from srs_agent.app.chat_shell import chat_app, run_interactive_session
from srs_agent.data.workspace import Workspace
from tests.conftest import write_synthetic_4186_csv


def test_glued_cjk_path_extraction_and_udt_intent_recognition(tmp_path: Path) -> None:
    udt_dir = tmp_path / "Tmp"
    udt_dir.mkdir()
    cn_sub = tmp_path / "外场拉远测试"
    cn_sub.mkdir()

    # 1. 无空格紧贴“下放置了一份数据”必须精确截出真实目录路径
    p1_str = str(udt_dir).replace("\\", "/")
    q1 = f"我在{p1_str}下放置了一份数据，是一个用户的所有数据，分析其TA在这段时间中的变化"
    found1, miss1 = extract_paths_from_text(q1)
    assert miss1 == []
    assert len(found1) == 1
    assert found1[0] == udt_dir.resolve()
    assert infer_udt_stitching_intent(q1) is True

    # 2. 路径本身含中文文件夹名且紧贴中文方位词“里”
    q2 = f"请看 {cn_sub}里的 UDT 测试日志，不同crnti表示用户重接，分析preSinr波形"
    found2, _ = extract_paths_from_text(q2)
    assert len(found2) == 1
    assert found2[0] == cn_sub.resolve()
    assert infer_udt_stitching_intent(q2) is True

    # 3. 常规多用户小区问句不应误触发 UDT 单用户拼接
    assert infer_udt_stitching_intent("分析小区 101 所有用户的 usrRsrp 分布与非零占比") is False


def test_srsagent_one_shot_and_interactive_repl_udt_cross_crnti_ta_stitching(
    tmp_path: Path,
    temp_workspace: Workspace,
    real_4186_headers: list[str],
    monkeypatch,
    capsys,
) -> None:
    # 构造真实感 UDT 单用户拉远重接数据集：
    # 阶段 1 (frm 0..9): crnti = 5101, TA 稳定在 20
    # 阶段 2 (frm 12..21, 第 1 次重接换号): crnti = 6208, TA 仍平稳在 21
    # 阶段 3 (frm 25..36, 第 2 次重接换号同时发生抓错径/定时阶跃!): crnti = 7315, TA 突跳至 85!
    # 注意：若不按 UDT 跨 crnti 拼接，每个 crnti 段内部各自平稳 (20 / 21 / 85)，根本抓不到 21 -> 85 的跨重接跳变！
    udt_folder = tmp_path / "Tmp"
    udt_folder.mkdir()

    rows: list[dict[int | str, Any]] = []
    tti = 100
    for frm in range(10):
        rows.append(
            {
                "uwTtiCnt1": tti,
                "frmNum": frm,
                "crnti": 5101,
                "resourceId": 0,
                "taValue": 20.0,
                "srsMaxTmDelay": 10.0,
                "usrRsrp": -85.0,
            }
        )
        tti += 1
    for frm in range(12, 22):
        rows.append(
            {
                "uwTtiCnt1": tti,
                "frmNum": frm,
                "crnti": 6208,
                "resourceId": 0,
                "taValue": 21.0,
                "srsMaxTmDelay": 10.5,
                "usrRsrp": -88.0,
            }
        )
        tti += 1
    for frm in range(25, 37):
        rows.append(
            {
                "uwTtiCnt1": tti,
                "frmNum": frm,
                "crnti": 7315,
                "resourceId": 0,
                "taValue": 85.0,
                "srsMaxTmDelay": 32.0,
                "usrRsrp": -92.0,
            }
        )
        tti += 1

    write_synthetic_4186_csv(udt_folder / "NR_SRS_udt_walk.csv", real_4186_headers, rows)

    folder_posix = str(udt_folder).replace("\\", "/")
    user_prompt = f"我在{folder_posix}下放置了一份数据，是一个用户的所有数据，分析其TA在这段时间中的变化"

    # 1. 验证 `srsagent "<自然语言>"` 单句免 ingest 自动导入 + UDT 拼接检出跨重接 TA 跳变
    runner = CliRunner()
    res = runner.invoke(
        chat_app,
        [user_prompt, "--workspace", str(temp_workspace.root), "--offline", "--json"],
    )
    assert res.exit_code == 0, res.output
    diag = json.loads(res.output)
    assert diag["status"] == "COMPLETED"
    assert diag["context"]["matched_playbook_id"] == "change_point"
    assert diag["context"]["scope"]["stitch_across_crnti"] is True
    assert diag["final_report"]["output_mode"] == "CONCLUSIVE"

    cp_art = next(a for a in diag["artifacts"] if a["evidence_type"] == "changepoint_scan")
    sd = cp_art["summary_dict"]
    assert sd["udt_stitched"] is True
    assert sd["distinct_crnti_count"] == 3
    assert sd["crnti_sequence"] == [5101, 6208, 7315]
    assert sd["reconnection_count"] == 2
    assert sd["series_count"] == 1
    # 成功检出跨重接时刻 (frm=25 -> radio_slot=500) 的 TA 大幅阶跃突变！
    assert sd["change_point_count"] >= 1
    assert sd["top_change_points"][0]["change_slot"] == 500

    html_text = Path(cp_art["chart_html_path"]).read_text(encoding="utf-8")
    assert "UDT_UE" in html_text
    assert "重接:6208→7315" in html_text

    # 2. 验证多轮交互式 REPL 对话框 (`srsagent> `)：首轮命中缓存复用 + 次轮免写路径连续追问 TA 与 DS 联动
    inputs = iter(
        [
            user_prompt,
            "再分析一下这段时间 TA 与 DS 同步变化的联动关系",
            "/runs",
            "/exit",
        ]
    )
    monkeypatch.setattr("builtins.input", lambda _prompt="": next(inputs))
    run_interactive_session(workspace=temp_workspace, offline=True)
    captured = capsys.readouterr().out
    assert "命中已缓存数据集" in captured
    assert "UDT 模式" in captured
    assert "taValue" in captured and "srsMaxTmDelay" in captured
    assert "已退出 srsagent" in captured
