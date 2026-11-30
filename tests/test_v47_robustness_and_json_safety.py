"""v4.7 专项回归测试：
1. 单/多文件路径与文件夹混合输入解析、跨路径 SHA-256 幂等去重、单文件故障隔离与 PARTIAL_READY 状态；
2. 4,186 列宽表异常短行（缺尾部 vs 缺 crnti）、超长截断行、断引号/NUL 坏行隔离（v_rejected_rows）及与 TLV 流控精确解耦；
3. 三道防线 JSON 边界类型安全（Decimal / NumPy / NaN / Inf / datetime / Path）与全项目零裸 json.dumps 门禁；
4. 多 tool_calls 并发返回兼容与 CLI deep-dive 框选深挖闭环。
"""

from __future__ import annotations

import ast
import csv
import json
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import numpy as np
import pytest
from typer.testing import CliRunner

from srs_agent.agent.graph import DiagnosticEngine
from srs_agent.app.cli import app
from srs_agent.config import Settings
from srs_agent.data.etl_srs import ingest_srs_csv, ingest_srs_inputs
from srs_agent.data.workspace import Workspace, make_run_mount
from srs_agent.llm.client import OpenAICompatibleClient
from srs_agent.schemas import FinalReport, ToolArtifact, VerifiedClaim, safe_json_dumps
from srs_agent.tools import inspect_datasets_and_schema, run_safe_sql
from tests.conftest import PROJECT_ROOT, write_synthetic_4186_csv


def test_mixed_input_resolver_dedup_and_partial_ready_isolation(
    tmp_path: Path,
    temp_workspace: Workspace,
    real_4186_headers: list[str],
) -> None:
    field_dir = tmp_path / "field_capture"
    sub_dir = field_dir / "cell_sub"
    sub_dir.mkdir(parents=True)

    # 1. 目录内健康 NR_SRS 文件（含带括号副本命名 NR_SRS(1)*.csv）
    f1 = write_synthetic_4186_csv(
        field_dir / "NR_SRS(1)_05-26_10-00-00.csv",
        real_4186_headers,
        [{"uwTtiCnt1": i + 1, "frmNum": i, "crnti": 4001, "usrRsrp": -88.0} for i in range(6)],
    )
    f2 = write_synthetic_4186_csv(
        sub_dir / "nr_srs_sub_shard.csv",
        real_4186_headers,
        [{"uwTtiCnt1": i + 10, "frmNum": i + 10, "crnti": 4002, "usrRsrp": -90.0} for i in range(6)],
    )

    # 2. 目录内无关/临时噪声文件（必须自动跳过，不报错也不入库）
    (field_dir / "NR_SRS_writing_temp.csv").write_text("unfinished", encoding="utf-8")
    (field_dir / "NR_SRS_old.csv.bak").write_text("backup", encoding="utf-8")
    (field_dir / "SYS_INFO_2026.csv").write_text("a,b,c\n1,2,3\n", encoding="utf-8")

    # 3. 目录内单个彻底损坏的 NR_SRS 文件（空表头/无有效数据行 -> 独立隔离，不中断同批健康文件）
    bad_csv = field_dir / "NR_SRS_corrupted.csv"
    bad_csv.write_bytes(b"\x00\x00\x00")

    # 4. 显式传入的自定义命名文件（不限制文件名格式）+ 与目录内 f1 内容完全一致的重复文件副本
    explicit_custom = write_synthetic_4186_csv(
        tmp_path / "custom_debug_slice.csv",
        real_4186_headers,
        [{"uwTtiCnt1": i + 30, "frmNum": i + 30, "crnti": 4003, "usrRsrp": -86.5} for i in range(6)],
    )
    dup_copy = tmp_path / "dup_copy_of_f1.csv"
    dup_copy.write_bytes(f1.read_bytes())
    missing_explicit = tmp_path / "non_existent_input.csv"

    mount = make_run_mount("run_mixed_v47", "exp_v47", arm="SINGLE")
    batch = ingest_srs_inputs(
        input_paths=[field_dir, explicit_custom, dup_copy, missing_explicit],
        run_mount=mount,
        workspace=temp_workspace,
        recursive=True,
    )

    # 验证状态：3 份健康文件成功（f1、f2、explicit_custom），dup_copy 按 SHA-256 去重，2 份失败隔离 -> PARTIAL_READY
    assert batch.run_status == "PARTIAL_READY"
    assert len(batch.ingested_files) == 3
    assert len(batch.deduplicated_paths) == 1
    assert len(batch.failed_files) == 2
    assert len(batch.ignored_dir_files) == 3

    runs = temp_workspace.list_runs(["run_mixed_v47"])
    assert len(runs) == 1
    assert runs[0].status == "PARTIAL_READY"

    # 验证去重文件保留了全部来源路径别名
    schema_art = inspect_datasets_and_schema(temp_workspace, run_ids=["run_mixed_v47"])
    assert schema_art.coverage_status == "partial"
    l1_info = schema_art.summary_dict["sources"]["L1_SRS"]
    assert len(l1_info["failed_files"]) == 2
    f1_entry = next(x for x in l1_info["files"] if x["original_name"] == f1.name)
    assert len(f1_entry["source_aliases"]) == 2

    # 验证闭环诊断在 PARTIAL_READY 轮次上正常运行并在报告边界中显式披露隔离告警
    engine = DiagnosticEngine(temp_workspace, offline_mode=True)
    diag = engine.run_diagnosis("查看当前数据 usrRsrp 突变情况", runs=runs)
    assert diag["status"] == "COMPLETED"
    gaps_joined = "\n".join(diag["final_report"]["boundary_and_gaps"])
    assert "PARTIAL_READY" in gaps_joined
    assert f2.exists()


def test_short_rows_extra_cols_corrupt_rejects_and_flow_control_decoupling(
    tmp_path: Path,
    temp_workspace: Workspace,
    real_4186_headers: list[str],
) -> None:
    first_idx: dict[str, int] = {}
    for i, h in enumerate(real_4186_headers):
        if h not in first_idx:
            first_idx[h] = i
    n_cols = len(real_4186_headers)

    def _make_full_row(overrides: dict[str, Any]) -> list[str]:
        row = [""] * n_cols
        base = {
            "pos": 1000,
            "uwTag1": "0xabab2112",
            "uwLenth": 280,
            "uwTtiCnt1": 1,
            "uwDate": "2026/11/30",
            "uwTime": "12:00:00",
            "userNum": 1,
            "logicCellId": 101,
            "symIdx": 0,
            "frmNum": 1,
            "subFrmNum": 0,
            "slotId": 0,
            "crnti": 5001,
            "l2PhyCellInst": 1,
            "freqUserRbStart": 0,
            "freqUserRbNum": 16,
            "ueLayerNum": 2,
            "resNum": 2,
            "resourceId": 0,
            "usrRsrp": -88.0,
            "preSinr": 12.5,
        }
        base.update(overrides)
        for k, v in base.items():
            row[first_idx[k]] = "" if v is None else str(v)
        return row

    mixed_csv = tmp_path / "NR_SRS_dirty_4186.csv"
    with mixed_csv.open("w", encoding="utf-8-sig", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(real_4186_headers)

        # Row 1: 标准完整 4,186 列 -> COMPLETE & VALID
        writer.writerow(_make_full_row({"uwTtiCnt1": 10, "frmNum": 1, "crnti": 6001, "usrRsrp": -85.0}))

        # Row 2: 仅缺尾部未启用 TLV 的短行（保留前 150 列，含 crnti/usrRsrp/preSinr）
        # -> SHORT_ROW_PADDED，且绝不误判为流控截断（flow_status == VALID）！
        short_tail = _make_full_row({"uwTtiCnt1": 11, "frmNum": 2, "crnti": 6002, "usrRsrp": -87.5})[:150]
        writer.writerow(short_tail)

        # Row 3 & Row 4: 同一 uwTtiCnt1=12 块，Row 4 头部即截断（仅 10 列，缺失列 14 的 crnti）
        # -> 触发流控规则：最后非空 crnti 的 Row 3 及之后的 Row 4 均标为 INVALID_FLOW_CTRL！
        writer.writerow(_make_full_row({"uwTtiCnt1": 12, "frmNum": 3, "crnti": 6003, "usrRsrp": -89.0}))
        header_truncated = _make_full_row({"uwTtiCnt1": 12, "frmNum": 3})[:10]
        writer.writerow(header_truncated)

        # Row 5 -> Row 6 (断引号损坏行) -> Row 7:
        # Row 5 与 Row 7 虽同为 uwTtiCnt1=20，但中间隔了损坏行 Row 6 (file_row_id 间隙 5 -> 7)，
        # 损坏行间隙必须自动打断 uwTtiCnt1 块，保护 Row 5 不被 Row 7 的空 crnti 连坐误杀！
        writer.writerow(_make_full_row({"uwTtiCnt1": 20, "frmNum": 4, "crnti": 6005, "usrRsrp": -84.0}))
        fh.write('"unclosed_corrupt_quote_field,123,456\r\n')
        writer.writerow(_make_full_row({"uwTtiCnt1": 20, "frmNum": 4, "crnti": "", "usrRsrp": -91.0}))

        # Row 8: 超出表头列数的多列行（4,191 列） -> EXTRA_COLS_TRUNCATED & VALID
        extra_row = _make_full_row({"uwTtiCnt1": 21, "frmNum": 5, "crnti": 6008, "usrRsrp": -83.0}) + [
            "999",
            "888",
            "777",
            "666",
            "555",
        ]
        writer.writerow(extra_row)

    summary = ingest_srs_csv(mixed_csv, make_run_mount("run_dirty", "exp_dirty"), temp_workspace)
    assert summary.total_rows == 8
    assert summary.rejected_row_cnt == 1
    assert summary.short_row_cnt == 2
    assert summary.extra_col_row_cnt == 1
    # Row 3, Row 4, Row 7 被流控截断 (共 3 行)；Row 1, Row 2, Row 5, Row 8 保留有效 (共 4 行)
    assert summary.flow_dropped_rows == 3
    assert summary.valid_rows == 4
    assert summary.coverage_status == "partial"

    # 通过只读安全 SQL 核验主审计视图与隔离坏行视图
    audit_art = run_safe_sql(
        temp_workspace,
        "SELECT file_row_id, csv_structure_status, flow_status, crnti, usrRsrp "
        "FROM v_audit_rows ORDER BY file_row_id",
        run_ids=["run_dirty"],
    )
    rows_by_id = {r["file_row_id"]: r for r in audit_art.sample_rows}
    assert audit_art.row_count == 7
    assert rows_by_id[1]["csv_structure_status"] == "COMPLETE"
    assert rows_by_id[1]["flow_status"] == "VALID"
    # Row 2 短行补空但业务有效
    assert rows_by_id[2]["csv_structure_status"] == "SHORT_ROW_PADDED"
    assert rows_by_id[2]["flow_status"] == "VALID"
    assert rows_by_id[2]["usrRsrp"] == -87.5
    # Row 3 & 4 流控截断
    assert rows_by_id[3]["flow_status"] == "INVALID_FLOW_CTRL"
    assert rows_by_id[4]["csv_structure_status"] == "SHORT_ROW_PADDED"
    assert rows_by_id[4]["flow_status"] == "INVALID_FLOW_CTRL"
    # Row 5 受 file_row_id 间隙保护未被 Row 7 连坐
    assert rows_by_id[5]["flow_status"] == "VALID"

    rej_art = run_safe_sql(
        temp_workspace,
        "SELECT file_row_id, csv_structure_status, error_type FROM v_rejected_rows",
        run_ids=["run_dirty"],
    )
    assert rej_art.row_count == 1
    assert rej_art.sample_rows[0]["file_row_id"] == 6
    assert rej_art.sample_rows[0]["csv_structure_status"] == "UNPARSEABLE_REJECTED"


def test_three_line_json_type_safety_and_zero_bare_json_dumps_gate(
    tmp_path: Path,
    temp_workspace: Workspace,
    real_4186_headers: list[str],
) -> None:
    # 1. 注入 Decimal / NumPy 标量与数组 / NaN / Inf / datetime / Path / UUID 构造核心契约对象
    dirty_summary: dict[str, Any] = {
        "dec_finite": Decimal("123.456"),
        "dec_nan": Decimal("NaN"),
        "dec_inf": Decimal("Infinity"),
        "np_i64": np.int64(42),
        "np_f32": np.float32(1.5),
        "np_nan": np.float64(np.nan),
        "np_inf": np.float64(np.inf),
        "np_bool": np.bool_(True),
        "np_arr": np.array([1.0, np.nan, np.inf, -3.5]),
        "py_nan": float("nan"),
        "py_neginf": float("-inf"),
        "ts": datetime(2026, 11, 30, 8, 30, tzinfo=UTC),
        "path": Path("workspace_storage/parquet/f1.parquet"),
        "uid": uuid.UUID("12345678-1234-5678-1234-567812345678"),
    }
    art = ToolArtifact(
        artifact_id="art_json_test",
        tool_name="run_safe_sql",
        evidence_type="sql_exploration",
        grain="record",
        coverage_status="complete",
        query_fingerprint="fp_test",
        sha256="0" * 64,
        row_count=1,
        summary_dict=dirty_summary,
        sample_rows=[{"val": Decimal("9.99"), "bad": float("nan")}],
    )
    claim = VerifiedClaim(
        claim_id="c1",
        evidence_kind="fact",
        artifact_ids=["art_json_test"],
        statement="test",
        metrics={"m_dec": Decimal("123.456"), "m_nan": np.float64(np.nan)},
    )
    report = FinalReport(
        analysis_id="ana_json",
        output_mode="FACT_ONLY_NEED_EXPERT",
        stop_reason="EXPLORATORY_COMPLETE",
        direct_answer=None,
        verified_claims=[claim],
        code_handoff_payload={"arr": np.array([1, 2]), "dec": Decimal("3.14")},
        rendered_markdown="# ok\n",
    )

    # 严格 JSON 校验（若残留任何 NaN / Infinity 字面量则立即抛错）
    def _reject_non_standard_json_const(token: str) -> Any:
        raise AssertionError(f"Non-standard JSON token leaked: {token}")

    dumped_art = safe_json_dumps(art.model_dump())
    parsed_art = json.loads(dumped_art, parse_constant=_reject_non_standard_json_const)
    assert parsed_art["summary_dict"]["dec_finite"] == pytest.approx(123.456)
    assert parsed_art["summary_dict"]["dec_nan"] is None
    assert parsed_art["summary_dict"]["dec_inf"] is None
    assert parsed_art["summary_dict"]["np_i64"] == 42
    assert parsed_art["summary_dict"]["np_bool"] is True
    assert parsed_art["summary_dict"]["np_arr"] == [1.0, None, None, -3.5]
    assert parsed_art["summary_dict"]["py_nan"] is None
    assert parsed_art["summary_dict"]["py_neginf"] is None
    assert parsed_art["sample_rows"][0]["val"] == pytest.approx(9.99)
    assert parsed_art["sample_rows"][0]["bad"] is None

    dumped_rep = safe_json_dumps(report.model_dump())
    parsed_rep = json.loads(dumped_rep, parse_constant=_reject_non_standard_json_const)
    assert parsed_rep["verified_claims"][0]["metrics"]["m_nan"] is None
    assert parsed_rep["code_handoff_payload"]["arr"] == [1, 2]

    # 2. 验证 DuckDB SUM(BIGINT) 产生的 HUGEINT/Decimal 经 run_safe_sql 后零序列化异常
    p_csv = write_synthetic_4186_csv(
        tmp_path / "NR_SRS_sum_dec.csv",
        real_4186_headers,
        [{"uwTtiCnt1": i + 1, "frmNum": i, "crnti": 5000 + i, "usrRsrp": -88.25} for i in range(5)],
    )
    ingest_srs_csv(p_csv, make_run_mount("run_dec", "exp_dec"), temp_workspace)
    sql_art = run_safe_sql(
        temp_workspace,
        "SELECT SUM(crnti) AS sum_rnti, AVG(usrRsrp) AS avg_rsrp, CAST(12.34 AS DECIMAL(10,2)) AS dec_col "
        "FROM v_l1_srs_valid",
        run_ids=["run_dec"],
    )
    json.loads(safe_json_dumps(sql_art.model_dump()), parse_constant=_reject_non_standard_json_const)

    # 3. 静态代码门禁：扫描 src/ 与 evals/ 全部 Python 源码，严禁在 schemas.py 之外调用裸 json.dumps
    allowed_file = (PROJECT_ROOT / "src" / "srs_agent" / "schemas.py").resolve()
    offenders: list[str] = []
    for root_sub in ("src", "evals"):
        for py_file in (PROJECT_ROOT / root_sub).rglob("*.py"):
            if py_file.resolve() == allowed_file:
                continue
            tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
            for node in ast.walk(tree):
                if (
                    isinstance(node, ast.Call)
                    and isinstance(node.func, ast.Attribute)
                    and isinstance(node.func.value, ast.Name)
                    and node.func.value.id == "json"
                    and node.func.attr == "dumps"
                ):
                    offenders.append(f"{py_file}:{node.lineno}")
    assert offenders == [], f"Bare json.dumps detected outside schemas.py: {offenders}"


def test_multi_tool_calls_parsing_and_cli_deep_dive(
    tmp_path: Path,
    real_4186_headers: list[str],
) -> None:
    # 1. 验证 LLM 单轮返回多个 tool_calls 时全部解析保留，不丢失后续调用
    mock_resp = {
        "choices": [
            {
                "message": {
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [
                        {
                            "id": "call_1",
                            "type": "function",
                            "function": {
                                "name": "detect_change_points",
                                "arguments": '{"run_id": "r1", "metric": "usrRsrp"}',
                            },
                        },
                        {
                            "id": "call_2",
                            "type": "function",
                            "function": {
                                "name": "query_windows",
                                "arguments": '{"run_id": "r1", "metric": "usrRsrp"}',
                            },
                        },
                    ],
                }
            }
        ]
    }
    transport = httpx.MockTransport(
        lambda request: httpx.Response(200, json=mock_resp)
    )
    llm_settings = Settings(
        LLM_BASE_URL="http://mock-llm.local/v1",
        LLM_API_KEY="test-key",
        LLM_MODEL="mock-model",
    )
    client = OpenAICompatibleClient(settings=llm_settings, transport=transport)
    act = client.decide_next_action(
        system_prompt="sys",
        conversation_summary="ctx",
        tool_schemas=[
            {"name": "detect_change_points", "parameters": {"type": "object"}},
            {"name": "query_windows", "parameters": {"type": "object"}},
        ],
    )
    assert act.action_type == "call_tool"
    assert act.tool_name == "detect_change_points"
    assert len(act.extra_tool_calls) == 1
    assert act.extra_tool_calls[0][0] == "query_windows"

    # 2. 验证 CLI 混合文件夹 ingest 与 deep-dive 命令闭环
    runner = CliRunner()
    cli_ws = tmp_path / "cli_v47_ws"
    in_dir = tmp_path / "cli_dir"
    in_dir.mkdir()
    write_synthetic_4186_csv(
        in_dir / "NR_SRS_cli_01.csv",
        real_4186_headers,
        [{"uwTtiCnt1": i + 1, "frmNum": i, "crnti": 7101, "usrRsrp": -85.0 - i} for i in range(12)],
    )

    r1 = runner.invoke(
        app,
        ["ingest", str(in_dir), "--run", "cli_r1", "--workspace", str(cli_ws), "--json"],
    )
    assert r1.exit_code == 0, r1.output
    ing_json = json.loads(r1.output)
    assert ing_json["run_status"] == "READY"
    assert len(ing_json["ingested_files"]) == 1

    r2 = runner.invoke(
        app,
        [
            "deep-dive",
            "--run",
            "cli_r1",
            "--slot-range",
            "0:200",
            "--metric",
            "usrRsrp",
            "--workspace",
            str(cli_ws),
        ],
    )
    assert r2.exit_code == 0, r2.output
    dd_json = json.loads(r2.output)
    assert dd_json["run_id"] == "cli_r1"
    assert dd_json["scoped_waveform_artifact_id"].startswith("art_")
    assert len(dd_json["raw_records_drilldown"]["items"]) > 0
