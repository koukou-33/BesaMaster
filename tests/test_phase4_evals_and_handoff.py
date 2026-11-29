"""Phase 4 端到端测试：
1. Code Agent 离线源码字典补丁校验（拒绝伪造格式与篡改白名单列号）与在线 ZIP 交接包（不含 CSV/密钥、未标定字段标 NOT_PROVIDED）；
2. 24 条黄金评测集全量运行并断言三层核心指标 100% 达标。
"""

from __future__ import annotations

import shutil
import zipfile
from pathlib import Path

import pytest

from evals.run_eval import run_evaluation_suite
from srs_agent.agent.code_handoff import (
    build_online_code_handoff_bundle,
    validate_and_apply_code_catalog_patch,
)
from srs_agent.agent.graph import DiagnosticEngine
from srs_agent.data.etl_srs import ingest_srs_csv
from srs_agent.data.workspace import Workspace, make_run_mount
from tests.conftest import PROJECT_ROOT, write_synthetic_4186_csv


def test_code_agent_offline_patch_and_online_handoff_zip(
    tmp_path: Path,
    temp_workspace: Workspace,
    real_4186_headers: list[str],
) -> None:
    temp_kdir = tmp_path / "k_copy"
    shutil.copytree(PROJECT_ROOT / "knowledge_assets", temp_kdir)

    # 1. 非法 code_ref 格式必须拦截
    with pytest.raises(ValueError, match="Invalid code_ref"):
        validate_and_apply_code_catalog_patch(
            {"field_updates": {"taValue": {"code_ref": "hallucinated_no_line_number"}}},
            temp_kdir,
            dry_run=True,
        )

    # 2. 企图篡改 never_drop 核心白名单列位必须拦截
    with pytest.raises(ValueError, match="core whitelist"):
        validate_and_apply_code_catalog_patch(
            {"field_updates": {"slotId": {"col_index": 1809}}},
            temp_kdir,
            dry_run=True,
        )

    # 3. 合法源码标定补丁落盘生效
    applied = validate_and_apply_code_catalog_patch(
        {
            "source_type": "l1_srs",
            "format_version": "v1",
            "field_updates": {
                "taValue": {
                    "unit": "TaStep",
                    "scale": 1.0,
                    "code_ref": "phy/srs/l1_srs_ta.c:412",
                }
            },
        },
        temp_kdir,
        dry_run=False,
    )
    assert applied["updated_field_count"] == 1

    # 4. 构造违背第一性原理的在线诊断案例，导出 Code Agent ZIP 交接包
    rows = [
        {
            "uwTtiCnt1": k + 1,
            "frmNum": k,
            "crnti": 9200,
            "usrRsrp": -80.0 if k >= 10 else -92.0,
            "preSinr": 6.0 if k >= 10 else 14.0,
            "srsUeNiDb": -110.0,
        }
        for k in range(20)
    ]
    cpath = write_synthetic_4186_csv(tmp_path / "conflict.csv", real_4186_headers, rows)
    ingest_srs_csv(cpath, make_run_mount("r_conf", "exp_c"), temp_workspace)

    eng = DiagnosticEngine(temp_workspace, offline_mode=True)
    diag = eng.run_diagnosis(
        "分析 usrRsrp 与 preSinr 联动变化是否违背物理预期",
        runs=temp_workspace.list_runs(["r_conf"]),
    )
    assert diag["needs_code_handoff"] is True

    bundle = build_online_code_handoff_bundle(
        temp_workspace,
        analysis_id=diag["analysis_id"],
        developer_note="请排查高 RSRP 下 preSinr 反向回落的限幅逻辑",
    )
    zpath = Path(bundle["handoff_zip_path"])
    assert zpath.exists()
    with zipfile.ZipFile(zpath, "r") as zf:
        names = zf.namelist()
        assert "handoff_manifest.json" in names
        # 严禁打包原始 CSV
        assert not any(n.endswith(".csv") for n in names)

    manifest = bundle["manifest"]
    # 尚未在主字典标定 code_ref 的字段必须诚实标为 NOT_PROVIDED
    assert all(f["code_ref"] == "NOT_PROVIDED" for f in manifest["field_code_references"])


def test_full_24_case_golden_evaluation_suite(tmp_path: Path) -> None:
    out_dir = tmp_path / "eval_out"
    metrics = run_evaluation_suite(output_dir=out_dir, use_live_llm=False)

    assert metrics["total_cases"] == 24
    assert metrics["pass_rate"] == 1.0, metrics["case_details"]

    l1 = metrics["layer1_deterministic"]
    assert l1["tool_legality_rate"] == 1.0
    assert l1["sql_readonly_intercept_rate"] == 1.0
    assert l1["numeric_zero_hallucination_rate"] == 1.0
    assert l1["denominator_and_coverage_conservation_rate"] == 1.0
    assert l1["closure_gate_interception_rate"] == 1.0
    assert l1["a2_vs_b2_subgroup_recall_rate"] == 1.0

    assert (out_dir / "eval_report.md").exists()
    assert (out_dir / "eval_report.json").exists()
