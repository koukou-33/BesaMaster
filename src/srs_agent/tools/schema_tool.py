"""inspect_datasets_and_schema：按 source_type 分块返回挂载 runs（含 PARTIAL_READY 状态）、异常短行/拒收审计、时钟对齐、覆盖窗与字段目录。"""

from __future__ import annotations

import json
from typing import Any

from srs_agent.data.workspace import Workspace, parse_column_profile
from srs_agent.knowledge.catalog import load_field_catalog
from srs_agent.schemas import CoverageStatus, ToolArtifact
from srs_agent.tools.registry import ArtifactStore


def inspect_datasets_and_schema(
    workspace: Workspace,
    run_ids: list[str] | None = None,
    include_dropped_columns: bool = False,
    include_array_families: bool = True,
) -> ToolArtifact:
    """按 source_type 分块输出数据集元信息、异常短行/坏行审计、覆盖状态与非空主表列目录。"""
    cat = load_field_catalog("l1_srs", "v1")
    runs = workspace.list_runs(run_ids=run_ids)
    target_run_ids = [r.run_id for r in runs]
    files = workspace.list_source_files(run_ids=target_run_ids or None, source_type="L1_SRS")
    failed_files = workspace.list_failed_files(run_ids=target_run_ids or None)

    active_cols: dict[str, dict[str, Any]] = {}
    dropped_cols: set[str] = set()
    array_families: set[str] = set()
    file_summaries: list[dict[str, Any]] = []

    total_rows_all = 0
    flow_dropped_all = 0
    short_rows_all = 0
    rejected_rows_all = 0

    for f in files:
        total_rows_all += f.total_rows
        flow_dropped_all += f.flow_dropped_rows
        short_rows_all += f.short_row_cnt
        rejected_rows_all += f.rejected_row_cnt
        prof = parse_column_profile(f)
        for af in prof.get("kept_array_families", []):
            array_families.add(str(af))
        for c_entry in prof.get("columns", []):
            cname = c_entry["normalized_name"]
            st = c_entry["status"]
            target = c_entry["storage_target"]
            if st == "ALL_NULL_DROPPED" or target == "dropped":
                dropped_cols.add(cname)
            elif target in ("main_scalar", "main_flat"):
                fspec = cat.get_field_spec(cname)
                prev = active_cols.get(cname)
                nn = int(c_entry.get("non_null_count", 0))
                if prev is None:
                    active_cols[cname] = {
                        "name": cname,
                        "data_level": fspec.data_level,
                        "candidate_data_level": c_entry.get("candidate_data_level"),
                        "unit": fspec.unit,
                        "physical_role": fspec.physical_role,
                        "zh_name": fspec.zh_name,
                        "non_null_rows": nn,
                    }
                else:
                    prev["non_null_rows"] += nn

        aliases = json.loads(f.source_aliases_json or "[]")
        file_summaries.append(
            {
                "file_id": f.file_id,
                "run_id": f.run_id,
                "original_name": f.original_name,
                "source_aliases": aliases,
                "total_rows": f.total_rows,
                "valid_rows": f.valid_rows,
                "flow_dropped_rows": f.flow_dropped_rows,
                "short_row_cnt": f.short_row_cnt,
                "extra_col_row_cnt": f.extra_col_row_cnt,
                "rejected_row_cnt": f.rejected_row_cnt,
                "align_status": f.align_status,
                "kept_main_columns": prof.get("kept_main_columns", 0),
                "dropped_null_columns": prof.get("dropped_null_columns", 0),
            }
        )

    cov_windows_summary: list[dict[str, Any]] = []
    if files:
        with workspace.connect_duckdb(run_ids=target_run_ids) as con:
            rows = con.execute(
                """
                SELECT run_id, domain_id, cell_key, status,
                       COUNT(*) AS win_cnt,
                       MIN(window_start_slot) AS min_slot,
                       MAX(window_end_slot) AS max_slot,
                       SUM(flow_ctrl_dropped_cnt) AS dropped_cnt
                FROM v_coverage_windows
                GROUP BY run_id, domain_id, cell_key, status
                ORDER BY run_id, domain_id, cell_key
                """
            ).fetchall()
            for r in rows:
                cov_windows_summary.append(
                    {
                        "run_id": r[0],
                        "domain_id": r[1],
                        "cell_key": r[2],
                        "status": r[3],
                        "window_count": int(r[4]),
                        "min_slot": int(r[5]),
                        "max_slot": int(r[6]),
                        "dropped_cnt": int(r[7]),
                    }
                )

    cov_status: CoverageStatus = (
        "unknown"
        if not files
        else (
            "partial"
            if (flow_dropped_all > 0 or rejected_rows_all > 0 or bool(failed_files))
            else "complete"
        )
    )

    l1_block: dict[str, Any] = {
        "source_type": "L1_SRS",
        "files": file_summaries,
        "failed_files": [
            {"run_id": bf.run_id, "input_path": bf.input_path, "error_reason": bf.error_reason}
            for bf in failed_files
        ],
        "structure_audit_totals": {
            "total_rows": total_rows_all,
            "flow_dropped_rows": flow_dropped_all,
            "short_row_cnt": short_rows_all,
            "rejected_row_cnt": rejected_rows_all,
        },
        "coverage_windows": cov_windows_summary,
        "active_main_columns_count": len(active_cols),
        "active_main_columns": list(active_cols.values()),
        "dropped_all_null_count": len(dropped_cols),
    }
    if include_array_families:
        l1_block["active_long_array_families"] = sorted(array_families)
    if include_dropped_columns:
        l1_block["dropped_all_null_columns"] = sorted(dropped_cols)

    summary = {
        "runs": [r.model_dump() for r in runs],
        "sources": {"L1_SRS": l1_block},
    }

    limitations: list[str] = []
    if failed_files:
        limitations.append(
            f"{len(failed_files)} file(s) failed ingestion; affected run(s) marked PARTIAL_READY."
        )
    if rejected_rows_all > 0:
        limitations.append(
            f"{rejected_rows_all} corrupt CSV line(s) isolated in v_rejected_rows."
        )

    store = ArtifactStore(workspace)
    return store.save_artifact(
        tool_name="inspect_datasets_and_schema",
        evidence_type="schema_overview",
        grain="record",
        coverage_status=cov_status,
        query_params={
            "run_ids": sorted(target_run_ids),
            "include_dropped_columns": include_dropped_columns,
            "include_array_families": include_array_families,
            "file_hashes": [f.sha256 for f in files],
            "failed_count": len(failed_files),
        },
        summary_dict=summary,
        row_count=total_rows_all,
        limitations=limitations,
        reuse_cached=False,
    )
