"""1. inspect_schema（v5.1 正交工具 #1）：
按 source_type 分块盘点挂载 runs（含 PARTIAL_READY 状态）、异常短行/超列/拒收审计、
分片时钟对齐、覆盖时间窗、非空主表列目录（含 data_level、unit、status 与 keyword_filter 过滤）、
长数组附表目录以及可选的 ALL_NULL_DROPPED 清单。
"""

from __future__ import annotations

import json
from typing import Any

from srs_agent.data.workspace import Workspace, parse_column_profile
from srs_agent.knowledge.catalog import load_field_catalog
from srs_agent.schemas import CoverageStatus, ToolArtifact
from srs_agent.tools.registry import ArtifactStore, compute_semantic_fingerprint


def inspect_schema(
    workspace: Workspace,
    run_ids: list[str] | None = None,
    keyword_filter: str | None = None,
    include_dropped_null_cols: bool = False,
    include_array_families: bool = True,
) -> ToolArtifact:
    """按 source_type 分块输出数据集元信息、异常行审计、覆盖状态与非空主表列目录。"""
    cat = load_field_catalog("l1_srs", "v1", knowledge_dir=workspace.settings.resolved_knowledge_dir())
    runs = workspace.list_runs(run_ids=run_ids)
    target_run_ids = [r.run_id for r in runs]
    all_files = workspace.list_source_files(run_ids=target_run_ids or None)
    files = [f for f in all_files if f.source_type.upper() == "L1_SRS"]
    l2_files = [f for f in all_files if f.source_type.upper() == "L2_537"]
    failed_files = workspace.list_failed_files(run_ids=target_run_ids or None)

    kw = (keyword_filter or "").strip().lower()

    active_cols: dict[str, dict[str, Any]] = {}
    dropped_cols: set[str] = set()
    array_families: set[str] = set()
    file_summaries: list[dict[str, Any]] = []

    total_rows_all = 0
    flow_dropped_all = 0
    short_rows_all = 0
    extra_rows_all = 0
    rejected_rows_all = 0

    for f in files:
        total_rows_all += f.total_rows
        flow_dropped_all += f.flow_dropped_rows
        short_rows_all += f.short_row_cnt
        extra_rows_all += f.extra_col_row_cnt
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
                nn = int(c_entry.get("non_null_count", 0))
                prev = active_cols.get(cname)
                if prev is None:
                    active_cols[cname] = {
                        "name": cname,
                        "data_level": fspec.data_level,
                        "unit": fspec.unit,
                        "physical_role": fspec.physical_role,
                        "zh_name": fspec.zh_name,
                        "status": fspec.status,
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

    matched_cols = list(active_cols.values())
    if kw:
        filtered: list[dict[str, Any]] = []
        for col_item in matched_cols:
            fspec = cat.get_field_spec(col_item["name"])
            hay = " ".join(
                [
                    col_item["name"],
                    col_item["zh_name"],
                    col_item["physical_role"],
                    col_item["data_level"],
                    *fspec.aliases,
                ]
            ).lower()
            if kw in hay:
                filtered.append(col_item)
        matched_cols = filtered

    # 控制紧凑上下文体积：未带 keyword_filter 且活跃列超 120 列时优先返回 VERIFIED 常用列与前 120 列
    total_active_cnt = len(active_cols)
    truncated_cols = False
    if not kw and len(matched_cols) > 120:
        matched_cols.sort(
            key=lambda c: (0 if c.get("status") in ("VERIFIED", "VERIFIED_BY_CODE") else 1, c["name"])
        )
        matched_cols = matched_cols[:120]
        truncated_cols = True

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
        if not (files or l2_files)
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
            "extra_col_row_cnt": extra_rows_all,
            "rejected_row_cnt": rejected_rows_all,
        },
        "coverage_windows": cov_windows_summary,
        "active_main_columns_count": total_active_cnt,
        "returned_columns_count": len(matched_cols),
        "columns_list_truncated": truncated_cols,
        "keyword_filter": keyword_filter,
        "active_main_columns": matched_cols,
        "dropped_all_null_count": len(dropped_cols),
    }
    if include_array_families:
        arr_list = sorted(array_families)
        if kw:
            arr_list = [a for a in arr_list if kw in a.lower()]
        l1_block["active_long_array_families"] = arr_list
    if include_dropped_null_cols:
        drop_list = sorted(dropped_cols)
        if kw:
            drop_list = [d for d in drop_list if kw in d.lower()]
        l1_block["dropped_all_null_columns"] = drop_list

    sources_dict: dict[str, Any] = {"L1_SRS": l1_block}
    if l2_files:
        sources_dict["L2_537"] = {
            "source_type": "L2_537",
            "files": [
                {
                    "file_id": lf.file_id,
                    "run_id": lf.run_id,
                    "original_name": lf.original_name,
                    "total_rows": lf.total_rows,
                    "valid_rows": lf.valid_rows,
                    "align_status": lf.align_status,
                }
                for lf in l2_files
            ],
        }

    summary = {
        "runs": [r.model_dump() for r in runs],
        "sources": sources_dict,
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

    sem_fp = compute_semantic_fingerprint(
        tool_name="inspect_schema",
        evidence_type="schema_overview",
        run_ids=target_run_ids,
        extra_semantic_key=kw or "all",
    )
    store = ArtifactStore(workspace)
    return store.save_artifact(
        tool_name="inspect_schema",
        evidence_type="schema_overview",
        grain="record",
        coverage_status=cov_status,
        query_params={
            "run_ids": sorted(target_run_ids),
            "keyword_filter": keyword_filter,
            "include_dropped_null_cols": include_dropped_null_cols,
            "include_array_families": include_array_families,
            "file_hashes": [f.sha256 for f in all_files],
            "failed_count": len(failed_files),
        },
        summary_dict=summary,
        row_count=total_rows_all,
        limitations=limitations,
        semantic_fingerprint=sem_fp,
        reuse_cached=False,
    )
