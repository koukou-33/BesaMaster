"""5. drilldown_and_sql（v5.1 正交工具 #5）：
统一底层原始宽表溯源回查 + 受控只读 SQL 长尾探索：
- explain_result：基于 Parquet Row Group 统计剪枝实现 <100ms 毫秒级单点 record_id、区间 slot_range 或 Artifact 极值回查，自动关联 v_l1_srs_arrays 长数组附表与前后上下文；
- run_safe_sql：经 sqlglot AST 只读白名单校验（严禁越界表名、DDL/DML、文件读写函数）、512MB / 15s 预算约束与 Decimal/NaN 安全收敛的兜底查询。
"""

from __future__ import annotations

import hashlib
import re
import time
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import sqlglot
from sqlglot import exp

from srs_agent.data.multisource import mount_multisource_views
from srs_agent.data.workspace import Workspace, decode_record_id
from srs_agent.schemas import ToolArtifact, sanitize_json_value
from srs_agent.tools.registry import (
    ArtifactStore,
    compute_semantic_fingerprint,
    evaluate_scope_coverage,
)

ALLOWED_VIEWS = {
    "v_l1_srs_valid",
    "v_audit_rows",
    "v_coverage_windows",
    "v_l1_srs_arrays",
    "v_rejected_rows",
    "v_l2_537_valid",
    "v_segment_window",
}

FORBIDDEN_FUNC_PREFIXES = (
    "read_",
    "parquet_",
    "csv_",
    "glob",
    "attach",
    "copy",
    "install",
    "load",
    "pragma",
)


def _compact_non_null_row(row_dict: dict[str, Any], include_empty: bool = False) -> dict[str, Any]:
    if include_empty:
        return sanitize_json_value(row_dict)
    return sanitize_json_value({k: v for k, v in row_dict.items() if v is not None})


def _lookup_single_record_fast(
    workspace: Workspace,
    record_id: int,
    context_rows: int = 3,
    include_empty: bool = False,
    include_arrays: bool = True,
) -> dict[str, Any]:
    """通过 record_id 直接 O(1) 定位单份 Parquet 并利用 Row Group 剪枝毫秒级拉取目标行、长数组附表与前后上下文。"""
    file_seq, file_row_id = decode_record_id(record_id)
    frec = workspace.get_file_by_seq(file_seq)
    if frec is None:
        raise KeyError(f"No source file found for record_id={record_id} (file_seq={file_seq}).")

    main_path = Path(frec.main_parquet_path)
    if not main_path.exists():
        raise FileNotFoundError(f"Main Parquet file missing: {main_path}")

    target_tbl = pq.read_table(main_path, filters=[("record_id", "==", int(record_id))])
    if target_tbl.num_rows == 0:
        raise KeyError(f"record_id={record_id} not found in {frec.original_name}.")

    target_raw = target_tbl.to_pylist()[0]
    target_slot = target_raw.get("radio_slot")
    seg_id = target_raw.get("segment_id")

    ctx_before: list[dict[str, Any]] = []
    ctx_after: list[dict[str, Any]] = []
    if context_rows > 0 and target_slot is not None:
        slot_win = 4000
        filters: list[tuple[str, str, Any]] = [
            ("radio_slot", ">=", int(target_slot) - slot_win),
            ("radio_slot", "<=", int(target_slot) + slot_win),
        ]
        if seg_id is not None:
            filters.append(("segment_id", "==", str(seg_id)))
        ctx_cols = [
            c
            for c in (
                "record_id",
                "file_row_id",
                "radio_slot",
                "frmNum",
                "slot_in_frame",
                "cell_key",
                "crnti",
                "resourceId",
                "taValue",
                "preSinr",
                "usrRsrp",
                "srsUeNiDb",
                "ueLayerNum",
                "flow_status",
                "is_flow_ctrl_dropped",
            )
            if c in target_tbl.column_names
        ]
        ctx_tbl = pq.read_table(main_path, columns=ctx_cols, filters=filters)
        ctx_list = [sanitize_json_value(r) for r in ctx_tbl.to_pylist()]
        ctx_list.sort(key=lambda r: (r.get("radio_slot") or 0, r.get("file_row_id") or 0))
        pos = next(
            (idx for idx, r in enumerate(ctx_list) if int(r["record_id"]) == int(record_id)),
            None,
        )
        if pos is not None:
            ctx_before = ctx_list[max(0, pos - context_rows) : pos]
            ctx_after = ctx_list[pos + 1 : pos + 1 + context_rows]

    arrays_preview: dict[str, Any] = {}
    if include_arrays and frec.arrays_parquet_path and Path(frec.arrays_parquet_path).exists():
        arr_tbl = pq.read_table(
            Path(frec.arrays_parquet_path),
            filters=[("record_id", "==", int(record_id))],
        )
        if arr_tbl.num_rows > 0:
            arr_row = arr_tbl.to_pylist()[0]
            for k, v in arr_row.items():
                if k in ("record_id", "run_id", "file_id", "radio_slot") or v is None:
                    continue
                if isinstance(v, list):
                    non_null_elems = [x for x in v if x is not None]
                    arrays_preview[k] = {
                        "length": len(v),
                        "non_null_count": len(non_null_elems),
                        "head_8": [round(float(x), 3) if x is not None else None for x in v[:8]],
                    }

    return {
        "record_id": int(record_id),
        "source_file": frec.original_name,
        "file_id": frec.file_id,
        "file_row_id": int(file_row_id),
        "run_id": frec.run_id,
        "record": _compact_non_null_row(target_raw, include_empty=include_empty),
        "arrays_preview": arrays_preview,
        "context_before": ctx_before,
        "context_after": ctx_after,
    }


def explain_result(
    workspace: Workspace,
    record_id: int | None = None,
    artifact_id: str | None = None,
    run_id: str | None = None,
    slot_range: tuple[int, int] | list[int] | None = None,
    role: str | None = None,
    limit: int = 5,
    context_rows: int = 3,
    include_empty: bool = False,
    persist_artifact: bool = False,
) -> dict[str, Any]:
    """统一溯源回查函数：支持单点 record_id、HTML 框选 slot_range 与 Artifact 极值样本 role='top_outliers'。"""
    t0 = time.perf_counter()
    store = ArtifactStore(workspace)

    if record_id is not None:
        item = _lookup_single_record_fast(
            workspace=workspace,
            record_id=int(record_id),
            context_rows=context_rows,
            include_empty=include_empty,
        )
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        result: dict[str, Any] = {
            "mode": "single_record",
            "artifact_id": artifact_id,
            "elapsed_ms": elapsed_ms,
            "items": [item],
        }
        if persist_artifact:
            art = store.save_artifact(
                tool_name="drilldown_and_sql",
                evidence_type="evidence_drilldown",
                grain="record",
                coverage_status="complete",
                query_params={"record_id": int(record_id), "context_rows": context_rows},
                summary_dict=result,
                row_count=1,
            )
            result["saved_artifact_id"] = art.artifact_id
        return result

    if artifact_id is not None and (role == "top_outliers" or slot_range is None):
        art = store.load_artifact(artifact_id)
        candidate_ids: list[int] = []
        sdict = art.summary_dict
        for sub in sdict.get("top_divergent_subgroups", []):
            candidate_ids.extend(int(x) for x in sub.get("top_outlier_record_ids", []))
        for cp in sdict.get("top_change_points", []):
            if "change_record_id" in cp:
                candidate_ids.append(int(cp["change_record_id"]))
        candidate_ids.extend(int(x) for x in sdict.get("extreme_record_ids", []))
        off_bd = sdict.get("off_group_breakdown", {})
        if isinstance(off_bd, dict):
            candidate_ids.extend(int(x) for x in off_bd.get("residual_sample_record_ids", []))
        if not candidate_ids:
            for sr in art.sample_rows:
                if sr.get("record_id") is not None:
                    candidate_ids.append(int(sr["record_id"]))

        dedup_ids: list[int] = list(dict.fromkeys(candidate_ids))[: max(1, limit)]
        items = [
            _lookup_single_record_fast(
                workspace,
                rid,
                context_rows=context_rows,
                include_empty=include_empty,
            )
            for rid in dedup_ids
        ]
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        result = {
            "mode": "artifact_top_outliers",
            "artifact_id": artifact_id,
            "elapsed_ms": elapsed_ms,
            "items": items,
        }
        if persist_artifact:
            saved = store.save_artifact(
                tool_name="drilldown_and_sql",
                evidence_type="evidence_drilldown",
                grain="record",
                coverage_status=art.coverage_status,
                query_params={"artifact_id": artifact_id, "role": role or "top_outliers", "limit": limit},
                summary_dict=result,
                row_count=len(items),
            )
            result["saved_artifact_id"] = saved.artifact_id
        return result

    if slot_range is not None:
        start_s, end_s = int(slot_range[0]), int(slot_range[1])
        target_runs: list[str] = [run_id] if run_id else []
        if not target_runs and artifact_id is not None:
            art = store.load_artifact(artifact_id)
            if "run_id" in art.summary_dict:
                target_runs = [str(art.summary_dict["run_id"])]
            elif "run_ids" in art.summary_dict:
                target_runs = [str(x) for x in art.summary_dict["run_ids"]]

        files = workspace.list_source_files(run_ids=target_runs or None, source_type="L1_SRS")
        matched: list[dict[str, Any]] = []
        for frec in files:
            mpath = Path(frec.main_parquet_path)
            if not mpath.exists():
                continue
            tbl = pq.read_table(
                mpath,
                filters=[("radio_slot", ">=", start_s), ("radio_slot", "<", end_s)],
            )
            for r in tbl.to_pylist():
                matched.append(_compact_non_null_row(r, include_empty=include_empty))
                if len(matched) >= limit:
                    break
            if len(matched) >= limit:
                break

        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        result = {
            "mode": "slot_range",
            "slot_range_half_open": [start_s, end_s],
            "returned_count": len(matched),
            "elapsed_ms": elapsed_ms,
            "items": matched,
        }
        if persist_artifact:
            saved = store.save_artifact(
                tool_name="drilldown_and_sql",
                evidence_type="evidence_drilldown",
                grain="record",
                coverage_status="complete",
                query_params={"run_id": run_id, "slot_range": [start_s, end_s], "limit": limit},
                summary_dict=result,
                row_count=len(matched),
            )
            result["saved_artifact_id"] = saved.artifact_id
        return result

    raise ValueError(
        "Provide record_id, artifact_id, slot_range=[start, end], or sql."
    )


def validate_readonly_sql(sql: str) -> str:
    """使用 sqlglot 解析 AST：仅允许单条 SELECT/WITH 查询，且所有表引用必须属于安全视图白名单。"""
    cleaned = sql.strip().rstrip(";").strip()
    if not cleaned:
        raise ValueError("SQL query must not be empty.")

    statements = sqlglot.parse(cleaned, read="duckdb")
    if len(statements) != 1 or statements[0] is None:
        raise ValueError("Only a single read-only SELECT statement is permitted.")

    root = statements[0]
    if root.key not in ("select", "union"):
        raise ValueError(f"Disallowed SQL statement: {root.key}")

    cte_names = {
        cte.alias_or_name.lower()
        for cte in root.find_all(exp.CTE)
        if cte.alias_or_name
    }

    for tbl in root.find_all(exp.Table):
        tname = tbl.name.lower()
        if tname in cte_names:
            continue
        if tbl.db or tbl.catalog or tname not in ALLOWED_VIEWS:
            raise ValueError(
                f"Table '{tbl.sql()}' is not allowed. Permitted views: {sorted(ALLOWED_VIEWS)}"
            )

    for fn in root.find_all(exp.Anonymous | exp.Func):
        fname = fn.sql_name().lower()
        if any(fname.startswith(p) for p in FORBIDDEN_FUNC_PREFIXES):
            raise ValueError(f"Function '{fname}' is forbidden in safe SQL sandbox.")

    return cleaned


def _sql_semantic_signature(checked_sql: str) -> str:
    """提取剥离 LIMIT 常数与多余空白后的 SQL 结构签名，供语义防空转门卫识别换 LIMIT 重试。"""
    norm = re.sub(r"\blimit\s+\d+\b", "", checked_sql, flags=re.IGNORECASE)
    norm = re.sub(r"\s+", " ", norm).strip().lower()
    return hashlib.sha256(norm.encode("utf-8")).hexdigest()[:16]


def run_safe_sql(
    workspace: Workspace,
    sql: str,
    run_ids: list[str] | None = None,
    max_rows: int = 200,
    purpose: str | None = None,
    timeout_sec: float = 15.0,
) -> ToolArtifact:
    """在只读安全视图上执行 AST 校验通过的探索 SQL（512MB / 15s 预算），并清洗 Decimal/NaN。"""
    checked_sql = validate_readonly_sql(sql)
    target_runs = run_ids or [r.run_id for r in workspace.list_runs()]
    cov_status, _, limitations = evaluate_scope_coverage(workspace, target_runs)

    capped_sql = f"SELECT * FROM ({checked_sql}) AS _safe_q LIMIT {int(max_rows)}"
    t0 = time.perf_counter()
    with workspace.connect_duckdb(run_ids=target_runs) as con:
        mount_multisource_views(con, workspace, run_ids=target_runs)
        con.execute("SET memory_limit = '512MB';")
        cur = con.execute(capped_sql)
        elapsed_s = time.perf_counter() - t0
        if elapsed_s > timeout_sec:
            raise TimeoutError(
                f"Safe SQL exceeded {timeout_sec}s wall-time budget ({elapsed_s:.2f}s)."
            )
        col_names = [d[0] for d in cur.description]
        rows: list[dict[str, Any]] = [
            sanitize_json_value(dict(zip(col_names, r, strict=False)))
            for r in cur.fetchall()
        ]

    detail_table = pa.Table.from_pylist(rows) if rows else None
    summary: dict[str, Any] = {
        "sql": checked_sql,
        "purpose": purpose or "",
        "columns": col_names,
        "returned_rows": len(rows),
        "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        "rows": rows[:30],
    }

    sem_fp = compute_semantic_fingerprint(
        tool_name="drilldown_and_sql",
        evidence_type="sql_exploration",
        run_ids=target_runs,
        extra_semantic_key=_sql_semantic_signature(checked_sql),
    )
    store = ArtifactStore(workspace)
    return store.save_artifact(
        tool_name="drilldown_and_sql",
        evidence_type="sql_exploration",
        grain="record",
        coverage_status=cov_status,
        query_params={
            "sql": checked_sql,
            "purpose": purpose,
            "run_ids": sorted(target_runs),
            "max_rows": max_rows,
        },
        summary_dict=summary,
        row_count=len(rows),
        detail_table=detail_table,
        sample_rows=rows[:6],
        limitations=limitations,
        semantic_fingerprint=sem_fp,
    )


def drilldown_and_sql(
    workspace: Workspace,
    artifact_id: str | None = None,
    record_id: int | None = None,
    run_id: str | None = None,
    slot_range: tuple[int, int] | list[int] | None = None,
    role: str | None = None,
    sql: str | None = None,
    purpose: str | None = None,
    run_ids: list[str] | None = None,
    limit: int = 20,
    context_rows: int = 3,
    include_empty: bool = False,
) -> ToolArtifact:
    """正交工具 #5 统一入口：传 sql 时走受控只读 SQL，传 record_id / artifact_id / slot_range 时走极速原始宽表溯源。"""
    if sql is not None and sql.strip():
        eff_runs = run_ids or ([run_id] if run_id else None)
        return run_safe_sql(
            workspace=workspace,
            sql=sql,
            run_ids=eff_runs,
            max_rows=max(1, int(limit)),
            purpose=purpose,
        )

    res = explain_result(
        workspace=workspace,
        record_id=record_id,
        artifact_id=artifact_id,
        run_id=run_id,
        slot_range=slot_range,
        role=role,
        limit=max(1, int(limit)),
        context_rows=context_rows,
        include_empty=include_empty,
        persist_artifact=False,
    )
    items = res.get("items", [])
    sem_key = (
        f"rec={record_id}"
        if record_id is not None
        else (f"art={artifact_id}:{role}" if artifact_id else f"slot={slot_range}")
    )
    sem_fp = compute_semantic_fingerprint(
        tool_name="drilldown_and_sql",
        evidence_type="evidence_drilldown",
        run_ids=[run_id] if run_id else run_ids,
        extra_semantic_key=sem_key,
    )
    store = ArtifactStore(workspace)
    return store.save_artifact(
        tool_name="drilldown_and_sql",
        evidence_type="evidence_drilldown",
        grain="record",
        coverage_status="complete",
        query_params={
            "artifact_id": artifact_id,
            "record_id": record_id,
            "run_id": run_id,
            "slot_range": list(slot_range) if slot_range else None,
            "role": role,
            "limit": limit,
            "context_rows": context_rows,
        },
        summary_dict=res,
        row_count=len(items),
        sample_rows=items[:3],
        semantic_fingerprint=sem_fp,
    )
