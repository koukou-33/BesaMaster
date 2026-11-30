"""run_safe_sql：经 sqlglot AST 严格只读校验、安全视图白名单约束与 JSON/Decimal 边界清洗的长尾探索查询工具。"""

from __future__ import annotations

from typing import Any

import pyarrow as pa
import sqlglot
from sqlglot import exp

from srs_agent.data.multisource import mount_multisource_views
from srs_agent.data.workspace import Workspace
from srs_agent.schemas import ToolArtifact, sanitize_json_value
from srs_agent.tools.registry import ArtifactStore, evaluate_scope_coverage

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


def validate_readonly_sql(sql: str) -> str:
    """使用 sqlglot 解析 AST：仅允许单条 SELECT/WITH 查询，且表引用必须属于安全视图白名单。"""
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


def run_safe_sql(
    workspace: Workspace,
    sql: str,
    run_ids: list[str] | None = None,
    max_rows: int = 200,
) -> ToolArtifact:
    """在只读安全视图上执行 AST 校验通过的探索 SQL，并将 DuckDB 返回的 Decimal/NaN 收敛为安全类型。"""
    checked_sql = validate_readonly_sql(sql)
    target_runs = run_ids or [r.run_id for r in workspace.list_runs()]
    cov_status, _, limitations = evaluate_scope_coverage(workspace, target_runs)

    capped_sql = f"SELECT * FROM ({checked_sql}) AS _safe_q LIMIT {int(max_rows)}"
    with workspace.connect_duckdb(run_ids=target_runs) as con:
        mount_multisource_views(con, workspace, run_ids=target_runs)
        con.execute("SET memory_limit = '512MB';")
        cur = con.execute(capped_sql)
        col_names = [d[0] for d in cur.description]
        # 立即对 DuckDB 聚合可能产生的 Decimal / NaN / Timestamp 执行递归安全收敛
        rows: list[dict[str, Any]] = [
            sanitize_json_value(dict(zip(col_names, r, strict=False)))
            for r in cur.fetchall()
        ]

    detail_table = pa.Table.from_pylist(rows) if rows else None
    summary: dict[str, Any] = {
        "sql": checked_sql,
        "columns": col_names,
        "returned_rows": len(rows),
        "rows": rows[:30],
    }

    store = ArtifactStore(workspace)
    return store.save_artifact(
        tool_name="run_safe_sql",
        evidence_type="sql_exploration",
        grain="record",
        coverage_status=cov_status,
        query_params={"sql": checked_sql, "run_ids": sorted(target_runs), "max_rows": max_rows},
        summary_dict=summary,
        row_count=len(rows),
        detail_table=detail_table,
        sample_rows=rows[:6],
        limitations=limitations,
    )
