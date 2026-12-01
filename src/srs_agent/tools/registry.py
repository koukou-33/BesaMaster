"""工具产物注册表（v5.1）：
- 不可变三联产物落盘（Parquet + 纯散点 WebGL HTML + JSON）与 SHA-256 校验；
- 精确查询指纹（query_fingerprint）幂等缓存复用；
- 剥离调参旋钮的语义指纹（semantic_fingerprint）供 Layer 3 防空转门卫识别换窗/换桶假进展；
- 基于 flow_status = 'VALID_FLOW' 的作用域覆盖完整性审计。
"""

from __future__ import annotations

import hashlib
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from srs_agent.data.workspace import Workspace
from srs_agent.schemas import CoverageStatus, ToolArtifact, safe_json_dumps, utc_now_iso

_CORE_SCOPE_KEYS = (
    "cell_keys",
    "logic_cell_ids",
    "crntis",
    "segment_ids",
    "resource_ids",
    "rb_range",
    "domain_id",
    "slot_range",
    "stitch_across_crnti",
)


def compute_query_fingerprint(tool_name: str, params: dict[str, Any]) -> str:
    """对工具名与完整规范化参数生成确定性 SHA-256 指纹（用于完全一致调用的缓存复用）。"""
    canonical = safe_json_dumps({"tool": tool_name, "params": params}, sort_keys=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def normalize_core_scope(scope: Any) -> dict[str, Any]:
    """提取决定观测子集的核心 Scope 过滤项，忽略顺序与空字段。"""
    if scope is None:
        return {}
    raw: dict[str, Any]
    if hasattr(scope, "model_dump"):
        raw = scope.model_dump()
    elif isinstance(scope, dict):
        raw = dict(scope)
    else:
        return {}

    cleaned: dict[str, Any] = {}
    for k in _CORE_SCOPE_KEYS:
        val = raw.get(k)
        if val is None or val == [] or val is False:
            continue
        if isinstance(val, list) and k not in ("slot_range", "rb_range"):
            cleaned[k] = sorted(val, key=str)
        elif isinstance(val, tuple):
            cleaned[k] = list(val)
        else:
            cleaned[k] = val
    return cleaned


def compute_semantic_fingerprint(
    tool_name: str,
    evidence_type: str,
    run_ids: list[str] | None = None,
    metrics: list[str] | None = None,
    drill_level: str | None = None,
    core_scope: Any = None,
    extra_semantic_key: str | None = None,
) -> str:
    """生成剥离调参旋钮（window_slots, bin_width, limit, max_rows, min_samples, SQL 空白等）的语义指纹。

    仅保留：(tool_name, evidence_type, sorted(run_ids), sorted(metrics), drill_level, core_scope, extra_semantic_key)。
    用于在 Layer 3 Gate 中精准拦截“仅仅把 window_slots 从 2000 改成 1000 或换 SQL 写法反复空转”的假进展。
    """
    payload = {
        "tool": tool_name,
        "evidence_type": evidence_type,
        "runs": sorted({str(r) for r in (run_ids or [])}),
        "metrics": sorted({str(m) for m in (metrics or [])}),
        "drill_level": str(drill_level or "default"),
        "core_scope": normalize_core_scope(core_scope),
        "extra": extra_semantic_key or "",
    }
    canonical = safe_json_dumps(payload, sort_keys=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _infer_semantic_fingerprint_from_params(
    tool_name: str,
    evidence_type: str,
    query_params: dict[str, Any],
) -> str:
    run_ids: list[str] = []
    if query_params.get("run_ids"):
        run_ids.extend(str(x) for x in query_params["run_ids"])
    if query_params.get("run_id"):
        run_ids.append(str(query_params["run_id"]))
    for k in ("run_ids_a", "run_ids_b"):
        if query_params.get(k):
            run_ids.extend(str(x) for x in query_params[k])

    metrics: list[str] = []
    if query_params.get("metrics"):
        metrics.extend(str(m) for m in query_params["metrics"])
    for mk in ("metric", "flag_field", "metric_x", "metric_y"):
        if query_params.get(mk):
            metrics.append(str(query_params[mk]))

    scope_obj = query_params.get("scope") or query_params.get("scope_filter")
    drill_level = query_params.get("drill_level")
    extra_parts: list[str] = []
    if query_params.get("group_by"):
        gb = query_params["group_by"]
        if isinstance(gb, list):
            extra_parts.append("gb=" + ",".join(sorted(str(x) for x in gb)))
        else:
            extra_parts.append(f"gb={gb}")
    if query_params.get("record_id") is not None:
        extra_parts.append(f"rec={query_params['record_id']}")
    if query_params.get("query"):
        extra_parts.append(f"q={str(query_params['query']).strip().lower()}")

    return compute_semantic_fingerprint(
        tool_name=tool_name,
        evidence_type=evidence_type,
        run_ids=run_ids,
        metrics=metrics,
        drill_level=str(drill_level) if drill_level else None,
        core_scope=scope_obj,
        extra_semantic_key="|".join(extra_parts) if extra_parts else None,
    )


def _hash_bytes_or_file(path: Path | None) -> str:
    if path is None or not path.exists():
        return ""
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(65536):
            h.update(chunk)
    return h.hexdigest()


class ArtifactStore:
    """管理 workspace_storage/artifacts/ 下所有工具产物的落盘、读取与指纹缓存。"""

    def __init__(self, workspace: Workspace) -> None:
        self.workspace = workspace

    def find_by_fingerprint(self, fingerprint: str) -> ToolArtifact | None:
        with self.workspace._sqlite_conn() as conn:
            row = conn.execute(
                """
                SELECT artifact_json_path FROM artifacts
                WHERE query_fingerprint = ?
                ORDER BY created_at DESC LIMIT 1
                """,
                (fingerprint,),
            ).fetchone()
        if row is None:
            return None
        jpath = Path(row["artifact_json_path"])
        if not jpath.exists():
            return None
        art = ToolArtifact.model_validate_json(jpath.read_text(encoding="utf-8"))
        if art.parquet_path and not Path(art.parquet_path).exists():
            return None
        if art.chart_html_path and not Path(art.chart_html_path).exists():
            return None
        return art

    def load_artifact(self, artifact_id: str) -> ToolArtifact:
        with self.workspace._sqlite_conn() as conn:
            row = conn.execute(
                "SELECT artifact_json_path FROM artifacts WHERE artifact_id = ?",
                (artifact_id,),
            ).fetchone()
        if row is not None and Path(row["artifact_json_path"]).exists():
            return ToolArtifact.model_validate_json(
                Path(row["artifact_json_path"]).read_text(encoding="utf-8")
            )
        fallback = self.workspace.artifacts_dir / artifact_id / "artifact.json"
        if fallback.exists():
            return ToolArtifact.model_validate_json(fallback.read_text(encoding="utf-8"))
        raise FileNotFoundError(f"Artifact not found: {artifact_id}")

    def save_artifact(
        self,
        tool_name: str,
        evidence_type: str,
        grain: str,
        coverage_status: CoverageStatus,
        query_params: dict[str, Any],
        summary_dict: dict[str, Any],
        row_count: int,
        detail_table: pa.Table | None = None,
        sample_rows: list[dict[str, Any]] | None = None,
        units: dict[str, str] | None = None,
        limitations: list[str] | None = None,
        chart_builder: Callable[[str, Path], Path] | None = None,
        semantic_fingerprint: str | None = None,
        reuse_cached: bool = True,
    ) -> ToolArtifact:
        fp = compute_query_fingerprint(tool_name, query_params)
        sem_fp = semantic_fingerprint or _infer_semantic_fingerprint_from_params(
            tool_name, evidence_type, query_params
        )
        if reuse_cached:
            cached = self.find_by_fingerprint(fp)
            if cached is not None:
                if not cached.semantic_fingerprint:
                    cached = cached.model_copy(update={"semantic_fingerprint": sem_fp})
                return cached

        artifact_id = f"art_{uuid.uuid4().hex[:10]}"
        art_dir = self.workspace.artifacts_dir / artifact_id
        art_dir.mkdir(parents=True, exist_ok=True)

        pq_path: Path | None = None
        if detail_table is not None:
            pq_path = art_dir / "detail.parquet"
            pq.write_table(detail_table, pq_path, compression="zstd", write_statistics=True)

        html_path: Path | None = None
        if chart_builder is not None:
            target_html = art_dir / f"{artifact_id}.html"
            html_path = chart_builder(artifact_id, target_html)

        combined_hasher = hashlib.sha256()
        combined_hasher.update(safe_json_dumps(summary_dict, sort_keys=True).encode("utf-8"))
        combined_hasher.update(_hash_bytes_or_file(pq_path).encode("ascii"))
        combined_hasher.update(_hash_bytes_or_file(html_path).encode("ascii"))
        digest = combined_hasher.hexdigest()

        created_at = utc_now_iso()
        artifact = ToolArtifact(
            artifact_id=artifact_id,
            tool_name=tool_name,
            evidence_type=evidence_type,
            grain=grain,
            coverage_status=coverage_status,
            query_fingerprint=fp,
            semantic_fingerprint=sem_fp,
            parquet_path=str(pq_path) if pq_path else None,
            chart_html_path=str(html_path) if html_path else None,
            sha256=digest,
            row_count=int(row_count),
            summary_dict=summary_dict,
            sample_rows=(sample_rows or [])[:6],
            units=units or {},
            limitations=limitations or [],
            created_at=created_at,
        )

        json_path = art_dir / "artifact.json"
        json_path.write_text(
            safe_json_dumps(artifact.model_dump(), indent=2),
            encoding="utf-8",
        )

        with self.workspace._sqlite_conn() as conn:
            conn.execute(
                """
                INSERT INTO artifacts (
                    artifact_id, tool_name, evidence_type, grain, coverage_status,
                    query_fingerprint, semantic_fingerprint, parquet_path, chart_html_path,
                    artifact_json_path, sha256, row_count, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    artifact.artifact_id,
                    artifact.tool_name,
                    artifact.evidence_type,
                    artifact.grain,
                    artifact.coverage_status,
                    artifact.query_fingerprint,
                    artifact.semantic_fingerprint,
                    artifact.parquet_path,
                    artifact.chart_html_path,
                    str(json_path),
                    artifact.sha256,
                    artifact.row_count,
                    artifact.created_at,
                ),
            )
        return artifact


def evaluate_scope_coverage(
    workspace: Workspace,
    run_ids: list[str],
    scope_where_sql: str = "",
    scope_params: list[Any] | None = None,
    assumed_complete: bool = False,
) -> tuple[CoverageStatus, int, list[str]]:
    """统一评估当前查询范围下的覆盖完整性、流控截断（flow_status != 'VALID_FLOW'）、短行补空、损坏拒收行与 PARTIAL_READY 状态。"""
    files = workspace.list_source_files(run_ids=run_ids, source_type="L1_SRS")
    failed_files = workspace.list_failed_files(run_ids=run_ids)
    if not files:
        return "unknown", 0, ["No healthy source files mounted for target runs."]

    limitations: list[str] = []
    total_rejected = sum(f.rejected_row_cnt for f in files)
    total_short = sum(f.short_row_cnt for f in files)

    if failed_files:
        bad_names = ", ".join(Path(bf.input_path).name for bf in failed_files[:5])
        limitations.append(
            f"Run is PARTIAL_READY: {len(failed_files)} broken file(s) isolated ({bad_names})."
        )
    if total_rejected > 0:
        limitations.append(
            f"Files contain {total_rejected} unparseable rejected line(s) isolated in v_rejected_rows."
        )
    if total_short > 0:
        limitations.append(
            f"Files contain {total_short} short row(s) right-padded with NULL (SHORT_ROW_PADDED)."
        )

    with workspace.connect_duckdb(run_ids=run_ids) as con:
        audit_cols = {r[0] for r in con.execute("DESCRIBE v_audit_rows").fetchall()}
        flow_expr = (
            "CASE WHEN flow_status != 'VALID_FLOW' THEN 1 ELSE 0 END"
            if "flow_status" in audit_cols
            else "CASE WHEN is_flow_ctrl_dropped THEN 1 ELSE 0 END"
        )
        q = f"""
            SELECT
                COUNT(*) AS total_cnt,
                COALESCE(SUM({flow_expr}), 0) AS flow_cnt
            FROM v_audit_rows
            {scope_where_sql}
        """
        row = con.execute(q, scope_params or []).fetchone()
        total_cnt = int(row[0]) if row else 0
        flow_cnt = int(row[1]) if row else 0

    if total_cnt == 0:
        return "unknown", 0, limitations + ["Target scope matched 0 records in audit view."]

    has_incomplete_source = (flow_cnt > 0) or (total_rejected > 0) or bool(failed_files)
    if has_incomplete_source:
        if flow_cnt > 0:
            limitations.append(
                f"Scope has {flow_cnt} TLV flow-control truncated rows (flow_status != VALID_FLOW)."
            )
        if assumed_complete:
            return "assumed_complete", flow_cnt, limitations
        return "partial", flow_cnt, limitations

    return "complete", 0, limitations
