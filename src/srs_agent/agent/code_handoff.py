"""Code Agent 离线/在线双态协同接口（code_handoff.py，v5.1 适配 field_catalog.v2 状态机）：
1. 离线态：校验并导入由 Code Agent 从基带 C/C++ 源码提取的字段字典补丁（自动标记 status=VERIFIED_BY_CODE）；
2. 在线态：当 Data Agent 触达数据边界或违背物理预期时，生成带 SHA-256 证据绑定、不含原始敏感 CSV 与密钥的交接 ZIP 包。
"""

from __future__ import annotations

import hashlib
import json
import re
import zipfile
from pathlib import Path
from typing import Any

import yaml

from srs_agent.data.workspace import Workspace
from srs_agent.knowledge.catalog import load_field_catalog
from srs_agent.schemas import safe_json_dumps, utc_now_iso
from srs_agent.tools.registry import ArtifactStore

CODE_REF_RE = re.compile(r"^[A-Za-z0-9_./-]+\.(?:c|cc|cpp|cxx|h|hpp):\d+$")


def validate_and_apply_code_catalog_patch(
    patch_payload: dict[str, Any],
    knowledge_dir: Path,
    dry_run: bool = True,
) -> dict[str, Any]:
    """校验 Code Agent 离线导出的字段源码标定补丁（code_ref / unit / scale / sentinel_values），可选落盘同步。"""
    source_type = str(patch_payload.get("source_type", "l1_srs")).lower()
    version = str(patch_payload.get("format_version", "v1"))
    cat_path = knowledge_dir / "field_catalog" / source_type / f"{version}.yaml"
    if not cat_path.exists():
        raise FileNotFoundError(f"Target catalog file does not exist: {cat_path}")

    loader = getattr(yaml, "CSafeLoader", yaml.SafeLoader)
    raw_cat = yaml.load(cat_path.read_text(encoding="utf-8"), Loader=loader)
    fields_section: dict[str, Any] = raw_cat.setdefault("fields", {})

    field_updates = patch_payload.get("field_updates", {})
    if not isinstance(field_updates, dict) or not field_updates:
        raise ValueError("patch_payload.field_updates must be a non-empty dictionary.")

    applied_diffs: list[dict[str, Any]] = []
    for fname, upd in field_updates.items():
        if not isinstance(upd, dict):
            raise TypeError(f"Update entry for '{fname}' must be a dict.")

        code_ref = upd.get("code_ref")
        if code_ref is not None and not CODE_REF_RE.match(str(code_ref)):
            raise ValueError(
                f"Invalid code_ref '{code_ref}' for '{fname}': must match '<file.c|h>:<line>'."
            )

        existing = fields_section.get(fname, {})
        if existing.get("never_drop") is True and upd.get("never_drop") is False:
            raise ValueError(
                f"Refusing to disable never_drop protection on core whitelist field '{fname}'."
            )

        merged = dict(existing)
        allowed_keys = (
            "status",
            "dtype",
            "physical_role",
            "data_level",
            "zh_name",
            "unit",
            "scale",
            "code_ref",
            "sentinel_values",
            "extreme_bounds",
            "aliases",
        )
        for allowed_k in allowed_keys:
            if allowed_k in upd:
                merged[allowed_k] = upd[allowed_k]
        if code_ref and "status" not in upd:
            merged["status"] = "VERIFIED_BY_CODE"

        applied_diffs.append(
            {
                "field": fname,
                "before": {
                    k: existing.get(k) for k in ("status", "unit", "scale", "code_ref")
                },
                "after": {
                    k: merged.get(k) for k in ("status", "unit", "scale", "code_ref")
                },
            }
        )
        fields_section[fname] = merged

    if not dry_run:
        cat_path.write_text(
            yaml.safe_dump(raw_cat, allow_unicode=True, sort_keys=False),
            encoding="utf-8",
        )
        load_field_catalog.cache_clear()

    return {
        "source_type": source_type,
        "format_version": version,
        "dry_run": dry_run,
        "updated_field_count": len(applied_diffs),
        "diffs": applied_diffs,
    }


def build_online_code_handoff_bundle(
    workspace: Workspace,
    analysis_id: str,
    developer_note: str = "",
    output_zip_path: Path | None = None,
) -> dict[str, Any]:
    """生成面向只读 Code Agent 的在线源码接力包（含 SHA-256 证据清单与定向源码核查问题，严禁编造行号）。"""
    snap_path = workspace.root / "analyses" / f"{analysis_id}.json"
    if not snap_path.exists():
        raise FileNotFoundError(f"Analysis snapshot not found: {analysis_id}")
    snap = json.loads(snap_path.read_text(encoding="utf-8"))

    ctx = snap.get("context", {})
    report = snap.get("final_report", {})
    raw_arts = snap.get("artifacts", [])
    store = ArtifactStore(workspace)
    cat = load_field_catalog("l1_srs", "v1")

    verified_artifacts: list[dict[str, Any]] = []
    involved_metrics: set[str] = set()
    investigation_tasks: list[str] = []

    for a_meta in raw_arts:
        aid = str(a_meta["artifact_id"])
        art = store.load_artifact(aid)
        jpath = workspace.artifacts_dir / aid / "artifact.json"
        file_sha = hashlib.sha256(jpath.read_bytes()).hexdigest()

        sd = art.summary_dict
        for mk in ("metric", "metric_x", "metric_y", "flag_field"):
            if sd.get(mk):
                involved_metrics.add(str(sd[mk]))
        for m_item in sd.get("metrics", []):
            if isinstance(m_item, str):
                involved_metrics.add(m_item)

        yard = sd.get("expectation_yardstick", {})
        if isinstance(yard, dict):
            t3 = yard.get("tier3_first_principles", {})
            if t3.get("status") == "PRINCIPLE_CONFLICT":
                investigation_tasks.append(
                    f"核查 `{sd.get('metric_x')}` 与 `{sd.get('metric_y')}` 计算链路是否存在饱和限幅、AGC 分段补偿或平滑滤波回退（观测现象：{t3.get('explanation')}）。"
                )
            t1 = yard.get("tier1_hard_physical_bound", {})
            if t1.get("status") in ("HARD_BOUND_VIOLATION", "RAW_UNIT_UNSCALED"):
                investigation_tasks.append(
                    f"确认 `{sd.get('metric_x')}` 在基带导出结构体中的定点缩放因子 scale 与多径主径选择门限。"
                )

        off_bd = sd.get("off_group_breakdown", {})
        if isinstance(off_bd, dict) and int(off_bd.get("residual_unexplained_count", 0)) > 0:
            involved_metrics.add(str(sd.get("flag_field") or sd.get("metric") or "codeUsrSpfFlag"))
            investigation_tasks.append(
                f"核查 `{sd.get('flag_field') or sd.get('metric')}` 赋值分支是否存在 CSV 未导出的内部互斥条件或二级滤波标志（当前残余未解释样本={off_bd['residual_unexplained_count']} 条）。"
            )

        verified_artifacts.append(
            {
                "artifact_id": aid,
                "tool_name": art.tool_name,
                "evidence_type": art.evidence_type,
                "coverage_status": art.coverage_status,
                "artifact_sha256": art.sha256,
                "json_file_sha256": file_sha,
                "summary_dict": sd,
            }
        )

    field_code_refs: list[dict[str, Any]] = []
    for m_name in sorted(involved_metrics):
        fspec = cat.get_field_spec(m_name)
        field_code_refs.append(
            {
                "field_name": fspec.name,
                "status": fspec.status,
                "tlv_segment": fspec.tlv_segment,
                "unit": fspec.unit,
                "scale": fspec.scale,
                # 严格防幻觉契约：字典未登记源码位置时显式标记 NOT_PROVIDED，绝不伪造 .c 行号！
                "code_ref": fspec.code_ref if fspec.code_ref else "NOT_PROVIDED",
            }
        )

    if not investigation_tasks:
        investigation_tasks.append(
            "结合已核验统计证据核查相关指标在 L1 基带源码中的定标单位、滤波窗长与异常保护分支。"
        )

    manifest = {
        "schema": "srs-code-handoff.v2",
        "created_at": utc_now_iso(),
        "analysis_id": analysis_id,
        "question": ctx.get("question", ""),
        "scope": ctx.get("scope", {}),
        "output_mode": report.get("output_mode"),
        "stop_reason": report.get("stop_reason"),
        "developer_note": developer_note,
        "excludes_raw_csv_and_credentials": True,
        "field_code_references": field_code_refs,
        "investigation_tasks": investigation_tasks,
        "evidence_count": len(verified_artifacts),
        "verified_evidence": verified_artifacts,
    }

    handoff_dir = workspace.artifacts_dir / "handoffs"
    handoff_dir.mkdir(parents=True, exist_ok=True)
    json_out = handoff_dir / f"{analysis_id}_code_handoff.json"
    manifest_json = safe_json_dumps(manifest, indent=2)
    json_out.write_text(manifest_json, encoding="utf-8")

    zip_out = output_zip_path or (handoff_dir / f"{analysis_id}_code_handoff.zip")
    zip_out.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_out, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("handoff_manifest.json", manifest_json)
        for va in verified_artifacts:
            aid = va["artifact_id"]
            zf.writestr(
                f"evidence/{aid}.json",
                safe_json_dumps(va["summary_dict"], indent=2),
            )

    return {
        "analysis_id": analysis_id,
        "handoff_json_path": str(json_out),
        "handoff_zip_path": str(zip_out),
        "manifest": manifest,
    }
