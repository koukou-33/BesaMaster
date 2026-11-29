"""explain_result：基于 Parquet Row Group 统计索引实现单点/区间/异常极值 <100ms 毫秒级原始宽表回查。"""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from srs_agent.data.workspace import Workspace, decode_record_id
from srs_agent.tools.registry import ArtifactStore


def _compact_non_null_row(row_dict: dict[str, Any], include_empty: bool = False) -> dict[str, Any]:
    if include_empty:
        return row_dict
    return {k: v for k, v in row_dict.items() if v is not None}


def _lookup_single_record_fast(
    workspace: Workspace,
    record_id: int,
    context_rows: int = 3,
    include_empty: bool = False,
    include_arrays: bool = True,
) -> dict[str, Any]:
    """通过 record_id 直接 O(1) 定位单份 Parquet 并利用 Row Group 剪枝毫秒级拉取目标行与上下文。"""
    file_seq, file_row_id = decode_record_id(record_id)
    frec = workspace.get_file_by_seq(file_seq)
    if frec is None:
        raise KeyError(f"No source file found for record_id={record_id} (file_seq={file_seq}).")

    main_path = Path(frec.main_parquet_path)
    if not main_path.exists():
        raise FileNotFoundError(f"Main Parquet file missing: {main_path}")

    # 第一步：利用 record_id 谓词下推读取目标行完整宽表
    target_tbl = pq.read_table(main_path, filters=[("record_id", "==", int(record_id))])
    if target_tbl.num_rows == 0:
        raise KeyError(f"record_id={record_id} not found in {frec.original_name}.")

    target_raw = target_tbl.to_pylist()[0]
    target_slot = target_raw.get("radio_slot")
    seg_id = target_raw.get("segment_id")

    # 第二步：借助有序 radio_slot Row Group Min/Max 统计拉取前后各 context_rows 帧同连接段上下文
    ctx_before: list[dict[str, Any]] = []
    ctx_after: list[dict[str, Any]] = []
    if context_rows > 0 and target_slot is not None:
        slot_win = 4000  # ±2.0s 窗口，仅命中单个 Row Group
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
                "is_flow_ctrl_dropped",
            )
            if c in target_tbl.column_names
        ]
        ctx_tbl = pq.read_table(main_path, columns=ctx_cols, filters=filters)
        ctx_list = ctx_tbl.to_pylist()
        ctx_list.sort(key=lambda r: (r.get("radio_slot") or 0, r.get("file_row_id") or 0))
        pos = next(
            (idx for idx, r in enumerate(ctx_list) if int(r["record_id"]) == int(record_id)),
            None,
        )
        if pos is not None:
            ctx_before = ctx_list[max(0, pos - context_rows) : pos]
            ctx_after = ctx_list[pos + 1 : pos + 1 + context_rows]

    # 第三步：若开启附表回查且存在长数组附表，返回非空长数组长度与前 8 项预览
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
    slot_range: tuple[int, int] | None = None,
    role: str | None = None,
    limit: int = 5,
    context_rows: int = 3,
    include_empty: bool = False,
    persist_artifact: bool = False,
) -> dict[str, Any]:
    """统一溯源回查接口：支持单点 record_id、HTML 框选 slot_range 与 Artifact 异常极值 role='top_outliers'。"""
    t0 = time.perf_counter()
    store = ArtifactStore(workspace)

    # 模式 1：单点极速回查 (< 100ms)
    if record_id is not None:
        item = _lookup_single_record_fast(
            workspace=workspace,
            record_id=int(record_id),
            context_rows=context_rows,
            include_empty=include_empty,
        )
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        result = {
            "mode": "single_record",
            "artifact_id": artifact_id,
            "elapsed_ms": elapsed_ms,
            "items": [item],
        }
        if persist_artifact:
            art = store.save_artifact(
                tool_name="explain_result",
                evidence_type="evidence_drilldown",
                grain="record",
                coverage_status="complete",
                query_params={"record_id": record_id, "context_rows": context_rows},
                summary_dict=result,
                row_count=1,
            )
            result["saved_artifact_id"] = art.artifact_id
        return result

    # 模式 2：基于已有 artifact_id 的 role='top_outliers' 溯源下钻
    if artifact_id is not None and role == "top_outliers":
        art = store.load_artifact(artifact_id)
        candidate_ids: list[int] = []
        sdict = art.summary_dict
        for sub in sdict.get("top_divergent_subgroups", []):
            candidate_ids.extend(int(x) for x in sub.get("top_outlier_record_ids", []))
        for cp in sdict.get("top_change_points", []):
            if "change_record_id" in cp:
                candidate_ids.append(int(cp["change_record_id"]))
        off_bd = sdict.get("off_group_breakdown", {})
        candidate_ids.extend(int(x) for x in off_bd.get("residual_sample_record_ids", []))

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
        return {
            "mode": "artifact_top_outliers",
            "artifact_id": artifact_id,
            "elapsed_ms": elapsed_ms,
            "items": items,
        }

    # 模式 3：HTML 鼠标框选左闭右开 [start_slot, end_slot) 区间回查
    if slot_range is not None:
        start_s, end_s = int(slot_range[0]), int(slot_range[1])
        target_runs: list[str] = [run_id] if run_id else []
        if not target_runs and artifact_id is not None:
            art = store.load_artifact(artifact_id)
            if "run_id" in art.summary_dict:
                target_runs = [str(art.summary_dict["run_id"])]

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
        return {
            "mode": "slot_range",
            "slot_range_half_open": [start_s, end_s],
            "returned_count": len(matched),
            "elapsed_ms": elapsed_ms,
            "items": matched,
        }

    raise ValueError(
        "Provide --record-id <id>, (--artifact <id> --role top_outliers), or --slot-range <start:end>."
    )
