"""scan_subgroup_divergence：多维/分段子群差异自动扫描（稳抓整体均值掩盖下的局部 a2 vs b2 异常）。"""

from __future__ import annotations

import math
from typing import Any

import pyarrow as pa

from srs_agent.data.waveform import compute_waveform_divergence_score, extract_waveform_features
from srs_agent.data.workspace import Workspace
from srs_agent.knowledge.catalog import load_field_catalog
from srs_agent.schemas import ScopeFilter, ToolArtifact
from srs_agent.tools.registry import ArtifactStore, evaluate_scope_coverage

DEFAULT_DIMENSIONS = [
    ("logicCellId",),
    ("ueLayerNum",),
    ("resourceId",),
    ("slot_in_frame",),
    ("rsrp_bucket",),
    ("logicCellId", "ueLayerNum"),
    ("ueLayerNum", "resourceId"),
]


def scan_subgroup_divergence(
    workspace: Workspace,
    metric: str,
    run_ids_a: list[str] | None = None,
    run_ids_b: list[str] | None = None,
    run_id: str | None = None,
    split_slot: int | None = None,
    window_a: tuple[int, int] | None = None,
    window_b: tuple[int, int] | None = None,
    scope: ScopeFilter | None = None,
    min_samples: int = 10,
    top_k: int = 10,
) -> ToolArtifact:
    """在多个候选维度与组合切片上对比两组群体 6 维波形特征，将显著异常子群（a2 vs b2）排至首位。"""
    cat = load_field_catalog("l1_srs", "v1")
    target_col = cat.resolve_name(metric)
    fspec = cat.get_field_spec(target_col)

    # 判定对比模式：跨轮 A/B 对比 vs 单轮内前后时段/框选双窗口对比
    if run_ids_a and run_ids_b:
        mode = "ab_runs"
        target_runs = list(run_ids_a) + list(run_ids_b)
    elif run_id and (split_slot is not None or (window_a is not None and window_b is not None)):
        mode = "temporal_split"
        target_runs = [run_id]
    else:
        raise ValueError(
            "Provide either (run_ids_a & run_ids_b) OR (run_id with split_slot or window_a/window_b)."
        )

    where_sql, params = Workspace.build_scope_sql(scope, run_ids=target_runs)
    cov_status, _, limitations = evaluate_scope_coverage(workspace, target_runs, where_sql, params)

    with workspace.connect_duckdb(run_ids=target_runs) as con:
        avail_cols = {r[0] for r in con.execute("DESCRIBE v_l1_srs_valid").fetchall()}
        if target_col not in avail_cols:
            raise ValueError(f"Metric '{target_col}' is not available in v_l1_srs_valid.")

        dim_cols = [
            c
            for c in ("logicCellId", "ueLayerNum", "resourceId", "slot_in_frame", "usrRsrp")
            if c in avail_cols and c != target_col
        ]
        sel_cols = [
            "record_id",
            "run_id",
            "radio_slot",
            "file_row_id",
            "cell_key",
            "crnti",
            "segment_id",
            f'TRY_CAST("{target_col}" AS DOUBLE) AS metric_val',
        ] + [f'"{c}"' for c in dim_cols]

        q = f"""
            SELECT {", ".join(dict.fromkeys(sel_cols))}
            FROM v_l1_srs_valid
            {where_sql}
            ORDER BY radio_slot, file_row_id
        """
        cur = con.execute(q, params)
        cnames = [d[0] for d in cur.description]
        all_rows = [dict(zip(cnames, r, strict=False)) for r in cur.fetchall()]

    set_a = set(run_ids_a or [])
    group_a: list[dict[str, Any]] = []
    group_b: list[dict[str, Any]] = []

    for r in all_rows:
        if r.get("metric_val") is None or r.get("radio_slot") is None:
            continue
        # 派生 5dB RSRP 分桶标签
        rsrp_v = r["metric_val"] if target_col == "usrRsrp" else r.get("usrRsrp")
        if rsrp_v is not None and math.isfinite(float(rsrp_v)):
            b = math.floor(float(rsrp_v) / 5.0) * 5
            r["rsrp_bucket"] = f"[{b},{b + 5})"
        else:
            r["rsrp_bucket"] = None

        slot_i = int(r["radio_slot"])
        if mode == "ab_runs":
            if r["run_id"] in set_a:
                group_a.append(r)
            else:
                group_b.append(r)
        else:
            if window_a is not None and window_b is not None:
                if window_a[0] <= slot_i < window_a[1]:
                    group_a.append(r)
                elif window_b[0] <= slot_i < window_b[1]:
                    group_b.append(r)
            elif split_slot is not None:
                if slot_i < split_slot:
                    group_a.append(r)
                else:
                    group_b.append(r)

    overall_wf_a = extract_waveform_features(
        [int(r["radio_slot"]) for r in group_a],
        [float(r["metric_val"]) for r in group_a],
        field_spec=fspec,
    )
    overall_wf_b = extract_waveform_features(
        [int(r["radio_slot"]) for r in group_b],
        [float(r["metric_val"]) for r in group_b],
        field_spec=fspec,
    )
    overall_score = compute_waveform_divergence_score(overall_wf_a, overall_wf_b)

    subgroup_results: list[dict[str, Any]] = []
    for dim_tuple in DEFAULT_DIMENSIONS:
        buckets_a: dict[str, list[dict[str, Any]]] = {}
        buckets_b: dict[str, list[dict[str, Any]]] = {}

        for r in group_a:
            vals = [r.get(d) for d in dim_tuple]
            if any(v is None for v in vals):
                continue
            key_str = " & ".join(f"{d}={v}" for d, v in zip(dim_tuple, vals, strict=False))
            buckets_a.setdefault(key_str, []).append(r)

        for r in group_b:
            vals = [r.get(d) for d in dim_tuple]
            if any(v is None for v in vals):
                continue
            key_str = " & ".join(f"{d}={v}" for d, v in zip(dim_tuple, vals, strict=False))
            buckets_b.setdefault(key_str, []).append(r)

        for key_str in sorted(set(buckets_a.keys()) & set(buckets_b.keys())):
            sub_a = buckets_a[key_str]
            sub_b = buckets_b[key_str]
            if len(sub_a) < min_samples or len(sub_b) < min_samples:
                continue

            wf_a = extract_waveform_features(
                [int(x["radio_slot"]) for x in sub_a],
                [float(x["metric_val"]) for x in sub_a],
                field_spec=fspec,
            )
            wf_b = extract_waveform_features(
                [int(x["radio_slot"]) for x in sub_b],
                [float(x["metric_val"]) for x in sub_b],
                field_spec=fspec,
            )
            score = compute_waveform_divergence_score(wf_a, wf_b)

            # 提取该子群在 B 侧最极端的 Top-5 record_ids 供 explain_result 一键下钻
            mean_ref = wf_a.mean or 0.0
            sorted_outliers = sorted(
                sub_b,
                key=lambda item: abs(float(item["metric_val"]) - mean_ref),
                reverse=True,
            )
            top_outlier_ids = [int(x["record_id"]) for x in sorted_outliers[:5]]

            mean_a_disp = (
                wf_a.linear_power_mean_dbm
                if wf_a.linear_power_mean_dbm is not None
                else wf_a.mean
            )
            mean_b_disp = (
                wf_b.linear_power_mean_dbm
                if wf_b.linear_power_mean_dbm is not None
                else wf_b.mean
            )
            delta_disp = (
                round(mean_b_disp - mean_a_disp, 4)
                if (mean_a_disp is not None and mean_b_disp is not None)
                else None
            )

            subgroup_results.append(
                {
                    "dimension": "+".join(dim_tuple),
                    "subgroup": key_str,
                    "count_a": wf_a.sample_count,
                    "count_b": wf_b.sample_count,
                    "effect_score": score,
                    "mean_a": mean_a_disp,
                    "mean_b": mean_b_disp,
                    "delta_mean": delta_disp,
                    "p99_a": wf_a.p99,
                    "p99_b": wf_b.p99,
                    "jitter_a": wf_a.mean_abs_diff,
                    "jitter_b": wf_b.mean_abs_diff,
                    "top_outlier_record_ids": top_outlier_ids,
                }
            )

    subgroup_results.sort(key=lambda x: float(x["effect_score"]), reverse=True)
    detail_table = pa.Table.from_pylist(subgroup_results) if subgroup_results else None

    summary = {
        "mode": mode,
        "metric": target_col,
        "unit": fspec.unit,
        "overall": {
            "count_a": overall_wf_a.sample_count,
            "count_b": overall_wf_b.sample_count,
            "effect_score": overall_score,
            "waveform_a": overall_wf_a.model_dump(),
            "waveform_b": overall_wf_b.model_dump(),
        },
        "evaluated_subgroups_count": len(subgroup_results),
        "top_divergent_subgroups": subgroup_results[:top_k],
    }

    sample_rows = subgroup_results[:6]
    store = ArtifactStore(workspace)
    return store.save_artifact(
        tool_name="scan_subgroup_divergence",
        evidence_type="subgroup_divergence_scan",
        grain="segment_window",
        coverage_status=cov_status,
        query_params={
            "mode": mode,
            "metric": target_col,
            "run_ids_a": sorted(run_ids_a) if run_ids_a else None,
            "run_ids_b": sorted(run_ids_b) if run_ids_b else None,
            "run_id": run_id,
            "split_slot": split_slot,
            "window_a": list(window_a) if window_a else None,
            "window_b": list(window_b) if window_b else None,
            "scope": scope.model_dump() if scope else None,
            "min_samples": min_samples,
        },
        summary_dict=summary,
        row_count=len(subgroup_results),
        detail_table=detail_table,
        sample_rows=sample_rows,
        units={target_col: fspec.unit},
        limitations=limitations,
    )
