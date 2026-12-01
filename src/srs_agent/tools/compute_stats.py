"""2. compute_stats（v5.1 正交工具 #2 —— 通用客观统计与对比计算器）：
完全剥离诊断套路，以统一扁平契约提供 5 类客观统计原语，同时在底层 100% 强制执行无线数学纪律：
1. stats_summary：按任意 drill_level（cell / segment / resource / freq_rb）或显式 group_by 计算算术均值、dBm 线性功率均值、分位数与 6 维波形摘要；
2. window_series：按左闭右开 radio_slot 固定时间窗聚合，partial 窗口精确速率强制返回 NULL；
3. activation_ratio：三值逻辑（TRUE / FALSE / UNKNOWN）与分母守恒，并列条目级、轮发周期去重级与连接段级占比，检测 ue 级开关跨资源冲突（CROSS_RESOURCE_CONFLICT），并支持按外挂 feature_rule_id 拆解未生效样本；
4. group_comparison：基于 filter_a / filter_b 对比两组差异（B - A、线性功率差、每轮等权均值、背景 RSRP/流数混杂指标与 5dB RSRP 共同支持域分层加权差）；
5. subgroup_rank：基于 6 维波形特征差异综合效应量打分，自动将整体均值掩盖下的局部异常切片（a2 vs b2）排至 Top-1，并附带极值 record_id 供一键溯源。
"""

from __future__ import annotations

import math
import re
from typing import Any

import numpy as np
import pyarrow as pa

from srs_agent.data.metrics import (
    aggregate_multilevel_activation,
    compute_tristate_ratio,
    summarize_metric_array,
)
from srs_agent.data.waveform import compute_waveform_divergence_score, extract_waveform_features
from srs_agent.data.workspace import Workspace
from srs_agent.knowledge.catalog import FieldCatalog, load_feature_rules, load_field_catalog
from srs_agent.schemas import CoverageStatus, DrillLevel, ScopeFilter, ToolArtifact
from srs_agent.tools.registry import (
    ArtifactStore,
    compute_semantic_fingerprint,
    evaluate_scope_coverage,
)

DEFAULT_SUBGROUP_DIMENSIONS: tuple[tuple[str, ...], ...] = (
    ("logicCellId",),
    ("ueLayerNum",),
    ("resourceId",),
    ("slot_in_frame",),
    ("rsrp_bin_5db",),
    ("rb_band",),
    ("logicCellId", "ueLayerNum"),
    ("ueLayerNum", "resourceId"),
    ("segment_id", "resourceId"),
)


def _coerce_scope(scope_filter: ScopeFilter | dict[str, Any] | None) -> ScopeFilter | None:
    if scope_filter is None:
        return None
    if isinstance(scope_filter, ScopeFilter):
        return scope_filter
    if isinstance(scope_filter, dict):
        return ScopeFilter.model_validate(scope_filter)
    raise TypeError(f"Unsupported scope_filter type: {type(scope_filter)}")


def _eval_rule_satisfied(row: dict[str, Any], rule: dict[str, Any]) -> bool | None:
    f_name = rule["field"]
    if f_name not in row or row[f_name] is None:
        return True if rule.get("optional_if_missing", False) else None
    lhs = float(row[f_name])
    if "compare_field" in rule:
        cf = rule["compare_field"]
        if cf not in row or row[cf] is None:
            return True if rule.get("optional_if_missing", False) else None
        rhs = float(row[cf])
    else:
        rhs = float(rule["value"])

    op = rule.get("op", "==")
    if op == "==":
        return abs(lhs - rhs) < 1e-9
    if op == "!=":
        return abs(lhs - rhs) >= 1e-9
    if op == ">=":
        return lhs >= rhs
    if op == ">":
        return lhs > rhs
    if op == "<=":
        return lhs <= rhs
    if op == "<":
        return lhs < rhs
    return None


def _parse_group_filter_spec(
    spec: dict[str, Any] | str | None,
    cat: FieldCatalog,
) -> dict[str, Any]:
    """将扁平字典或简写字符串（如 'run_id=run_a'、'arm=A'、'slot_range=480000:484000'、'radio_slot<482000'、'srsSpfSwitch=0'）解析为统一过滤字典。"""
    if spec is None:
        return {}
    if isinstance(spec, dict):
        out = dict(spec)
        if "run_id" in out and "run_ids" not in out:
            out["run_ids"] = [str(out["run_id"])]
        return out

    txt = str(spec).strip()
    if not txt:
        return {}

    m_in = re.match(r"^run_ids?\s+in\s*\(([^)]+)\)$", txt, flags=re.IGNORECASE)
    if m_in:
        rids = [x.strip().strip("'\"") for x in m_in.group(1).split(",") if x.strip()]
        return {"run_ids": rids}

    m_sr = re.match(r"^slot_range\s*=\s*(-?\d+)\s*:\s*(-?\d+)$", txt, flags=re.IGNORECASE)
    if m_sr:
        return {"slot_range": [int(m_sr.group(1)), int(m_sr.group(2))]}

    m_op = re.match(r"^([A-Za-z0-9_\[\]]+)\s*(==|!=|>=|<=|>|<|=)\s*(.+)$", txt)
    if m_op:
        lhs_raw, op_raw, rhs_raw = m_op.group(1).strip(), m_op.group(2), m_op.group(3).strip().strip("'\"")
        op_norm = "==" if op_raw == "=" else op_raw
        low_lhs = lhs_raw.lower()
        if low_lhs in ("run_id", "run") and op_norm == "==":
            return {"run_ids": [x.strip() for x in rhs_raw.split(",") if x.strip()]}
        if low_lhs == "arm" and op_norm == "==":
            return {"arm": rhs_raw.upper()}
        if low_lhs == "radio_slot":
            val_i = int(float(rhs_raw))
            if op_norm == "<":
                return {"slot_lt": val_i}
            if op_norm == "<=":
                return {"slot_lt": val_i + 1}
            if op_norm == ">=":
                return {"slot_gte": val_i}
            if op_norm == ">":
                return {"slot_gte": val_i + 1}
        col_resolved = cat.resolve_name(lhs_raw)
        try:
            num_v: float | str = float(rhs_raw)
        except ValueError:
            num_v = rhs_raw
        return {"field": col_resolved, "op": op_norm, "value": num_v}

    raise ValueError(f"Unrecognized filter specification: {spec!r}")


def _row_matches_filter(
    row: dict[str, Any],
    fdict: dict[str, Any],
    run_arm_map: dict[str, str],
) -> bool:
    if not fdict:
        return True
    if fdict.get("run_ids") and str(row.get("run_id")) not in {
        str(x) for x in fdict["run_ids"]
    }:
        return False
    if fdict.get("arm") and (
        run_arm_map.get(str(row.get("run_id")), "") != str(fdict["arm"]).upper()
    ):
        return False
    rslot = row.get("radio_slot")
    if fdict.get("slot_range") is not None:
        if rslot is None:
            return False
        s0, s1 = int(fdict["slot_range"][0]), int(fdict["slot_range"][1])
        if not (s0 <= int(rslot) < s1):
            return False
    if fdict.get("slot_lt") is not None and (
        rslot is None or int(rslot) >= int(fdict["slot_lt"])
    ):
        return False
    if fdict.get("slot_gte") is not None and (
        rslot is None or int(rslot) < int(fdict["slot_gte"])
    ):
        return False
    if fdict.get("crntis") and (
        row.get("crnti") is None
        or int(row["crnti"]) not in {int(x) for x in fdict["crntis"]}
    ):
        return False
    if fdict.get("logic_cell_ids") and (
        row.get("logicCellId") is None
        or int(row["logicCellId"]) not in {int(x) for x in fdict["logic_cell_ids"]}
    ):
        return False
    if fdict.get("resource_ids") and (
        row.get("resourceId") is None
        or int(row["resourceId"]) not in {int(x) for x in fdict["resource_ids"]}
    ):
        return False
    if "field" in fdict:
        fname = str(fdict["field"])
        rv = row.get(fname)
        if rv is None:
            return False
        op = str(fdict.get("op", "=="))
        target = fdict["value"]
        if isinstance(target, (int, float)):
            fv = float(rv)
            tv = float(target)
            if op == "==" and abs(fv - tv) >= 1e-9:
                return False
            if op == "!=" and abs(fv - tv) < 1e-9:
                return False
            if op == ">=" and fv < tv:
                return False
            if op == ">" and fv <= tv:
                return False
            if op == "<=" and fv > tv:
                return False
            if op == "<" and fv >= tv:
                return False
        else:
            if op == "==" and str(rv) != str(target):
                return False
            if op == "!=" and str(rv) == str(target):
                return False
    # 支持直接写 {"srsSpfSwitch": 0} 等键值简写
    reserved = {
        "run_id",
        "run_ids",
        "arm",
        "slot_range",
        "slot_lt",
        "slot_gte",
        "crntis",
        "logic_cell_ids",
        "resource_ids",
        "field",
        "op",
        "value",
    }
    for k, v in fdict.items():
        if k in reserved or v is None:
            continue
        rv = row.get(k)
        if rv is None:
            return False
        if isinstance(v, (int, float)):
            if abs(float(rv) - float(v)) >= 1e-9:
                return False
        elif str(rv) != str(v):
            return False
    return True


def _derive_group_columns(row: dict[str, Any], stitch_udt: bool = False) -> None:
    rsrp_v = row.get("usrRsrp")
    if rsrp_v is not None and math.isfinite(float(rsrp_v)):
        b = math.floor(float(rsrp_v) / 5.0) * 5
        lbl = f"[{b},{b + 5})"
        row["rsrp_bin_5db"] = lbl
        row["rsrp_bucket"] = lbl
    else:
        row["rsrp_bin_5db"] = None
        row["rsrp_bucket"] = None

    rbs = row.get("freqUserRbStart")
    rbn = row.get("freqUserRbNum")
    row["rb_band"] = (
        f"RB[{int(rbs)},+{int(rbn or 0)})" if rbs is not None else None
    )
    if stitch_udt:
        row["effective_segment"] = f"udt_{row.get('domain_id', 'dom')}"
    else:
        row["effective_segment"] = row.get("segment_id") or f"rnti_{row.get('crnti', 'na')}"


def _drill_group_dims(drill_level: DrillLevel, group_by: list[str] | None, cat: FieldCatalog) -> list[str]:
    if group_by:
        out: list[str] = []
        for g in group_by:
            if g in ("rsrp_bin_5db", "rsrp_bucket", "rb_band", "auto_subgroups", "run_id", "cell_key", "segment_id"):
                out.append("rsrp_bin_5db" if g == "rsrp_bucket" else g)
            else:
                out.append(cat.resolve_name(g))
        return [x for x in out if x != "auto_subgroups"]
    if drill_level == "cell":
        return ["logicCellId"]
    if drill_level == "segment":
        return ["effective_segment"]
    if drill_level == "resource":
        return ["effective_segment", "resourceId"]
    if drill_level == "freq_rb":
        return ["rb_band"]
    return ["logicCellId"]


def _format_group_key(row: dict[str, Any], dims: list[str]) -> str:
    if not dims:
        return "overall"
    parts = []
    for d in dims:
        disp = "segment_id" if d == "effective_segment" else d
        parts.append(f"{disp}={row.get(d, 'na')}")
    return " & ".join(parts)


def _run_activation_mode(
    workspace: Workspace,
    cat: FieldCatalog,
    run_ids: list[str],
    flag_col: str,
    drill_level: DrillLevel,
    group_by: list[str] | None,
    feature_rule_id: str | None,
    scope: ScopeFilter | None,
    assumed_complete: bool,
    active_value: float | None,
) -> ToolArtifact:
    fspec = cat.get_field_spec(flag_col)
    resolved_feature = feature_rule_id or ("spf" if flag_col == "codeUsrSpfFlag" else None)
    feat_rules = (
        load_feature_rules(resolved_feature, knowledge_dir=workspace.settings.resolved_knowledge_dir())
        if resolved_feature
        else {}
    )
    if active_value is None and feat_rules.get("target_field") == flag_col:
        active_value = float(feat_rules.get("active_value", 1))

    where_sql, params = Workspace.build_scope_sql(scope, run_ids=run_ids)
    cov_status, flow_dropped_cnt, limitations = evaluate_scope_coverage(
        workspace,
        run_ids=run_ids,
        scope_where_sql=where_sql,
        scope_params=params,
        assumed_complete=assumed_complete,
    )

    rule_cols: set[str] = set()
    for r_spec in feat_rules.get("prerequisite_chain", []):
        rule_cols.add(str(r_spec["field"]))
        if "compare_field" in r_spec:
            rule_cols.add(str(r_spec["compare_field"]))

    dims = _drill_group_dims(drill_level, group_by, cat)
    extra_group_cols = [
        d for d in dims if d not in ("rsrp_bin_5db", "rb_band", "effective_segment")
    ]

    with workspace.connect_duckdb(run_ids=run_ids) as con:
        avail_cols = {r[0] for r in con.execute("DESCRIBE v_l1_srs_valid").fetchall()}
        col_absent = flag_col not in avail_cols
        present_rule_cols = [c for c in sorted(rule_cols) if c in avail_cols and c != flag_col]

        base_cols = [
            c
            for c in (
                "record_id",
                "run_id",
                "file_id",
                "file_row_id",
                "domain_id",
                "radio_slot",
                "uwTtiCnt1",
                "srsPeriod",
                "cell_key",
                "logicCellId",
                "crnti",
                "segment_id",
                "resourceId",
                "usrRsrp",
                "freqUserRbStart",
                "freqUserRbNum",
                *extra_group_cols,
            )
            if c in avail_cols
        ]
        sel_exprs = [f'"{c}"' for c in dict.fromkeys(base_cols)]
        if not col_absent:
            sel_exprs.append(f'TRY_CAST("{flag_col}" AS DOUBLE) AS target_val')
        for rc in present_rule_cols:
            if rc not in base_cols:
                sel_exprs.append(f'TRY_CAST("{rc}" AS DOUBLE) AS "{rc}"')

        q = f"""
            SELECT {", ".join(dict.fromkeys(sel_exprs))}
            FROM v_l1_srs_valid
            {where_sql}
            ORDER BY run_id, radio_slot, file_row_id
        """
        cur = con.execute(q, params)
        cnames = [d[0] for d in cur.description]
        valid_rows = [dict(zip(cnames, r, strict=False)) for r in cur.fetchall()]

    if col_absent:
        limitations.append(
            f"Field '{flag_col}' is absent or ALL_NULL_DROPPED in target runs; all records classified as UNKNOWN."
        )

    stitch_udt = bool(scope and scope.stitch_across_crnti)
    states: list[bool | None] = []
    seg_ids: list[str | None] = []
    cycle_keys: list[tuple[str, int] | None] = []
    per_cell_states: dict[str, list[bool | None]] = {}
    per_group_states: dict[str, list[bool | None]] = {}
    cross_res_buckets: dict[tuple[str, int], set[bool]] = {}

    for r in valid_rows:
        _derive_group_columns(r, stitch_udt=stitch_udt)
        v = None if col_absent else r.get("target_val")
        if v is None:
            st: bool | None = None
        else:
            fv = float(v)
            st = (abs(fv - active_value) < 1e-9) if active_value is not None else (abs(fv) > 0.0)

        states.append(st)
        seg = str(r["effective_segment"]) if r.get("effective_segment") else None
        seg_ids.append(seg)

        rslot = r.get("radio_slot")
        period = max(int(r["srsPeriod"]) if r.get("srsPeriod") else 40, 2)
        if seg is not None and rslot is not None:
            ckey = (seg, int(rslot) // period)
            cycle_keys.append(ckey)
            if st is not None and fspec.data_level == "ue":
                cross_res_buckets.setdefault(ckey, set()).add(st)
        elif seg is not None and r.get("uwTtiCnt1") is not None:
            ckey = (seg, int(r["uwTtiCnt1"]))
            cycle_keys.append(ckey)
            if st is not None and fspec.data_level == "ue":
                cross_res_buckets.setdefault(ckey, set()).add(st)
        else:
            cycle_keys.append(None)

        ck = str(r.get("cell_key", "unknown_cell"))
        per_cell_states.setdefault(ck, []).append(st)
        gk = _format_group_key(r, dims)
        per_group_states.setdefault(gk, []).append(st)

    conflict_cycles = sum(1 for sset in cross_res_buckets.values() if len(sset) > 1)
    if conflict_cycles > 0:
        limitations.append(
            f"Detected {conflict_cycles} CROSS_RESOURCE_CONFLICT cycle(s) on ue-level field '{flag_col}'."
        )

    multilevel = aggregate_multilevel_activation(
        states=states,
        segment_ids=seg_ids,
        cycle_keys=cycle_keys,
        flow_dropped_cnt=flow_dropped_cnt,
        coverage_status=cov_status,
    )
    by_cell_summary = {
        ck: compute_tristate_ratio(slist, flow_dropped_cnt=0, coverage_status=cov_status).to_dict()
        for ck, slist in sorted(per_cell_states.items())
    }
    by_group_summary = {
        gk: compute_tristate_ratio(slist, flow_dropped_cnt=0, coverage_status=cov_status).to_dict()
        for gk, slist in sorted(per_group_states.items())[:30]
    }

    off_rows = [r for r, st in zip(valid_rows, states, strict=False) if st is False]
    off_breakdown: dict[str, Any] = {
        "breakdown_mode": "feature_rules" if feat_rules.get("prerequisite_chain") else "generic_cell_distribution",
        "total_false_records": len(off_rows),
        "feature_rules_applied": resolved_feature,
        "reasons": [],
        "by_cell_false_counts": {},
        "residual_unexplained_count": 0,
        "residual_unexplained_ratio": None,
        "residual_sample_record_ids": [],
    }
    if off_rows:
        cell_false_map: dict[str, int] = {}
        for r in off_rows:
            ck = str(r.get("cell_key", "unknown_cell"))
            cell_false_map[ck] = cell_false_map.get(ck, 0) + 1
        off_breakdown["by_cell_false_counts"] = cell_false_map

    if off_rows and feat_rules.get("prerequisite_chain"):
        chain = feat_rules["prerequisite_chain"]
        reason_buckets: dict[str, list[int]] = {str(rule["rule_id"]): [] for rule in chain}
        residual_ids: list[int] = []
        residual_segs: set[str] = set()
        all_off_segs: set[str] = {
            str(r["segment_id"]) for r in off_rows if r.get("segment_id") is not None
        }
        for r in off_rows:
            matched_rule_id: str | None = None
            for rule in chain:
                if _eval_rule_satisfied(r, rule) is False:
                    matched_rule_id = str(rule["rule_id"])
                    break
            if matched_rule_id is not None:
                reason_buckets[matched_rule_id].append(int(r["record_id"]))
            else:
                residual_ids.append(int(r["record_id"]))
                if r.get("segment_id") is not None:
                    residual_segs.add(str(r["segment_id"]))
        total_off = len(off_rows)
        for rule in chain:
            rid = str(rule["rule_id"])
            cnt = len(reason_buckets[rid])
            off_breakdown["reasons"].append(
                {
                    "rule_id": rid,
                    "reason_zh": rule.get("reason_zh", rid),
                    "count": cnt,
                    "share_of_false": round(cnt / total_off, 4),
                    "sample_record_ids": reason_buckets[rid][:5],
                }
            )
        off_breakdown["residual_unexplained_count"] = len(residual_ids)
        off_breakdown["residual_unexplained_ratio"] = round(len(residual_ids) / total_off, 4)
        off_breakdown["residual_segment_ratio"] = (
            round(len(residual_segs) / len(all_off_segs), 4) if all_off_segs else None
        )
        off_breakdown["residual_sample_record_ids"] = residual_ids[:10]

    detail_rows = [
        {
            "record_id": int(r["record_id"]),
            "run_id": str(r["run_id"]),
            "cell_key": str(r.get("cell_key", "")),
            "segment_id": r.get("segment_id"),
            "resourceId": r.get("resourceId"),
            "radio_slot": r.get("radio_slot"),
            "tristate": "TRUE" if st is True else ("FALSE" if st is False else "UNKNOWN"),
        }
        for r, st in zip(valid_rows, states, strict=False)
    ]
    detail_table = pa.Table.from_pylist(detail_rows) if detail_rows else None

    summary = {
        "flag_field": flag_col,
        "metric": flag_col,
        "drill_level": drill_level,
        "criterion": f"== {active_value}" if active_value is not None else "!= 0",
        "cross_resource_conflict_cycles": conflict_cycles,
        "activation_summary": multilevel,
        "by_cell": by_cell_summary,
        "by_group": by_group_summary,
        "off_group_breakdown": off_breakdown,
    }

    sem_fp = compute_semantic_fingerprint(
        tool_name="compute_stats",
        evidence_type="activation_ratio",
        run_ids=run_ids,
        metrics=[flag_col],
        drill_level=drill_level,
        core_scope=scope,
        extra_semantic_key=resolved_feature or "raw_flag",
    )
    store = ArtifactStore(workspace)
    return store.save_artifact(
        tool_name="compute_stats",
        evidence_type="activation_ratio",
        grain=drill_level,
        coverage_status=cov_status,
        query_params={
            "run_ids": sorted(run_ids),
            "flag_field": flag_col,
            "drill_level": drill_level,
            "group_by": group_by,
            "feature_rule_id": resolved_feature,
            "active_value": active_value,
            "assumed_complete": assumed_complete,
            "scope": scope.model_dump() if scope else None,
        },
        summary_dict=summary,
        row_count=len(valid_rows),
        detail_table=detail_table,
        sample_rows=detail_rows[:6],
        units={flag_col: fspec.unit},
        limitations=limitations,
        semantic_fingerprint=sem_fp,
    )


def _run_window_mode(
    workspace: Workspace,
    cat: FieldCatalog,
    run_ids: list[str],
    metric_cols: list[str],
    window_slots: int,
    drill_level: DrillLevel,
    scope: ScopeFilter | None,
    assumed_complete: bool,
) -> ToolArtifact:
    if window_slots <= 0:
        raise ValueError("window_slots must be positive.")
    primary_col = metric_cols[0]
    fspec = cat.get_field_spec(primary_col)

    where_sql, params = Workspace.build_scope_sql(scope, run_ids=run_ids)
    overall_cov, _, limitations = evaluate_scope_coverage(
        workspace,
        run_ids=run_ids,
        scope_where_sql=where_sql,
        scope_params=params,
        assumed_complete=assumed_complete,
    )

    with workspace.connect_duckdb(run_ids=run_ids) as con:
        avail_cols = {r[0] for r in con.execute("DESCRIBE v_audit_rows").fetchall()}
        if primary_col not in avail_cols:
            raise ValueError(f"Column '{primary_col}' does not exist in target runs {run_ids}.")
        flow_drop_expr = (
            "flow_status != 'VALID_FLOW'"
            if "flow_status" in avail_cols
            else "is_flow_ctrl_dropped"
        )
        q = f"""
            SELECT
                run_id,
                domain_id,
                radio_slot,
                ({flow_drop_expr}) AS is_flow_drop,
                is_valid_ue_layer,
                TRY_CAST("{primary_col}" AS DOUBLE) AS val
            FROM v_audit_rows
            {where_sql}
            ORDER BY run_id, domain_id, radio_slot
        """
        rows = con.execute(q, params).fetchall()

    buckets: dict[tuple[str, str, int], dict[str, Any]] = {}
    for rid, dom_id, rslot, is_flow_drop, is_valid_layer, val in rows:
        if rslot is None:
            continue
        w_start = (int(rslot) // window_slots) * window_slots
        key = (str(rid), str(dom_id), w_start)
        b = buckets.setdefault(
            key,
            {"vals": [], "observed_valid": 0, "null_cnt": 0, "flow_dropped": 0},
        )
        if is_flow_drop:
            b["flow_dropped"] += 1
        elif is_valid_layer:
            b["observed_valid"] += 1
            if val is None:
                b["null_cnt"] += 1
            else:
                b["vals"].append(float(val))

    slots_per_sec = float(workspace.settings.scs_khz // 15 * 1000)
    win_rows: list[dict[str, Any]] = []
    for (rid, dom_id, w_start), b in sorted(buckets.items()):
        w_end = w_start + window_slots
        w_cov: CoverageStatus = (
            ("assumed_complete" if assumed_complete else "partial")
            if b["flow_dropped"] > 0
            else "complete"
        )
        stats_dict = summarize_metric_array(np.array(b["vals"], dtype=np.float64), fspec)
        exact_rate_per_sec = (
            round(b["observed_valid"] / (window_slots / slots_per_sec), 4)
            if w_cov in ("complete", "assumed_complete")
            else None
        )
        win_rows.append(
            {
                "run_id": rid,
                "domain_id": dom_id,
                "window_start_slot": w_start,
                "window_end_slot": w_end,
                "coverage_status": w_cov,
                "observed_lower_bound_cnt": int(b["observed_valid"]),
                "non_null_cnt": stats_dict["count"],
                "null_cnt": int(b["null_cnt"]),
                "flow_dropped_cnt": int(b["flow_dropped"]),
                "exact_rate_per_sec": exact_rate_per_sec,
                "mean": stats_dict["mean"],
                "linear_power_mean_dbm": stats_dict["linear_power_mean_dbm"],
                "p05": stats_dict["p05"],
                "p50": stats_dict["p50"],
                "p90": stats_dict["p90"],
                "p95": stats_dict["p95"],
                "p99": stats_dict["p99"],
            }
        )

    detail_table = pa.Table.from_pylist(win_rows) if win_rows else None
    summary = {
        "run_ids": list(run_ids),
        "metric": primary_col,
        "unit": fspec.unit,
        "drill_level": drill_level,
        "window_slots": window_slots,
        "window_count": len(win_rows),
        "windows": win_rows[:30],
    }

    # 注意：semantic_fingerprint 故意剥离 window_slots，防止模型仅把 2000 改成 1000 反复空转！
    sem_fp = compute_semantic_fingerprint(
        tool_name="compute_stats",
        evidence_type="window_series",
        run_ids=run_ids,
        metrics=[primary_col],
        drill_level=drill_level,
        core_scope=scope,
    )
    store = ArtifactStore(workspace)
    return store.save_artifact(
        tool_name="compute_stats",
        evidence_type="window_series",
        grain="window",
        coverage_status=overall_cov,
        query_params={
            "run_ids": sorted(run_ids),
            "metrics": [primary_col],
            "drill_level": drill_level,
            "window_slots": window_slots,
            "assumed_complete": assumed_complete,
            "scope": scope.model_dump() if scope else None,
        },
        summary_dict=summary,
        row_count=len(win_rows),
        detail_table=detail_table,
        sample_rows=win_rows[:6],
        units={primary_col: fspec.unit},
        limitations=limitations,
        semantic_fingerprint=sem_fp,
    )


def _run_comparison_mode(
    workspace: Workspace,
    cat: FieldCatalog,
    run_ids: list[str],
    metric_cols: list[str],
    drill_level: DrillLevel,
    group_by: list[str] | None,
    fdict_a: dict[str, Any],
    fdict_b: dict[str, Any],
    scope: ScopeFilter | None,
    assumed_complete: bool,
    min_samples: int,
    top_k: int,
) -> ToolArtifact:
    primary_col = metric_cols[0]
    fspec = cat.get_field_spec(primary_col)

    all_mounts = workspace.list_runs(run_ids=run_ids)
    run_arm_map = {m.run_id: m.arm for m in all_mounts}

    # 若 filter_a / filter_b 是基于不相交 run_ids 或 arm 的跨轮对比，执行实验组一致性与同源 CSV 防呆核验
    runs_a_explicit = list(fdict_a.get("run_ids") or [])
    runs_b_explicit = list(fdict_b.get("run_ids") or [])
    if not runs_a_explicit and fdict_a.get("arm"):
        runs_a_explicit = [m.run_id for m in all_mounts if m.arm == str(fdict_a["arm"]).upper()]
    if not runs_b_explicit and fdict_b.get("arm"):
        runs_b_explicit = [m.run_id for m in all_mounts if m.arm == str(fdict_b["arm"]).upper()]

    if runs_a_explicit and runs_b_explicit:
        if set(runs_a_explicit) & set(runs_b_explicit):
            raise ValueError("filter_a and filter_b reference overlapping run_ids.")
        mounts_ab = workspace.list_runs(runs_a_explicit + runs_b_explicit)
        if len(mounts_ab) != len(set(runs_a_explicit + runs_b_explicit)):
            raise ValueError("One or more specified runs in filter_a/filter_b do not exist.")
        exp_ids = {m.experiment_id for m in mounts_ab}
        if len(exp_ids) > 1:
            raise ValueError(f"Refusing cross-experiment A/B comparison across experiments: {sorted(exp_ids)}")
        files_a = workspace.list_source_files(runs_a_explicit, "L1_SRS")
        files_b = workspace.list_source_files(runs_b_explicit, "L1_SRS")
        if {f.sha256 for f in files_a} & {f.sha256 for f in files_b}:
            raise ValueError("Refusing A/B comparison with identical source CSV mounted in both A and B.")

    where_sql, params = Workspace.build_scope_sql(scope, run_ids=run_ids)
    cov_status, _, limitations = evaluate_scope_coverage(
        workspace,
        run_ids=run_ids,
        scope_where_sql=where_sql,
        scope_params=params,
        assumed_complete=assumed_complete,
    )

    dims_requested = _drill_group_dims(drill_level, group_by, cat)
    filter_fields = [
        str(fd["field"])
        for fd in (fdict_a, fdict_b)
        if fd.get("field")
    ]
    reserved_filter_keys = {
        "run_id", "run_ids", "arm", "slot_range", "slot_lt", "slot_gte",
        "crntis", "logic_cell_ids", "resource_ids", "field", "op", "value",
    }
    for fd in (fdict_a, fdict_b):
        for k in fd:
            if k not in reserved_filter_keys:
                filter_fields.append(cat.resolve_name(k))

    with workspace.connect_duckdb(run_ids=run_ids) as con:
        avail_cols = {r[0] for r in con.execute("DESCRIBE v_l1_srs_valid").fetchall()}
        for mcol in metric_cols:
            if mcol not in avail_cols:
                raise ValueError(f"Metric column '{mcol}' is not available in v_l1_srs_valid.")

        coord_and_dim_cols = [
            c
            for c in (
                "record_id",
                "run_id",
                "file_id",
                "file_row_id",
                "domain_id",
                "radio_slot",
                "slot_in_frame",
                "cell_key",
                "logicCellId",
                "crnti",
                "segment_id",
                "resourceId",
                "ueLayerNum",
                "usrRsrp",
                "freqUserRbStart",
                "freqUserRbNum",
                *dims_requested,
                *filter_fields,
            )
            if c in avail_cols
        ]
        sel_exprs = [f'"{c}"' for c in dict.fromkeys(coord_and_dim_cols)]
        for mcol in metric_cols:
            sel_exprs.append(f'TRY_CAST("{mcol}" AS DOUBLE) AS "__m_{mcol}"')
            if mcol not in coord_and_dim_cols:
                sel_exprs.append(f'TRY_CAST("{mcol}" AS DOUBLE) AS "{mcol}"')

        q = f"""
            SELECT {", ".join(dict.fromkeys(sel_exprs))}
            FROM v_l1_srs_valid
            {where_sql}
            ORDER BY run_id, radio_slot, file_row_id
        """
        cur = con.execute(q, params)
        cnames = [d[0] for d in cur.description]
        all_rows = [dict(zip(cnames, r, strict=False)) for r in cur.fetchall()]

    stitch_udt = bool(scope and scope.stitch_across_crnti)
    rows_a: list[dict[str, Any]] = []
    rows_b: list[dict[str, Any]] = []
    for r in all_rows:
        if r.get(f"__m_{primary_col}") is None or r.get("radio_slot") is None:
            continue
        _derive_group_columns(r, stitch_udt=stitch_udt)
        if _row_matches_filter(r, fdict_a, run_arm_map):
            rows_a.append(r)
        elif _row_matches_filter(r, fdict_b, run_arm_map):
            rows_b.append(r)

    vals_a = np.array([float(r[f"__m_{primary_col}"]) for r in rows_a], dtype=np.float64)
    vals_b = np.array([float(r[f"__m_{primary_col}"]) for r in rows_b], dtype=np.float64)
    sum_a = summarize_metric_array(vals_a, fspec)
    sum_b = summarize_metric_array(vals_b, fspec)

    delta_mean = (
        round(sum_b["mean"] - sum_a["mean"], 4)
        if (sum_a["mean"] is not None and sum_b["mean"] is not None)
        else None
    )
    delta_lin = (
        round(sum_b["linear_power_mean_dbm"] - sum_a["linear_power_mean_dbm"], 4)
        if (sum_a["linear_power_mean_dbm"] is not None and sum_b["linear_power_mean_dbm"] is not None)
        else None
    )
    delta_p50 = (
        round(sum_b["p50"] - sum_a["p50"], 4)
        if (sum_a["p50"] is not None and sum_b["p50"] is not None)
        else None
    )
    rel_delta_pct = (
        round((delta_mean / abs(sum_a["mean"])) * 100.0, 2)
        if (delta_mean is not None and sum_a["mean"] is not None and abs(sum_a["mean"]) > 1e-6)
        else None
    )

    per_run_stats: dict[str, dict[str, Any]] = {}
    for rid in run_ids:
        r_vals = np.array(
            [
                float(r[f"__m_{primary_col}"])
                for r in (rows_a + rows_b)
                if str(r["run_id"]) == rid and r.get(f"__m_{primary_col}") is not None
            ],
            dtype=np.float64,
        )
        per_run_stats[rid] = summarize_metric_array(r_vals, fspec)

    # 客观背景协变量差异指标（供 Layer 3 Playbook 按需引用混杂判断）
    confounder_flags: list[str] = []
    confounder_details: dict[str, Any] = {}
    rsrp_a = [float(r["usrRsrp"]) for r in rows_a if r.get("usrRsrp") is not None]
    rsrp_b = [float(r["usrRsrp"]) for r in rows_b if r.get("usrRsrp") is not None]
    if rsrp_a and rsrp_b and primary_col != "usrRsrp":
        rsrp_diff = float(np.mean(rsrp_b) - np.mean(rsrp_a))
        confounder_details["usrRsrp_mean_diff_db"] = round(rsrp_diff, 4)
        if abs(rsrp_diff) >= 3.0:
            confounder_flags.append(
                f"Background usrRsrp differs by {rsrp_diff:+.2f} dB between B and A; inspect rsrp_bin_5db strata."
            )

    layers_a = [int(r["ueLayerNum"]) for r in rows_a if r.get("ueLayerNum") is not None]
    layers_b = [int(r["ueLayerNum"]) for r in rows_b if r.get("ueLayerNum") is not None]
    if layers_a and layers_b:
        all_l = sorted(set(layers_a) | set(layers_b))
        dist_a = {k: round(layers_a.count(k) / len(layers_a), 4) for k in all_l}
        dist_b = {k: round(layers_b.count(k) / len(layers_b), 4) for k in all_l}
        tvd = 0.5 * sum(abs(dist_b[k] - dist_a[k]) for k in all_l)
        confounder_details["ueLayerNum_distribution"] = {"A": dist_a, "B": dist_b, "tvd": round(tvd, 4)}
        if tvd >= 0.20:
            confounder_flags.append(f"ueLayerNum composition shifted (TVD={tvd:.2f}).")

    cells_a = {str(r["cell_key"]) for r in rows_a if r.get("cell_key")}
    cells_b = {str(r["cell_key"]) for r in rows_b if r.get("cell_key")}
    confounder_details["cell_overlap"] = {
        "common_cells": sorted(cells_a & cells_b),
        "only_in_a": sorted(cells_a - cells_b),
        "only_in_b": sorted(cells_b - cells_a),
    }
    if not (cells_a & cells_b) and cells_a and cells_b:
        confounder_flags.append("Groups A and B have zero common cell_key overlap!")

    # 5dB RSRP 共同支持域分层对比
    bins_a: dict[int, list[float]] = {}
    bins_b: dict[int, list[float]] = {}
    for r in rows_a:
        sv = r.get("usrRsrp")
        if sv is not None and math.isfinite(float(sv)):
            bins_a.setdefault(math.floor(float(sv) / 5.0), []).append(float(r[f"__m_{primary_col}"]))
    for r in rows_b:
        sv = r.get("usrRsrp")
        if sv is not None and math.isfinite(float(sv)):
            bins_b.setdefault(math.floor(float(sv) / 5.0), []).append(float(r[f"__m_{primary_col}"]))

    strata_rows: list[dict[str, Any]] = []
    w_num = 0.0
    w_den = 0
    for b_idx in sorted(set(bins_a.keys()) & set(bins_b.keys())):
        va = np.array(bins_a[b_idx], dtype=np.float64)
        vb = np.array(bins_b[b_idx], dtype=np.float64)
        if va.size < min_samples or vb.size < min_samples:
            continue
        ma, mb = float(np.mean(va)), float(np.mean(vb))
        diff = mb - ma
        wt = int(va.size + vb.size)
        w_num += diff * wt
        w_den += wt
        strata_rows.append(
            {
                "stratum": f"[{b_idx * 5}, {(b_idx + 1) * 5})",
                "count_a": int(va.size),
                "count_b": int(vb.size),
                "mean_a": round(ma, 4),
                "mean_b": round(mb, 4),
                "delta_b_minus_a": round(diff, 4),
            }
        )
    stratified_weighted_delta = round(w_num / w_den, 4) if w_den > 0 else None

    # 6 维波形特征差异综合效应量排名（奥卡姆剃刀优先：同效应量下优先简练无线物理维度，稳抓局部 a2 vs b2）
    cand_dim_tuples: list[tuple[str, ...]] = list(DEFAULT_SUBGROUP_DIMENSIONS)
    if dims_requested and tuple(dims_requested) not in cand_dim_tuples:
        cand_dim_tuples.append(tuple(dims_requested))

    subgroup_results: list[dict[str, Any]] = []
    for dim_tuple in cand_dim_tuples:
        b_a: dict[str, list[dict[str, Any]]] = {}
        b_b: dict[str, list[dict[str, Any]]] = {}
        for r in rows_a:
            vals = [r.get(d) for d in dim_tuple]
            if any(v is None for v in vals):
                continue
            k_str = " & ".join(f"{d}={v}" for d, v in zip(dim_tuple, vals, strict=False))
            b_a.setdefault(k_str, []).append(r)
        for r in rows_b:
            vals = [r.get(d) for d in dim_tuple]
            if any(v is None for v in vals):
                continue
            k_str = " & ".join(f"{d}={v}" for d, v in zip(dim_tuple, vals, strict=False))
            b_b.setdefault(k_str, []).append(r)

        for k_str in sorted(set(b_a.keys()) & set(b_b.keys())):
            sa = b_a[k_str]
            sb = b_b[k_str]
            if len(sa) < min_samples or len(sb) < min_samples:
                continue
            wf_a = extract_waveform_features(
                [int(x["radio_slot"]) for x in sa],
                [float(x[f"__m_{primary_col}"]) for x in sa],
                field_spec=fspec,
            )
            wf_b = extract_waveform_features(
                [int(x["radio_slot"]) for x in sb],
                [float(x[f"__m_{primary_col}"]) for x in sb],
                field_spec=fspec,
            )
            score = compute_waveform_divergence_score(wf_a, wf_b)
            mean_ref = wf_a.mean or 0.0
            sorted_outliers = sorted(
                sb,
                key=lambda item: abs(float(item[f"__m_{primary_col}"]) - mean_ref),
                reverse=True,
            )
            top_outlier_ids = [int(x["record_id"]) for x in sorted_outliers[:5]]
            ma_disp = wf_a.linear_power_mean_dbm if wf_a.linear_power_mean_dbm is not None else wf_a.mean
            mb_disp = wf_b.linear_power_mean_dbm if wf_b.linear_power_mean_dbm is not None else wf_b.mean
            subgroup_results.append(
                {
                    "dimension": "+".join(dim_tuple),
                    "subgroup": k_str,
                    "count_a": wf_a.sample_count,
                    "count_b": wf_b.sample_count,
                    "effect_score": score,
                    "mean_a": ma_disp,
                    "mean_b": mb_disp,
                    "delta_mean": round(mb_disp - ma_disp, 4) if (ma_disp is not None and mb_disp is not None) else None,
                    "p99_a": wf_a.p99,
                    "p99_b": wf_b.p99,
                    "jitter_a": wf_a.mean_abs_diff,
                    "jitter_b": wf_b.mean_abs_diff,
                    "top_outlier_record_ids": top_outlier_ids,
                }
            )

    subgroup_results.sort(
        key=lambda x: (
            -float(x["effect_score"]),
            1 if "segment" in str(x["dimension"]) else 0,
            str(x["dimension"]).count("+"),
        )
    )

    # 若一次请求多个指标，同时补充其余指标整体对比表
    extra_metrics_diff: dict[str, Any] = {}
    for mcol in metric_cols[1:]:
        mspec = cat.get_field_spec(mcol)
        mva = np.array([float(r[f"__m_{mcol}"]) for r in rows_a if r.get(f"__m_{mcol}") is not None], dtype=np.float64)
        mvb = np.array([float(r[f"__m_{mcol}"]) for r in rows_b if r.get(f"__m_{mcol}") is not None], dtype=np.float64)
        msa = summarize_metric_array(mva, mspec)
        msb = summarize_metric_array(mvb, mspec)
        extra_metrics_diff[mcol] = {
            "group_a": msa,
            "group_b": msb,
            "delta_mean_b_minus_a": (
                round(msb["mean"] - msa["mean"], 4)
                if (msa["mean"] is not None and msb["mean"] is not None)
                else None
            ),
        }

    is_subgroup_scan = (
        bool(group_by and "auto_subgroups" in group_by)
        or (group_by is not None and len(group_by) >= 1 and group_by != ["rsrp_bin_5db"] and group_by != ["rsrp_bucket"])
        or (group_by is None and drill_level in ("segment", "resource", "freq_rb"))
    )
    ev_type = "subgroup_rank" if is_subgroup_scan else "group_comparison"

    detail_table = pa.Table.from_pylist(subgroup_results) if subgroup_results else None
    summary: dict[str, Any] = {
        "metric": primary_col,
        "metrics": metric_cols,
        "unit": fspec.unit,
        "drill_level": drill_level,
        "group_by": group_by,
        "group_comparison": {
            "group_a": sum_a,
            "group_b": sum_b,
            "delta_mean_b_minus_a": delta_mean,
            "delta_linear_power_db_b_minus_a": delta_lin,
            "delta_p50_b_minus_a": delta_p50,
            "relative_delta_pct": rel_delta_pct,
            "per_run": per_run_stats,
        },
        # 兼容字段别名供渲染模板与断言统一读取
        "ab_main_diff": {
            "arm_a": sum_a,
            "arm_b": sum_b,
            "delta_mean_b_minus_a": delta_mean,
            "delta_linear_power_db_b_minus_a": delta_lin,
            "delta_p50_b_minus_a": delta_p50,
            "per_run": per_run_stats,
        },
        "ab_confounder_check": {
            "has_confounder_warning": bool(confounder_flags),
            "warnings": confounder_flags,
            "details": confounder_details,
        },
        "ab_stratified_diff": {
            "stratify_by": "usrRsrp",
            "bin_width": 5.0,
            "common_support_strata_count": len(strata_rows),
            "stratified_weighted_delta": stratified_weighted_delta,
            "strata": strata_rows,
        },
        "evaluated_subgroups_count": len(subgroup_results),
        "top_divergent_subgroups": subgroup_results[:top_k],
    }
    if extra_metrics_diff:
        summary["extra_metrics_comparison"] = extra_metrics_diff

    gb_sem = ",".join(sorted(group_by)) if group_by else drill_level
    sem_fp = compute_semantic_fingerprint(
        tool_name="compute_stats",
        evidence_type=ev_type,
        run_ids=run_ids,
        metrics=metric_cols,
        drill_level=drill_level,
        core_scope=scope,
        extra_semantic_key=f"gb={gb_sem}",
    )
    store = ArtifactStore(workspace)
    return store.save_artifact(
        tool_name="compute_stats",
        evidence_type=ev_type,
        grain=drill_level,
        coverage_status=cov_status,
        query_params={
            "run_ids": sorted(run_ids),
            "metrics": metric_cols,
            "drill_level": drill_level,
            "group_by": group_by,
            "filter_a": fdict_a,
            "filter_b": fdict_b,
            "scope": scope.model_dump() if scope else None,
            "min_samples": min_samples,
        },
        summary_dict=summary,
        row_count=len(rows_a) + len(rows_b),
        detail_table=detail_table,
        sample_rows=subgroup_results[:6],
        units={m: cat.get_field_spec(m).unit for m in metric_cols},
        limitations=limitations,
        semantic_fingerprint=sem_fp,
    )


def compute_stats(
    workspace: Workspace,
    run_ids: list[str],
    metrics: list[str] | None = None,
    drill_level: DrillLevel = "cell",
    group_by: list[str] | None = None,
    filter_a: dict[str, Any] | str | None = None,
    filter_b: dict[str, Any] | str | None = None,
    window_slots: int | None = None,
    flag_field: str | None = None,
    feature_rule_id: str | None = None,
    scope_filter: ScopeFilter | dict[str, Any] | None = None,
    assumed_complete: bool = False,
    active_value: float | None = None,
    min_samples: int = 5,
    top_k: int = 12,
) -> ToolArtifact:
    """正交工具 #2 统一入口：根据客观统计原语参数输出 stats_summary / window_series / activation_ratio / group_comparison / subgroup_rank。"""
    if not run_ids:
        raise ValueError("run_ids must be non-empty.")

    scope = _coerce_scope(scope_filter)
    cat = load_field_catalog("l1_srs", "v1", knowledge_dir=workspace.settings.resolved_knowledge_dir())

    # 1. 三值非零激活占比模式
    if flag_field or (feature_rule_id and metrics and len(metrics) == 1):
        raw_flag = flag_field or metrics[0]  # type: ignore[index]
        resolved_flag = cat.resolve_name(raw_flag)
        return _run_activation_mode(
            workspace=workspace,
            cat=cat,
            run_ids=run_ids,
            flag_col=resolved_flag,
            drill_level=drill_level,
            group_by=group_by,
            feature_rule_id=feature_rule_id,
            scope=scope,
            assumed_complete=assumed_complete,
            active_value=active_value,
        )

    if not metrics:
        raise ValueError("Provide metrics=[...] or flag_field='...' for compute_stats.")
    resolved_metrics = [cat.resolve_name(m) for m in metrics]

    # 2. 固定时间窗序列统计模式
    if window_slots is not None and filter_a is None and filter_b is None:
        return _run_window_mode(
            workspace=workspace,
            cat=cat,
            run_ids=run_ids,
            metric_cols=resolved_metrics,
            window_slots=int(window_slots),
            drill_level=drill_level,
            scope=scope,
            assumed_complete=assumed_complete,
        )

    # 3. 两组对比与 6 维子群效应量排序模式
    if filter_a is not None and filter_b is not None:
        fdict_a = _parse_group_filter_spec(filter_a, cat)
        fdict_b = _parse_group_filter_spec(filter_b, cat)
        return _run_comparison_mode(
            workspace=workspace,
            cat=cat,
            run_ids=run_ids,
            metric_cols=resolved_metrics,
            drill_level=drill_level,
            group_by=group_by,
            fdict_a=fdict_a,
            fdict_b=fdict_b,
            scope=scope,
            assumed_complete=assumed_complete,
            min_samples=min_samples,
            top_k=top_k,
        )

    # 4. 单组按 drill_level / group_by 汇总统计模式 (stats_summary)
    where_sql, params = Workspace.build_scope_sql(scope, run_ids=run_ids)
    cov_status, flow_cnt, limitations = evaluate_scope_coverage(
        workspace,
        run_ids=run_ids,
        scope_where_sql=where_sql,
        scope_params=params,
        assumed_complete=assumed_complete,
    )

    dims = _drill_group_dims(drill_level, group_by, cat)
    extra_cols = [d for d in dims if d not in ("rsrp_bin_5db", "rb_band", "effective_segment")]

    with workspace.connect_duckdb(run_ids=run_ids) as con:
        avail_cols = {r[0] for r in con.execute("DESCRIBE v_l1_srs_valid").fetchall()}
        for mcol in resolved_metrics:
            if mcol not in avail_cols:
                raise ValueError(f"Metric column '{mcol}' is not available in v_l1_srs_valid.")

        base_cols = [
            c
            for c in (
                "record_id",
                "run_id",
                "domain_id",
                "radio_slot",
                "file_row_id",
                "cell_key",
                "logicCellId",
                "crnti",
                "segment_id",
                "resourceId",
                "usrRsrp",
                "freqUserRbStart",
                "freqUserRbNum",
                *extra_cols,
            )
            if c in avail_cols
        ]
        sel_exprs = [f'"{c}"' for c in dict.fromkeys(base_cols)]
        for mcol in resolved_metrics:
            sel_exprs.append(f'TRY_CAST("{mcol}" AS DOUBLE) AS "__m_{mcol}"')

        q = f"""
            SELECT {", ".join(dict.fromkeys(sel_exprs))}
            FROM v_l1_srs_valid
            {where_sql}
            ORDER BY radio_slot, file_row_id
        """
        cur = con.execute(q, params)
        cnames = [d[0] for d in cur.description]
        rows = [dict(zip(cnames, r, strict=False)) for r in cur.fetchall()]

    stitch_udt = bool(scope and scope.stitch_across_crnti)
    grouped_rows: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        _derive_group_columns(r, stitch_udt=stitch_udt)
        gk = _format_group_key(r, dims)
        grouped_rows.setdefault(gk, []).append(r)

    primary_col = resolved_metrics[0]
    primary_spec = cat.get_field_spec(primary_col)
    overall_metrics_summary: dict[str, Any] = {}
    for mcol in resolved_metrics:
        mspec = cat.get_field_spec(mcol)
        mvals = np.array(
            [float(r[f"__m_{mcol}"]) for r in rows if r.get(f"__m_{mcol}") is not None],
            dtype=np.float64,
        )
        overall_metrics_summary[mcol] = summarize_metric_array(mvals, mspec)

    group_rows_out: list[dict[str, Any]] = []
    for gk, grows in sorted(grouped_rows.items()):
        s_vals = [int(x["radio_slot"]) for x in grows if x.get(f"__m_{primary_col}") is not None and x.get("radio_slot") is not None]
        m_vals = [float(x[f"__m_{primary_col}"]) for x in grows if x.get(f"__m_{primary_col}") is not None and x.get("radio_slot") is not None]
        st_dict = summarize_metric_array(np.array(m_vals, dtype=np.float64), primary_spec)
        wf = extract_waveform_features(s_vals, m_vals, field_spec=primary_spec, flow_break_cnt=flow_cnt)
        group_rows_out.append(
            {
                "group": gk,
                "count": st_dict["count"],
                "mean": st_dict["mean"],
                "linear_power_mean_dbm": st_dict["linear_power_mean_dbm"],
                "std": st_dict["std"],
                "p05": st_dict["p05"],
                "p50": st_dict["p50"],
                "p90": st_dict["p90"],
                "p95": st_dict["p95"],
                "p99": st_dict["p99"],
                "jitter_mean_abs_diff": wf.mean_abs_diff,
                "spike_ratio": wf.spike_ratio,
                "slope_per_sec": wf.slope_per_sec,
            }
        )

    group_rows_out.sort(key=lambda x: int(x["count"]), reverse=True)
    detail_table = pa.Table.from_pylist(group_rows_out) if group_rows_out else None

    summary = {
        "run_ids": list(run_ids),
        "metrics": resolved_metrics,
        "primary_metric": primary_col,
        "drill_level": drill_level,
        "group_by": dims,
        "overall": overall_metrics_summary,
        "group_count": len(group_rows_out),
        "groups": group_rows_out[:top_k],
    }

    sem_fp = compute_semantic_fingerprint(
        tool_name="compute_stats",
        evidence_type="stats_summary",
        run_ids=run_ids,
        metrics=resolved_metrics,
        drill_level=drill_level,
        core_scope=scope,
        extra_semantic_key=",".join(dims),
    )
    store = ArtifactStore(workspace)
    return store.save_artifact(
        tool_name="compute_stats",
        evidence_type="stats_summary",
        grain=drill_level,
        coverage_status=cov_status,
        query_params={
            "run_ids": sorted(run_ids),
            "metrics": resolved_metrics,
            "drill_level": drill_level,
            "group_by": group_by,
            "scope": scope.model_dump() if scope else None,
        },
        summary_dict=summary,
        row_count=len(rows),
        detail_table=detail_table,
        sample_rows=group_rows_out[:6],
        units={m: cat.get_field_spec(m).unit for m in resolved_metrics},
        limitations=limitations,
        semantic_fingerprint=sem_fp,
    )
