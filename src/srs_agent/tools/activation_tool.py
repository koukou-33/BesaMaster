"""analyze_nonzero_activation：多份数据非零占比 / 特性生效比例批量统计与外挂规则原因拆解。"""

from __future__ import annotations

from typing import Any

import pyarrow as pa

from srs_agent.data.metrics import aggregate_multilevel_activation, compute_tristate_ratio
from srs_agent.data.workspace import Workspace
from srs_agent.knowledge.catalog import load_feature_rules, load_field_catalog
from srs_agent.schemas import ScopeFilter, ToolArtifact
from srs_agent.tools.registry import ArtifactStore, evaluate_scope_coverage


def _eval_rule_satisfied(row: dict[str, Any], rule: dict[str, Any]) -> bool | None:
    """判定单条记录是否满足某项特性前置条件。"""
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


def analyze_nonzero_activation(
    workspace: Workspace,
    run_ids: list[str],
    metric: str,
    scope: ScopeFilter | None = None,
    active_value: float | None = None,
    feature_id: str | None = None,
    assumed_complete: bool = False,
) -> ToolArtifact:
    """执行三值逻辑（TRUE/FALSE/UNKNOWN）分母守恒统计，同步输出条目级、轮发去重级与连接段级占比，并拆解未生效原因。"""
    if not run_ids:
        raise ValueError("run_ids must be non-empty.")

    cat = load_field_catalog("l1_srs", "v1")
    target_col = cat.resolve_name(metric)
    fspec = cat.get_field_spec(target_col)

    # 若指定了特性规则（或目标列恰为 codeUsrSpfFlag），加载对应拆解链
    resolved_feature = feature_id or ("spf" if target_col == "codeUsrSpfFlag" else None)
    feat_rules = load_feature_rules(resolved_feature) if resolved_feature else {}
    if active_value is None and feat_rules.get("target_field") == target_col:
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

    with workspace.connect_duckdb(run_ids=run_ids) as con:
        avail_cols = {r[0] for r in con.execute("DESCRIBE v_l1_srs_valid").fetchall()}
        col_absent = target_col not in avail_cols
        present_rule_cols = [c for c in sorted(rule_cols) if c in avail_cols and c != target_col]

        sel_cols = [
            "record_id",
            "run_id",
            "file_id",
            "file_row_id",
            "domain_id",
            "radio_slot",
            "uwTtiCnt1",
            "srsPeriod",
            "cell_key",
            "crnti",
            "segment_id",
            "resourceId",
        ]
        sel_cols = [c for c in sel_cols if c in avail_cols]
        if not col_absent:
            sel_cols.append(f'TRY_CAST("{target_col}" AS DOUBLE) AS target_val')
        for rc in present_rule_cols:
            sel_cols.append(f'TRY_CAST("{rc}" AS DOUBLE) AS "{rc}"')

        q = f"""
            SELECT {", ".join(dict.fromkeys(sel_cols))}
            FROM v_l1_srs_valid
            {where_sql}
            ORDER BY run_id, radio_slot, file_row_id
        """
        cur = con.execute(q, params)
        cnames = [d[0] for d in cur.description]
        valid_rows = [dict(zip(cnames, r, strict=False)) for r in cur.fetchall()]

    if col_absent:
        limitations.append(
            f"Field '{target_col}' is absent or ALL_NULL_DROPPED in target runs; all records classified as UNKNOWN."
        )

    states: list[bool | None] = []
    seg_ids: list[str | None] = []
    cycle_keys: list[tuple[str, int] | None] = []
    per_cell_states: dict[str, list[bool | None]] = {}

    stitch_udt = bool(scope and scope.stitch_across_crnti)
    for r in valid_rows:
        v = None if col_absent else r.get("target_val")
        if v is None:
            st: bool | None = None
        else:
            fv = float(v)
            st = (abs(fv - active_value) < 1e-9) if active_value is not None else (abs(fv) > 0.0)

        states.append(st)
        seg = f"udt_{r.get('domain_id', 'dom')}" if stitch_udt else r.get("segment_id")
        seg_ids.append(seg)

        # 轮发周期去重键：优先按 (segment_id, floor(radio_slot / period)) 去重，消除 1T4R(4行) vs 2T4R(2行) 加权偏差
        rslot = r.get("radio_slot")
        period = int(r["srsPeriod"]) if r.get("srsPeriod") else 40
        period = max(period, 2)
        if seg is not None and rslot is not None:
            cycle_keys.append((str(seg), int(rslot) // period))
        elif seg is not None and r.get("uwTtiCnt1") is not None:
            cycle_keys.append((str(seg), int(r["uwTtiCnt1"])))
        else:
            cycle_keys.append(None)

        ck = str(r.get("cell_key", "unknown_cell"))
        per_cell_states.setdefault(ck, []).append(st)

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

    # 未生效样本 (st is False) 分层原因拆解 (off_group_breakdown)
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
                sat = _eval_rule_satisfied(r, rule)
                if sat is False:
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
        "metric": target_col,
        "criterion": f"== {active_value}" if active_value is not None else "!= 0",
        "activation_summary": multilevel,
        "by_cell": by_cell_summary,
        "off_group_breakdown": off_breakdown,
    }

    store = ArtifactStore(workspace)
    return store.save_artifact(
        tool_name="analyze_nonzero_activation",
        evidence_type="activation_summary",
        grain="segment",
        coverage_status=cov_status,
        query_params={
            "run_ids": sorted(run_ids),
            "metric": target_col,
            "active_value": active_value,
            "feature_id": resolved_feature,
            "assumed_complete": assumed_complete,
            "scope": scope.model_dump() if scope else None,
        },
        summary_dict=summary,
        row_count=len(valid_rows),
        detail_table=detail_table,
        sample_rows=detail_rows[:6],
        units={target_col: fspec.unit},
        limitations=limitations,
    )
