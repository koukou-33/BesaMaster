"""Layer 3 多指标联动 3 级预期标尺（yardstick.py，v5.1）：
与 Layer 2 客观数学工具（analyze_series / compute_stats）彻底解耦，在方法论层基于外置知识库执行三级判定：
1. Tier 1 物理硬边界（domain_relations.yaml hard_physical_bounds）：如 TA 短时跳变折算车速 > 500 km/h；当 scale=null 时严格标 RAW_UNIT_UNSCALED 拒绝强算；
2. Tier 2 历史统计基线包络：对照前半段或正常基线段 P05～P95 包络线，越界占比 ≥ 25% 标 OUT_OF_ENVELOPE；
3. Tier 3 物理角色第一性原理（_concepts.yaml first_principles & domain_relations.yaml coupling_rules）：
   推导结果显式标记 inference_tag='principle_inference'；违背第一性原理标 PRINCIPLE_CONFLICT 并建议交接 Code Agent；
   三者均未命中则严格降级 FACT_ONLY_NEED_EXPERT，绝不编造因果结论。
"""

from __future__ import annotations

from typing import Any

from srs_agent.knowledge.catalog import FieldCatalog, load_domain_relations, load_field_catalog


def evaluate_expectation_yardstick(
    coupling_summary: dict[str, Any],
    catalog: FieldCatalog | None = None,
    domain_relations: dict[str, Any] | None = None,
    knowledge_dir: str | None = None,
) -> dict[str, Any]:
    """消费 analyze_series (metric_coupling) 的客观统计摘要，输出三级预期标尺判定结果。"""
    cat = catalog or load_field_catalog("l1_srs", "v1", knowledge_dir=knowledge_dir)
    dom_rels = domain_relations if domain_relations is not None else load_domain_relations(knowledge_dir)

    col_x = cat.resolve_name(str(coupling_summary.get("metric_x", "")))
    col_y = cat.resolve_name(str(coupling_summary.get("metric_y", "")))
    spec_x = cat.get_field_spec(col_x)
    spec_y = cat.get_field_spec(col_y)

    cm = coupling_summary.get("coupling_metrics", {})
    kin = coupling_summary.get("kinematics_and_envelope", {})
    ctrl_deltas = coupling_summary.get("control_metrics_delta", {})

    rho = cm.get("zero_lag_spearman_rho")
    onset_lag = cm.get("onset_lag_slots")
    dx = float(cm.get("delta_x_second_minus_first_half") or 0.0)
    dy = float(cm.get("delta_y_second_minus_first_half") or 0.0)

    # ==================== Tier 1: 物理硬边界 ====================
    tier1_status = "PASS"
    tier1_notes: list[str] = []
    for hb in dom_rels.get("hard_physical_bounds", []):
        hb_field = hb.get("field")
        if hb_field not in (col_x, col_y):
            continue
        target_spec = spec_x if hb_field == col_x else spec_y
        if hb.get("requires_confirmed_scale", True) and target_spec.scale is None:
            tier1_status = "RAW_UNIT_UNSCALED"
            tier1_notes.append(
                f"Field '{hb_field}' has unit='{target_spec.unit}' (scale=null); "
                f"skipping km/h speed conversion until baseband scale is confirmed."
            )
        elif target_spec.scale is not None:
            peak_rate = kin.get(f"{hb_field}_peak_abs_rate_per_sec")
            if peak_rate is not None:
                step_m = float(hb.get("ta_step_meters", 39.0625)) * float(target_spec.scale)
                max_kmh = float(hb.get("max_radial_speed_kmh", 500.0))
                peak_kmh = float(peak_rate) * step_m * 3.6
                if peak_kmh > max_kmh:
                    tier1_status = "HARD_BOUND_VIOLATION"
                    tier1_notes.append(
                        f"Peak equivalent radial speed {peak_kmh:.1f} km/h > {max_kmh} km/h "
                        f"(non-physical timing jump / multipath lock switch)."
                    )

    # ==================== Tier 2: 历史数据基线包络 ====================
    exceed_ratio = kin.get(f"{col_y}_post_out_of_envelope_ratio")
    if exceed_ratio is None:
        tier2_status = "INSUFFICIENT_DATA"
        exceed_f = 0.0
    else:
        exceed_f = float(exceed_ratio)
        tier2_status = "OUT_OF_ENVELOPE" if exceed_f >= 0.25 else "WITHIN_ENVELOPE"

    # ==================== Tier 3: 物理角色第一性原理 & 先验联动规则 ====================
    tier3_status = "NEED_EXPERT_CONFIRMATION"
    tier3_matched_rule: str | None = None
    tier3_explanation = "No deterministic principle rule triggered; deferring causal judgment."

    def _role_control_stable(ctrl_role: str, max_abs_delta: float = 1.5) -> bool:
        for tm_name, tinfo in ctrl_deltas.items():
            tspec = cat.get_field_spec(tm_name)
            if (
                tspec.physical_role == ctrl_role
                and abs(float(tinfo.get("delta", 0.0))) > max_abs_delta
            ):
                return False
        return True

    # 3.1 检查 _concepts.yaml 定义的 4 类物理角色第一性原理
    orientations = [
        (spec_x, spec_y, dx, dy),
        (spec_y, spec_x, dy, dx),
    ]
    for sx, sy, d1, d2 in orientations:
        # 规则 1: fp_sinr_from_rsrp_ni (SIGNAL_POWER <-> SINR, INTERFERENCE_NOISE stable)
        if (
            sx.physical_role == "SIGNAL_POWER"
            and sy.physical_role == "SINR"
            and abs(d1) >= 1.5
            and _role_control_stable("INTERFERENCE_NOISE", 1.5)
        ):
            tier3_matched_rule = "fp_sinr_from_rsrp_ni"
            if d1 * d2 > 0 and abs(d2) >= 0.5:
                tier3_status = "CONSISTENT_WITH_PRINCIPLE"
                tier3_explanation = "SIGNAL_POWER 与 SINR 在底噪稳定下同向变化，符合第一性原理预期。"
            elif d1 * d2 < 0 and abs(d2) >= 1.0:
                tier3_status = "PRINCIPLE_CONFLICT"
                tier3_explanation = (
                    "底噪稳定而 SIGNAL_POWER 与 SINR 反向变化（违背 fp_sinr_from_rsrp_ni），"
                    "提示可能存在高 RSRP 限幅、滤波滞后或估计异常，建议交接 Code Agent 核查源码。"
                )
            break

        # 规则 2: fp_sinr_from_ni_spike (INTERFERENCE_NOISE <-> SINR, SIGNAL_POWER stable)
        if (
            sx.physical_role == "INTERFERENCE_NOISE"
            and sy.physical_role == "SINR"
            and abs(d1) >= 1.5
            and _role_control_stable("SIGNAL_POWER", 2.0)
        ):
            tier3_matched_rule = "fp_sinr_from_ni_spike"
            if d1 * d2 < 0 and abs(d2) >= 0.5:
                tier3_status = "CONSISTENT_WITH_PRINCIPLE"
                tier3_explanation = "有用信号稳定下底噪抬升导致 SINR 同步回落，符合干扰主导恶化预期。"
            elif d1 * d2 > 0 and abs(d2) >= 1.0:
                tier3_status = "PRINCIPLE_CONFLICT"
                tier3_explanation = (
                    "有用信号稳定但底噪与 SINR 同向抬升（违背 fp_sinr_from_ni_spike），"
                    "建议交接 Code Agent 核查 NI/SINR 估计分支。"
                )
            break

        # 规则 3: fp_move_away_ta_rsrp (PROPAGATION_DELAY <-> SIGNAL_POWER)
        if (
            sx.physical_role == "PROPAGATION_DELAY"
            and sy.physical_role == "SIGNAL_POWER"
            and abs(d1) >= 2.0
            and d1 * d2 < 0
        ):
            tier3_matched_rule = "fp_move_away_ta_rsrp"
            tier3_status = "CONSISTENT_WITH_PRINCIPLE"
            tier3_explanation = "传播距离拉远伴随接收信号功率回落，符合传播衰减第一性原理。"
            break

        # 规则 4: fp_dispersion_bf_gain (CHANNEL_DISPERSION <-> BF_GAIN, SIGNAL_POWER stable)
        if (
            sx.physical_role == "CHANNEL_DISPERSION"
            and sy.physical_role == "BF_GAIN"
            and abs(d1) >= 2.0
            and _role_control_stable("SIGNAL_POWER", 2.0)
        ):
            tier3_matched_rule = "fp_dispersion_bf_gain"
            if d1 * d2 < 0:
                tier3_status = "CONSISTENT_WITH_PRINCIPLE"
                tier3_explanation = "信道时延色散增大导致波束赋形增益回落，符合第一性原理预期。"
            elif d1 * d2 > 0 and abs(d2) >= 1.0:
                tier3_status = "PRINCIPLE_CONFLICT"
                tier3_explanation = "色散剧增但 BF_GAIN 反向升高，建议核查赋形增益计算公式。"
            break

    # 3.2 若未命中角色级规则，进一步核对 domain_relations.yaml 具名字段联动规则
    if tier3_matched_rule is None and rho is not None:
        rho_f = float(rho)
        for cr in dom_rels.get("coupling_rules", []):
            pair_set = {cr.get("metric_x"), cr.get("metric_y")}
            if pair_set != {col_x, col_y}:
                continue
            min_r = float(cr.get("min_abs_spearman", 0.35))
            exp_rel = str(cr.get("expected_relation", ""))
            if abs(rho_f) >= min_r:
                tier3_matched_rule = str(cr["id"])
                tier3_explanation = str(cr.get("description", ""))
                if (
                    exp_rel in ("positive", "positive_or_step_sync")
                    and rho_f > 0
                ) or (exp_rel == "negative" and rho_f < 0):
                    tier3_status = "CONSISTENT_WITH_PRINCIPLE"
                else:
                    tier3_status = "PRINCIPLE_CONFLICT"
                break
            if exp_rel == "positive_or_step_sync" and onset_lag == 0 and dx * dy > 0:
                tier3_matched_rule = str(cr["id"])
                tier3_explanation = str(cr.get("description", ""))
                tier3_status = "CONSISTENT_WITH_PRINCIPLE"
                break

    recommend_handoff = (
        tier1_status == "HARD_BOUND_VIOLATION" or tier3_status == "PRINCIPLE_CONFLICT"
    )
    fallback_mode = (
        "FACT_ONLY_NEED_EXPERT"
        if (
            tier1_status in ("PASS", "RAW_UNIT_UNSCALED")
            and tier3_status == "NEED_EXPERT_CONFIRMATION"
        )
        else "CONCLUSIVE"
    )

    return {
        "tier1_hard_physical_bound": {
            "status": tier1_status,
            "notes": tier1_notes,
        },
        "tier2_statistical_envelope": {
            "status": tier2_status,
            "post_change_out_of_envelope_ratio": exceed_f,
        },
        "tier3_first_principles": {
            "status": tier3_status,
            "matched_rule": tier3_matched_rule,
            "inference_tag": "principle_inference" if tier3_matched_rule else None,
            "explanation": tier3_explanation,
        },
        "recommend_code_agent_handoff": recommend_handoff,
        "recommended_output_mode": fallback_mode,
    }
