"""测试 Layer 1 零硬编码动态 TLV 表头规范化、3,907/4,186 列漂移、大小写碰撞防护与 radio_slot 时间轴展开（v5.1）。"""

from __future__ import annotations

from srs_agent.data.header_norm import normalize_srs_headers
from srs_agent.data.time_align import (
    ShardAnchor,
    align_run_shards,
    assign_segment_ids,
    parse_event_epoch_sec,
    unroll_single_file_slots,
)


def test_zero_hardcoded_dynamic_tlv_and_case_insensitive_uniqueness(
    real_4186_headers: list[str],
) -> None:
    plan = normalize_srs_headers(real_4186_headers)
    assert plan.total_columns == 4186
    assert plan.tlv_count == 4
    # 大小写不敏感意义下 100% 唯一（防止 ripMoveFlag vs ripmoveFlag 在 DuckDB 报 Duplicate column）
    lower_set = {name.lower() for name in plan.normalized_names}
    assert len(lower_set) == 4186

    # 1. 核心白名单保护与 TLV2 裸 slot 防歧义改名
    assert plan.columns[8].normalized_name == "symIdx"
    assert plan.columns[8].never_drop is True
    assert plan.columns[11].normalized_name == "slotId"
    assert plan.columns[11].never_drop is True
    assert plan.columns[1809].raw_name == "slot"
    assert plan.columns[1809].normalized_name == "tlv2_slot"

    # 2. 同名重复列遵循“首次保留标准名 + 后续 tlv{k}_dup{n}_ 前缀隔离”
    assert plan.columns[108].normalized_name == "preSinr"
    assert plan.columns[1805].normalized_name == "tlv2_dup1_preSinr"
    assert plan.columns[538].normalized_name == "srsSpfSwitch"
    assert plan.columns[1423].normalized_name == "tlv1_dup1_srsSpfSwitch"
    assert plan.columns[536].normalized_name == "spfPreSinrThd"
    assert plan.columns[1425].normalized_name == "tlv1_dup1_spfPreSinrThd"
    assert plan.columns[542].normalized_name == "codeUsrSpfSw"
    assert plan.columns[1428].normalized_name == "tlv1_dup1_codeUsrSpfSw"

    # 3. 短数组展平 vs 长数组折叠
    assert plan.array_families["instBfSinrGain"].length == 4
    assert plan.array_families["instBfSinrGain"].storage_target == "main_flat"
    assert plan.array_families["isRsrp"].length == 256
    assert plan.array_families["isRsrp"].storage_target == "arrays_list"
    assert plan.array_families["postSinrPerUerRbn"].length == 1152
    assert plan.array_families["postSinrPerUerRbn"].storage_target == "arrays_list"
    assert plan.array_families["taPdp"].length == 896
    assert plan.array_families["taPdp"].storage_target == "arrays_list"

    # 4. 验证 3,907 列版本动态漂移 + 人工注入 ripMoveFlag / ripmoveFlag 大小写碰撞零报错
    drifted_3907 = real_4186_headers[:3905] + ["ripMoveFlag", "ripmoveFlag"]
    assert len(drifted_3907) == 3907
    plan_3907 = normalize_srs_headers(drifted_3907)
    assert plan_3907.total_columns == 3907
    assert len({n.lower() for n in plan_3907.normalized_names}) == 3907
    assert plan_3907.warnings == []


def test_date_dual_format_and_sfn_wraparound_1023_19_to_0_0() -> None:
    t_slash = parse_event_epoch_sec("2026/10/11", "10:11:21")
    t_dash = parse_event_epoch_sec("2026-10-11", "10:11:21")
    assert t_slash is not None and t_slash == t_dash

    frms = [1023, 0, 0, 0, 76, 500, 0]
    subs = [9, 0, 5, 4, 0, 0, 0]
    slots = [1, 0, 0, 0, 0, 0, 0]
    dates = ["2026/10/11"] * 7
    times = [
        "10:00:00",
        "10:00:00",
        "10:00:00",
        "10:00:00",
        "10:00:31",
        "10:00:35",
        "10:00:35",
    ]

    tl = unroll_single_file_slots(frms, subs, slots, dates, times)
    assert tl.radio_slots[0] == 20479
    assert tl.radio_slots[1] == 20480
    assert tl.radio_slots[2] == 20490
    assert tl.radio_slots[3] == 20488
    assert tl.domain_ids[0] == tl.domain_ids[4] == "dom_0001"
    assert tl.radio_slots[4] == 4 * 20480 + 1520
    assert tl.domain_ids[6] == "dom_0002"
    assert 6 in tl.break_row_indices


def test_shard_alignment_and_3min_segment_split() -> None:
    a1 = ShardAnchor("f1", 990.0, 0, 1000.0, 20000, end_cycle_offset=0)
    a2 = ShardAnchor("f2", 1011.0, 1520, 1020.0, 19520, end_cycle_offset=0)
    aligned = align_run_shards([a1, a2])
    assert aligned[0].align_status == "aligned"
    assert aligned[1].align_status == "aligned"
    assert aligned[1].cycle_offset == 2

    a3 = ShardAnchor("f3", 1005.0, 20000, 1010.0, 5000, end_cycle_offset=0)
    conflict_res = align_run_shards([a1, a3])
    assert conflict_res[1].align_status == "conflict"

    segs = assign_segment_ids(
        domain_ids=["dom_0001"] * 3,
        cell_keys=["cell_101_1"] * 3,
        crntis=[5001, 5001, 5001],
        radio_slots=[1000, 21_000, 421_000],
        file_row_ids=[1, 2, 3],
        max_gap_slots=360_000,
    )
    assert segs[0] == segs[1]
    assert segs[2] != segs[1]
    assert segs[2] is not None and segs[2].endswith("_02")
