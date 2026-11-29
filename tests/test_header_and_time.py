"""测试 4,186 列 TLV 表头规范化、重复列隔离、数组分流与 radio_slot 时间轴回卷展开。"""

from __future__ import annotations

from srs_agent.data.header_norm import normalize_srs_headers
from srs_agent.data.time_align import (
    ShardAnchor,
    align_run_shards,
    assign_segment_ids,
    parse_event_epoch_sec,
    unroll_single_file_slots,
)


def test_4186_whitelist_and_duplicate_first_wins(real_4186_headers: list[str]) -> None:
    plan = normalize_srs_headers(real_4186_headers)
    assert plan.total_columns == 4186
    assert len(set(plan.normalized_names)) == 4186

    # 1. 核心白名单精确列位锁定与同名隔离
    assert plan.columns[11].normalized_name == "slotId"
    assert plan.columns[11].never_drop is True
    assert plan.columns[1809].raw_name == "slot"
    assert plan.columns[1809].normalized_name == "tlv2_slot"

    assert plan.columns[108].normalized_name == "preSinr"
    assert plan.columns[1805].normalized_name == "tlv2_preSinr"

    assert plan.columns[538].normalized_name == "srsSpfSwitch"
    assert plan.columns[1423].normalized_name == "tlv1_dup_srsSpfSwitch"
    assert plan.columns[536].normalized_name == "spfPreSinrThd"
    assert plan.columns[1425].normalized_name == "tlv1_dup_spfPreSinrThd"
    assert plan.columns[542].normalized_name == "codeUsrSpfSw"
    assert plan.columns[1428].normalized_name == "tlv1_dup_codeUsrSpfSw"

    # 2. 重复结构体块 resa0/resa1 与 lcs_ch0..7 前缀化
    assert plan.columns[1355].normalized_name.startswith("resa0_")
    assert plan.columns[1387].normalized_name.startswith("resa1_")
    assert plan.columns[1669].normalized_name.startswith("lcs_ch0_")
    assert plan.columns[1669 + 17 * 7].normalized_name.startswith("lcs_ch7_")

    # 3. 短数组展平 vs 长数组折叠
    assert plan.array_families["instBfSinrGain"].length == 4
    assert plan.array_families["instBfSinrGain"].storage_target == "main_flat"
    assert plan.array_families["isRsrp"].length == 256
    assert plan.array_families["isRsrp"].storage_target == "arrays_list"
    assert plan.array_families["postSinrPerUerRbn"].length == 1152
    assert plan.array_families["postSinrPerUerRbn"].storage_target == "arrays_list"
    assert plan.array_families["taPdp"].length == 896
    assert plan.array_families["taPdp"].storage_target == "arrays_list"


def test_date_dual_format_and_sfn_wraparound_1023_19_to_0_0() -> None:
    t_slash = parse_event_epoch_sec("2026/10/11", "10:11:21")
    t_dash = parse_event_epoch_sec("2026-10-11", "10:11:21")
    assert t_slash is not None and t_slash == t_dash

    # 1023帧 9子帧 1时隙 (slot_in_cycle=20479) -> 0帧 0子帧 0时隙 (slot_in_cycle=0) 无缝 +1 slot
    # 随后接一次跨小区微乱序 (slot 10 -> slot 8)，不应误判回绕或切 domain
    # 再接一次 31s 墙钟长缺口跨 3 个周期，最后接一次基带帧号异常重置 (500 -> 0) 切分新 domain
    frms = [1023, 0, 0, 0, 76, 500, 0]
    subs = [9, 0, 5, 4, 0, 0, 0]
    slots = [1, 0, 0, 0, 0, 0, 0]
    dates = ["2026/10/11"] * 7
    times = [
        "10:00:00",
        "10:00:00",
        "10:00:00",
        "10:00:00",
        "10:00:31",  # +31s (~62,000 slots = 3 * 20480 + 560 -> frm 76*20 = 1520, diff from 8 is 1512 -> k=3 -> 62952 slots = 31.476s)
        "10:00:35",
        "10:00:35",  # 同秒内从 frm=500 跌回 frm=0 (-10,000 slots)，触发时钟重置切 domain
    ]

    tl = unroll_single_file_slots(frms, subs, slots, dates, times)
    assert tl.radio_slots[0] == 20479
    assert tl.radio_slots[1] == 20480
    assert tl.radio_slots[2] == 20490
    assert tl.radio_slots[3] == 20488  # 跨小区 2-slot 微乱序保持在同一周期
    assert tl.domain_ids[0] == tl.domain_ids[4] == "dom_0001"
    assert tl.radio_slots[4] == 4 * 20480 + 1520
    # 第 6->7 条触发时钟重置，切入 dom_0002
    assert tl.domain_ids[6] == "dom_0002"
    assert 6 in tl.break_row_indices


def test_shard_alignment_and_3min_segment_split() -> None:
    # 分片 1 结束于 epoch=1000.0, slot_in_cycle=20000；分片 2 开始于 epoch=1011.0 (+11s ≈ 22,000 slots -> k=2? 1520 + 1*20480 = 22000? (1520 - 20000) + 2*20480 = 22480 slots = 11.24s)
    a1 = ShardAnchor("f1", 990.0, 0, 1000.0, 20000, end_cycle_offset=0)
    a2 = ShardAnchor("f2", 1011.0, 1520, 1020.0, 19520, end_cycle_offset=0)
    aligned = align_run_shards([a1, a2])
    assert aligned[0].align_status == "aligned"
    assert aligned[1].align_status == "aligned"
    assert aligned[1].cycle_offset == 2

    # 冲突分片：墙钟差 5.0s (10,000 slots)，但相位差为 0（无整数周期解）
    a3 = ShardAnchor("f3", 1005.0, 20000, 1010.0, 5000, end_cycle_offset=0)
    conflict_res = align_run_shards([a1, a3])
    assert conflict_res[1].align_status == "conflict"

    # 连接段切分：默认阈值 360,000 slots（3 分钟）
    # 间隔 20,000 slots (10s) 保持同一连接段；间隔 400,000 slots (200s > 3min) 切分为新连接段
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
