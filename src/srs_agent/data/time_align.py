"""radio_slot 统一无线时间轴计算、单文件回卷展开、跨分片校准与 segment_id 连接段切分。"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from srs_agent.schemas import AlignStatus

# 30 kHz 子载波间隔标准常量（每子帧 2 slot，每帧 20 slot，SFN 1024 帧 = 20,480 slot = 10.24s）
DEFAULT_SCS_KHZ = 30
MAX_REORDER_JITTER_SLOTS = 400      # 200ms 缓冲刷盘乱序容忍窗（防跨小区交错上报误判回绕或时钟重置）
WALLCLOCK_LONG_GAP_SEC = 6.0        # 超过 6 秒墙钟缺口启用跨多周期整数倍推算
WALLCLOCK_QUANT_TOL_SEC = 2.0       # 秒级 uwTime 量化容差（±2.0 秒，远小于单周期 10.24 秒）
SHARD_ALIGN_TOL_SEC = 1.5           # 轮内跨分片锚点校准容差（±1.5 秒）


@dataclass(frozen=True)
class RadioClockSpec:
    """基于子载波间隔（默认 30kHz）的无线时隙时钟参数。"""

    scs_khz: int = DEFAULT_SCS_KHZ

    def __post_init__(self) -> None:
        if self.scs_khz not in (15, 30, 60, 120):
            raise ValueError(f"Unsupported NR SCS: {self.scs_khz} kHz")

    @property
    def slots_per_subframe(self) -> int:
        return self.scs_khz // 15

    @property
    def slots_per_frame(self) -> int:
        return 10 * self.slots_per_subframe

    @property
    def cycle_slots(self) -> int:
        return 1024 * self.slots_per_frame

    @property
    def slots_per_second(self) -> int:
        return 1000 * self.slots_per_subframe

    @property
    def slot_duration_us(self) -> float:
        return 1000.0 / self.slots_per_subframe

    def compute_slot_in_cycle(
        self,
        frm_num: int | None,
        sub_frm_num: int | None,
        slot_id: int | None,
    ) -> int | None:
        if frm_num is None or sub_frm_num is None or slot_id is None:
            return None
        if not (0 <= frm_num <= 1023):
            return None
        if not (0 <= sub_frm_num <= 9):
            return None
        if not (0 <= slot_id < self.slots_per_subframe):
            return None
        slot_in_frame = sub_frm_num * self.slots_per_subframe + slot_id
        return frm_num * self.slots_per_frame + slot_in_frame


def parse_event_epoch_sec(uw_date: str | None, uw_time: str | None) -> float | None:
    """解析 uwDate + uwTime（同时兼容 2026/10/11 与 2026-10-11）为相对 UTC 秒数。"""
    if not uw_date or not uw_time:
        return None
    d_str = str(uw_date).strip().replace("/", "-")
    t_str = str(uw_time).strip()
    if not d_str or not t_str:
        return None
    try:
        parts_d = d_str.split("-")
        parts_t = t_str.split(":")
        if len(parts_d) != 3 or len(parts_t) < 2:
            return None
        year, month, day = int(parts_d[0]), int(parts_d[1]), int(parts_d[2])
        hour, minute = int(parts_t[0]), int(parts_t[1])
        sec_float = float(parts_t[2]) if len(parts_t) >= 3 else 0.0
        sec = int(sec_float)
        micro = round((sec_float - sec) * 1_000_000)
        dt = datetime(year, month, day, hour, minute, sec, micro, tzinfo=UTC)
        return dt.timestamp()
    except (ValueError, OverflowError):
        return None


@dataclass(frozen=True)
class UnrolledTimeline:
    """单文件展开后的时间轴结果。"""

    radio_slots: list[int | None]
    slot_in_frames: list[int | None]
    slot_in_cycles: list[int | None]
    domain_ids: list[str]
    event_epochs: list[float | None]
    break_row_indices: list[int]
    wrap_count: int


def unroll_single_file_slots(
    frm_nums: Sequence[int | None],
    sub_frm_nums: Sequence[int | None],
    slot_ids: Sequence[int | None],
    uw_dates: Sequence[str | None] | None = None,
    uw_times: Sequence[str | None] | None = None,
    domain_prefix: str = "dom",
    scs_khz: int = DEFAULT_SCS_KHZ,
    initial_cycle_offset: int = 0,
    initial_domain_seq: int = 1,
) -> UnrolledTimeline:
    """按文件行序保序展开 10.24s SFN 回卷，容忍跨小区微乱序并在时钟重置时切分 domain_id。"""
    clock = RadioClockSpec(scs_khz=scs_khz)
    cycle_slots = clock.cycle_slots
    half_cycle = cycle_slots // 2
    slots_per_sec = clock.slots_per_second
    n = len(frm_nums)

    radio_slots: list[int | None] = [None] * n
    slot_in_frames: list[int | None] = [None] * n
    slot_in_cycles: list[int | None] = [None] * n
    domain_ids: list[str] = [""] * n
    event_epochs: list[float | None] = [None] * n
    break_rows: list[int] = []

    dom_seq = initial_domain_seq
    curr_domain = f"{domain_prefix}_{dom_seq:04d}"
    curr_cycle = initial_cycle_offset
    prev_mod: int | None = None
    prev_radio: int | None = None
    prev_ts: float | None = None
    wrap_count = 0

    for i in range(n):
        d_val = uw_dates[i] if uw_dates is not None else None
        t_val = uw_times[i] if uw_times is not None else None
        ts = parse_event_epoch_sec(d_val, t_val)
        event_epochs[i] = ts

        mod = clock.compute_slot_in_cycle(frm_nums[i], sub_frm_nums[i], slot_ids[i])
        if mod is None:
            domain_ids[i] = curr_domain
            continue

        slot_in_frames[i] = mod % clock.slots_per_frame
        slot_in_cycles[i] = mod

        if prev_mod is None or prev_radio is None:
            radio = curr_cycle * cycle_slots + mod
            radio_slots[i] = radio
            domain_ids[i] = curr_domain
            prev_mod = mod
            prev_radio = radio
            if ts is not None:
                prev_ts = ts
            continue

        dt_sec = (ts - prev_ts) if (ts is not None and prev_ts is not None) else None

        # 情况 1：墙钟显著倒退（> 2 秒），判定为采集时钟重置/拼接冲突，切分新 domain
        if dt_sec is not None and dt_sec < -WALLCLOCK_QUANT_TOL_SEC:
            dom_seq += 1
            curr_domain = f"{domain_prefix}_{dom_seq:04d}"
            curr_cycle = 0
            radio = mod
            break_rows.append(i)
        # 情况 2：存在墙钟长缺口（> 6 秒），按粗时差推算跳过的完整 10.24s 周期数 k
        elif dt_sec is not None and dt_sec > WALLCLOCK_LONG_GAP_SEC:
            expected_delta = dt_sec * slots_per_sec
            raw_diff = mod - prev_mod
            k = round((expected_delta - raw_diff) / cycle_slots)
            if k < 0:
                dom_seq += 1
                curr_domain = f"{domain_prefix}_{dom_seq:04d}"
                curr_cycle = 0
                radio = mod
                break_rows.append(i)
            else:
                candidate_delta_sec = (raw_diff + k * cycle_slots) / slots_per_sec
                if abs(candidate_delta_sec - dt_sec) <= WALLCLOCK_QUANT_TOL_SEC:
                    if k > 0:
                        wrap_count += k
                    curr_cycle += k
                    radio = curr_cycle * cycle_slots + mod
                else:
                    dom_seq += 1
                    curr_domain = f"{domain_prefix}_{dom_seq:04d}"
                    curr_cycle = 0
                    radio = mod
                    break_rows.append(i)
        # 情况 3：常规连续或短间隔采样，基于环形相位差区分正常前进、1023/19->0/0 回卷、微乱序与时钟重置
        else:
            signed_mod_diff = (mod - prev_mod + half_cycle) % cycle_slots - half_cycle
            if signed_mod_diff >= -MAX_REORDER_JITTER_SLOTS:
                candidate_radio = prev_radio + signed_mod_diff
                new_cycle = candidate_radio // cycle_slots
                if new_cycle > curr_cycle:
                    wrap_count += new_cycle - curr_cycle
                curr_cycle = new_cycle
                radio = candidate_radio
            else:
                # 负跳变幅度超过 400 slots (200ms) 且非回绕，判定为基带帧号重置，切分新 domain
                dom_seq += 1
                curr_domain = f"{domain_prefix}_{dom_seq:04d}"
                curr_cycle = 0
                radio = mod
                break_rows.append(i)

        radio_slots[i] = radio
        domain_ids[i] = curr_domain
        prev_mod = mod
        prev_radio = radio
        if ts is not None:
            prev_ts = ts

    return UnrolledTimeline(
        radio_slots=radio_slots,
        slot_in_frames=slot_in_frames,
        slot_in_cycles=slot_in_cycles,
        domain_ids=domain_ids,
        event_epochs=event_epochs,
        break_row_indices=break_rows,
        wrap_count=wrap_count,
    )


@dataclass(frozen=True)
class ShardAnchor:
    """单分片首尾时钟锚点，用于同 run 多分片跨文件周期对齐校准。"""

    file_id: str
    start_epoch: float | None
    start_slot_in_cycle: int | None
    end_epoch: float | None
    end_slot_in_cycle: int | None
    end_cycle_offset: int
    has_internal_breaks: bool = False


@dataclass(frozen=True)
class ShardAlignmentResult:
    file_id: str
    align_status: AlignStatus
    cycle_offset: int
    domain_prefix: str
    note: str = ""


def align_run_shards(
    anchors: Sequence[ShardAnchor],
    scs_khz: int = DEFAULT_SCS_KHZ,
    tol_sec: float = SHARD_ALIGN_TOL_SEC,
) -> list[ShardAlignmentResult]:
    """校准同一 run 内多个 CSV 分片间的整数周期偏移 k，输出 aligned/local_only/ambiguous/conflict。"""
    if not anchors:
        return []
    clock = RadioClockSpec(scs_khz=scs_khz)
    cycle_slots = clock.cycle_slots
    slots_per_sec = clock.slots_per_second

    if len(anchors) == 1:
        a0 = anchors[0]
        has_wall = a0.start_epoch is not None and a0.start_slot_in_cycle is not None
        status: AlignStatus = "aligned" if has_wall and not a0.has_internal_breaks else "local_only"
        return [
            ShardAlignmentResult(
                file_id=a0.file_id,
                align_status=status,
                cycle_offset=0,
                domain_prefix="dom",
                note="single_file_run",
            )
        ]

    # 按起始墙钟时间排序（无墙钟排后）
    indexed = sorted(
        anchors,
        key=lambda a: (a.start_epoch is None, a.start_epoch or 0.0, a.file_id),
    )

    results: list[ShardAlignmentResult] = []
    first = indexed[0]
    if first.start_epoch is None or first.start_slot_in_cycle is None:
        return [
            ShardAlignmentResult(
                file_id=a.file_id,
                align_status="ambiguous",
                cycle_offset=0,
                domain_prefix=f"dom_{idx + 1}",
                note="missing_wallclock_anchor",
            )
            for idx, a in enumerate(anchors)
        ]

    shared_prefix = "dom"
    results_map: dict[str, ShardAlignmentResult] = {
        first.file_id: ShardAlignmentResult(
            file_id=first.file_id,
            align_status="aligned" if not first.has_internal_breaks else "local_only",
            cycle_offset=0,
            domain_prefix=shared_prefix,
            note="reference_shard",
        )
    }

    ref_epoch = first.end_epoch if first.end_epoch is not None else first.start_epoch
    ref_mod = (
        first.end_slot_in_cycle
        if first.end_slot_in_cycle is not None
        else first.start_slot_in_cycle
    )
    ref_total_cycle = first.end_cycle_offset

    for shard_idx, cur in enumerate(indexed[1:], start=2):
        if cur.start_epoch is None or cur.start_slot_in_cycle is None:
            results_map[cur.file_id] = ShardAlignmentResult(
                file_id=cur.file_id,
                align_status="ambiguous",
                cycle_offset=0,
                domain_prefix=f"dom_s{shard_idx}",
                note="missing_wallclock_or_slot_anchor",
            )
            continue

        dt = cur.start_epoch - ref_epoch
        raw_mod_diff = cur.start_slot_in_cycle - ref_mod
        center_k = round((dt * slots_per_sec - raw_mod_diff) / cycle_slots)

        valid_ks: list[int] = []
        for cand_k in range(center_k - 3, center_k + 4):
            cand_slots = raw_mod_diff + cand_k * cycle_slots
            cand_sec = cand_slots / slots_per_sec
            if cand_sec >= -0.25 and abs(cand_sec - dt) <= tol_sec:
                valid_ks.append(cand_k)

        if len(valid_ks) == 1:
            chosen_k = valid_ks[0]
            start_cycle = ref_total_cycle + chosen_k
            results_map[cur.file_id] = ShardAlignmentResult(
                file_id=cur.file_id,
                align_status="aligned" if not cur.has_internal_breaks else "local_only",
                cycle_offset=start_cycle,
                domain_prefix=shared_prefix,
                note=f"aligned_delta_cycles={chosen_k}",
            )
            ref_epoch = cur.end_epoch if cur.end_epoch is not None else cur.start_epoch
            ref_mod = (
                cur.end_slot_in_cycle
                if cur.end_slot_in_cycle is not None
                else cur.start_slot_in_cycle
            )
            ref_total_cycle = start_cycle + cur.end_cycle_offset
        elif len(valid_ks) > 1:
            results_map[cur.file_id] = ShardAlignmentResult(
                file_id=cur.file_id,
                align_status="ambiguous",
                cycle_offset=0,
                domain_prefix=f"dom_s{shard_idx}",
                note=f"multiple_cycle_candidates={valid_ks}",
            )
        else:
            results_map[cur.file_id] = ShardAlignmentResult(
                file_id=cur.file_id,
                align_status="conflict",
                cycle_offset=0,
                domain_prefix=f"dom_s{shard_idx}",
                note=f"no_integer_cycle_within_{tol_sec}s_for_dt={dt:.2f}s",
            )

    for a in anchors:
        results.append(results_map[a.file_id])
    return results


def assign_segment_ids(
    domain_ids: Sequence[str],
    cell_keys: Sequence[str],
    crntis: Sequence[int | None],
    radio_slots: Sequence[int | None],
    file_row_ids: Sequence[int],
    max_gap_slots: int = 360_000,
) -> list[str | None]:
    """在同 (domain_id, cell_key, crnti) 内按时间排序，超过 max_gap_slots（默认 3 分钟）切分新连接段。"""
    n = len(file_row_ids)
    seg_ids: list[str | None] = [None] * n

    grouped: dict[tuple[str, str, int], list[int]] = {}
    for i in range(n):
        rnti = crntis[i]
        rslot = radio_slots[i]
        if rnti is None or rslot is None:
            continue
        key = (domain_ids[i], cell_keys[i], int(rnti))
        grouped.setdefault(key, []).append(i)

    for (dom, cell_key, rnti), row_idxs in grouped.items():
        row_idxs.sort(key=lambda idx: (radio_slots[idx] or 0, file_row_ids[idx]))
        seg_seq = 1
        prev_slot: int | None = None
        for idx in row_idxs:
            cur_slot = int(radio_slots[idx])  # type: ignore[arg-type]
            if prev_slot is not None and max_gap_slots > 0 and (cur_slot - prev_slot) > max_gap_slots:
                seg_seq += 1
            seg_ids[idx] = f"seg_{dom}_{cell_key}_{rnti}_{seg_seq:02d}"
            prev_slot = cur_slot

    return seg_ids
