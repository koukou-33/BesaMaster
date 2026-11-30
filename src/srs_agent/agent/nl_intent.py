"""自然语言意图解析与路径自动挂载模块（nl_intent.py）：
1. 从中英混排自然语言问句中精准提取本地文件/目录路径（兼容无空格粘连中文助词，如 '我在D:/Tmp下放置了一份数据'）；
2. 识别 UDT（单用户定点/拉远测试）及跨 C-RNTI 重接时序拼接意图；
3. 按路径内容幂等生成或复用 Workspace Run，实现免手动 ingest 的对话即分析体验。
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, field
from pathlib import Path

from srs_agent.data.etl_srs import BatchIngestResult, ingest_srs_inputs
from srs_agent.data.input_resolver import resolve_input_paths
from srs_agent.data.workspace import Workspace, make_run_mount
from srs_agent.schemas import RunMount

# 匹配引号包裹路径或 Windows 盘符开头路径（如 D:/Tmp 或 E:\Project\data\NR_SRS.csv）
QUOTED_PATH_RE = re.compile(r"""["'“”‘’]([A-Za-z]:[\\/][^"'“”‘’\r\n]+|\.{1,2}[\\/][^"'“”‘’\r\n]+)["'“”‘’]""")
DRIVE_SPAN_RE = re.compile(r"""(?<![A-Za-z0-9_])([A-Za-z]:[\\/][^\s"'“”‘’，。；！？,;!?\r\n<>|*]+)""")
CJK_GLUE_PARTICLES = ("下", "里", "内", "中", "上", "处", "的", "有", "放")

UDT_SINGLE_UE_PATTERNS = (
    re.compile(r"\budt\b", re.IGNORECASE),
    re.compile(r"(?:一个|同一|同一个|单个|单)\s*(?:用户|终端|ue|手机)", re.IGNORECASE),
    re.compile(r"(?:不同|多个|变化).*?c?rnti.*?(?:重接|切换|拼接|同一)", re.IGNORECASE),
    re.compile(r"(?:重接|跨\s*c?rnti).*?(?:拼接|合并|连续)", re.IGNORECASE),
)


@dataclass
class AutoMountOutcome:
    """自然语言路径提取与自动挂载结果。"""

    detected_paths: list[str] = field(default_factory=list)
    missing_paths: list[str] = field(default_factory=list)
    runs: list[RunMount] = field(default_factory=list)
    reused_existing_run: bool = False
    ingest_batch: BatchIngestResult | None = None


def _resolve_glued_candidate(raw_cand: str) -> tuple[Path | None, str | None]:
    """剥离紧贴在路径末尾的中文方位/结构助词（例如 'D:/Tmp下放置了一份数据' -> 'D:/Tmp'）。
    返回 (真实存在的 Path, 未找到时最合理的候选路径字符串)。
    """
    cleaned = raw_cand.strip().rstrip(".,;:)]}，。；：）】")
    if not cleaned:
        return None, None

    # 1. 原样已存在（含中文目录名且以空格结束的场景）
    direct = Path(cleaned)
    if direct.exists():
        return direct.resolve(), None

    # 2. 若包含 .csv 后缀，截断到 .csv 结束位置优先尝试
    low = cleaned.lower()
    csv_pos = low.find(".csv")
    if csv_pos != -1:
        csv_cand = cleaned[: csv_pos + 4]
        p_csv = Path(csv_cand)
        if p_csv.exists():
            return p_csv.resolve(), None

    # 3. 逐步在中文助词（下/里/中/内/的...）切分点从左到右/从长到短尝试存在性探测
    cut_positions: list[int] = []
    for idx in range(3, len(cleaned)):
        ch = cleaned[idx]
        if ch in CJK_GLUE_PARTICLES or ("\u4e00" <= ch <= "\u9fff" and cleaned[idx - 1].isascii()):
            cut_positions.append(idx)

    # 优先匹配最长真实存在的路径（兼顾路径自身含中文文件夹名的情况，如 D:/外场数据/单用户测试下...）
    for pos in reversed(cut_positions):
        sub = cleaned[:pos].rstrip("\\/")
        if len(sub) >= 3 and not sub.endswith(":"):
            p_sub = Path(sub)
            if p_sub.exists():
                return p_sub.resolve(), None

    # 4. 若磁盘上暂不存在（比如用户手误写错目录名），取首个 ASCII->中文粘连边界作为报错提示路径
    for pos in cut_positions:
        sub = cleaned[:pos].rstrip("\\/")
        if len(sub) >= 3 and not sub.endswith(":"):
            return None, sub

    return None, cleaned


def extract_paths_from_text(text: str) -> tuple[list[Path], list[str]]:
    """从自然语言输入中提取已存在的本地路径列表与疑似不存在的路径列表。"""
    found: list[Path] = []
    missing: list[str] = []
    seen_resolved: set[str] = set()
    occupied_spans: list[tuple[int, int]] = []

    for m in QUOTED_PATH_RE.finditer(text):
        occupied_spans.append(m.span())
        cand = m.group(1).strip()
        p = Path(cand)
        if p.exists():
            rp = p.resolve()
            key = str(rp).lower()
            if key not in seen_resolved:
                seen_resolved.add(key)
                found.append(rp)
        else:
            missing.append(cand)

    for m in DRIVE_SPAN_RE.finditer(text):
        s, e = m.span(1)
        if any(os <= s and e <= oe for os, oe in occupied_spans):
            continue
        p_ok, p_miss = _resolve_glued_candidate(m.group(1))
        if p_ok is not None:
            key = str(p_ok).lower()
            if key not in seen_resolved:
                seen_resolved.add(key)
                found.append(p_ok)
        elif p_miss:
            missing.append(p_miss)

    return found, missing


def infer_udt_stitching_intent(text: str) -> bool:
    """判断自然语言提问是否表达了 UDT 单用户测试（跨 C-RNTI 重接拼接）语义。"""
    for pat in UDT_SINGLE_UE_PATTERNS:
        if pat.search(text):
            return True
    return False


def auto_mount_paths_from_prompt(
    question: str,
    workspace: Workspace,
    explicit_paths: list[Path] | None = None,
) -> AutoMountOutcome:
    """从自然语言或显式路径自动解析、幂等复用或流式导入数据轮次。"""
    if explicit_paths:
        valid_paths = [p.resolve() for p in explicit_paths if p.exists()]
        missing_paths = [str(p) for p in explicit_paths if not p.exists()]
    else:
        valid_paths, missing_paths = extract_paths_from_text(question)

    outcome = AutoMountOutcome(
        detected_paths=[str(p) for p in valid_paths],
        missing_paths=missing_paths,
    )
    if not valid_paths:
        return outcome

    # 预解析目录/文件 SHA-256 指纹以生成稳定的确定性 run_id，重复提问同一目录秒级复用已落盘 Parquet！
    res_preview = resolve_input_paths(valid_paths, source_type="l1_srs", recursive=True)
    if res_preview.resolved_files:
        sig_src = "|".join(sorted(f.sha256 for f in res_preview.resolved_files))
    else:
        sig_src = "|".join(sorted(str(p).lower() for p in valid_paths))
    short_hash = hashlib.sha256(sig_src.encode("utf-8")).hexdigest()[:8]
    stem_slug = re.sub(r"[^A-Za-z0-9_]+", "_", valid_paths[0].stem or "data").strip("_").lower()[:16]
    run_id = f"auto_{stem_slug or 'srs'}_{short_hash}"

    existing_runs = workspace.list_runs([run_id])
    existing_files = workspace.list_source_files([run_id], source_type="L1_SRS")
    if existing_runs and existing_files and existing_runs[0].status in ("READY", "PARTIAL_READY"):
        outcome.runs = existing_runs
        outcome.reused_existing_run = True
        return outcome

    mount = make_run_mount(
        run_id=run_id,
        experiment_id="interactive_chat",
        arm="SINGLE",
        repetition=1,
        scenario="udt_single_ue" if infer_udt_stitching_intent(question) else "interactive",
        input_paths=[str(p) for p in valid_paths],
    )
    batch = ingest_srs_inputs(
        input_paths=valid_paths,
        run_mount=mount,
        workspace=workspace,
        recursive=True,
    )
    outcome.ingest_batch = batch
    outcome.runs = workspace.list_runs([run_id])
    return outcome
