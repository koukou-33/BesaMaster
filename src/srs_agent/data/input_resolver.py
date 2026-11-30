r"""单/多文件路径与文件夹混合输入解析器（input_resolver.py，v4.7 规范）。

职责：
1. 混合接收显式文件路径（不限制文件名格式，方便调试自定义命名 CSV）与文件夹路径；
2. 文件夹扫描默认递归，按 source_type 专属正则（如 l1_srs 匹配 ^NR_SRS(?:\(\d+\))?.*\.csv$）筛选目标文件，
   自动跳过 *_temp.csv / *.tmp / *.bak / SYS_INFO*.csv / 隐藏临时文件，亦支持自定义 glob_pattern 覆盖；
3. 计算流式 SHA-256 对重复指定（如同时传入目录和目录内单文件）执行幂等去重，保留全部来源路径；
4. 将不存在路径、0 字节空文件或不可读文件登记为独立失败项而不中断其余健康文件的解析，支撑轮次 PARTIAL_READY。
"""

from __future__ import annotations

import fnmatch
import hashlib
import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

DEFAULT_DIR_REGEX_BY_SOURCE: dict[str, re.Pattern[str]] = {
    "l1_srs": re.compile(r"^NR_SRS(?:\(\d+\))?.*\.csv$", re.IGNORECASE),
    "l2_537": re.compile(r"^(?:L2_)?537.*\.csv$", re.IGNORECASE),
}

TEMP_OR_NOISE_SUFFIXES = (
    "_temp.csv",
    ".tmp",
    ".bak",
    ".part",
    ".crdownload",
    ".swp",
)

NOISE_PREFIXES = (
    "~",
    ".",
    "sys_info",
)


@dataclass
class ResolvedInputFile:
    """经路径展开与内容 SHA-256 幂等去重后的待导入文件实体。"""

    canonical_path: Path
    sha256: str
    byte_size: int
    original_name: str
    matched_via: Literal["explicit_file", "directory_scan"]
    source_aliases: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class FailedInputItem:
    """单个解析或预检失败的输入项（隔离错误，不拖垮同批次其余健康文件）。"""

    input_path: str
    reason: str


@dataclass
class InputResolutionReport:
    """混合路径解析总报告。"""

    input_paths: list[str]
    resolved_files: list[ResolvedInputFile] = field(default_factory=list)
    deduplicated_paths: list[tuple[str, str]] = field(default_factory=list)
    ignored_dir_files: list[str] = field(default_factory=list)
    failed_inputs: list[FailedInputItem] = field(default_factory=list)


def _compute_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(65536):
            h.update(chunk)
    return h.hexdigest()


def _is_ignored_dir_entry(filename: str, explicit_glob: str | None) -> bool:
    low = filename.lower()
    if any(low.endswith(suf) for suf in TEMP_OR_NOISE_SUFFIXES):
        return True
    if explicit_glob is None and any(low.startswith(pref) for pref in NOISE_PREFIXES):
        return True
    return low.startswith((".", "~$"))


def _matches_directory_rule(
    filename: str,
    source_type: str,
    glob_pattern: str | None,
) -> bool:
    if _is_ignored_dir_entry(filename, explicit_glob=glob_pattern):
        return False
    if glob_pattern:
        return fnmatch.fnmatch(filename.lower(), glob_pattern.lower())
    pattern = DEFAULT_DIR_REGEX_BY_SOURCE.get(source_type.lower())
    if pattern is not None:
        return bool(pattern.match(filename))
    return filename.lower().endswith(".csv")


def resolve_input_paths(
    input_paths: Sequence[str | Path],
    source_type: str = "l1_srs",
    recursive: bool = True,
    glob_pattern: str | None = None,
) -> InputResolutionReport:
    """解析单/多文件与文件夹混合路径列表，返回去重后的健康文件清单与隔离失败清单。"""
    normalized_inputs = [str(p) for p in input_paths]
    report = InputResolutionReport(input_paths=normalized_inputs)

    candidates: list[tuple[Path, str, Literal["explicit_file", "directory_scan"]]] = []

    for raw_in in input_paths:
        raw_str = str(raw_in).strip()
        if not raw_str:
            continue
        p = Path(raw_str).expanduser()
        if not p.exists():
            report.failed_inputs.append(
                FailedInputItem(input_path=raw_str, reason="Path does not exist.")
            )
            continue

        resolved_p = p.resolve()
        if resolved_p.is_file():
            # 显式指定的文件不限制文件名格式
            candidates.append((resolved_p, raw_str, "explicit_file"))
        elif resolved_p.is_dir():
            iterator = resolved_p.rglob("*") if recursive else resolved_p.glob("*")
            dir_matched_any = False
            for entry in sorted(iterator, key=lambda x: str(x).lower()):
                if not entry.is_file():
                    continue
                if _matches_directory_rule(entry.name, source_type=source_type, glob_pattern=glob_pattern):
                    candidates.append((entry.resolve(), str(entry), "directory_scan"))
                    dir_matched_any = True
                else:
                    report.ignored_dir_files.append(str(entry))
            if not dir_matched_any:
                report.failed_inputs.append(
                    FailedInputItem(
                        input_path=raw_str,
                        reason=f"Directory contains zero matching '{source_type}' CSV files.",
                    )
                )
        else:
            report.failed_inputs.append(
                FailedInputItem(input_path=raw_str, reason="Unsupported filesystem entry.")
            )

    by_sha: dict[str, ResolvedInputFile] = {}
    for cpath, alias_str, match_kind in candidates:
        try:
            bsize = cpath.stat().st_size
            if bsize == 0:
                report.failed_inputs.append(
                    FailedInputItem(input_path=str(cpath), reason="File is empty (0 bytes).")
                )
                continue
            digest = _compute_sha256(cpath)
        except OSError as exc:
            report.failed_inputs.append(
                FailedInputItem(input_path=str(cpath), reason=f"OS read error: {exc}")
            )
            continue

        if digest in by_sha:
            existing = by_sha[digest]
            if alias_str not in existing.source_aliases:
                existing.source_aliases.append(alias_str)
            report.deduplicated_paths.append((str(cpath), str(existing.canonical_path)))
        else:
            item = ResolvedInputFile(
                canonical_path=cpath,
                sha256=digest,
                byte_size=bsize,
                original_name=cpath.name,
                matched_via=match_kind,
                source_aliases=[alias_str],
            )
            by_sha[digest] = item
            report.resolved_files.append(item)

    return report
