"""Conservative source-contiguous segments and raw-value waveform features."""

import itertools
import math
from collections import defaultdict

from srs_agent.analysis.common import finite, mean, quantile, usable


def split_series(rows, max_gap_slots=1):
    groups = defaultdict(list)
    for row in rows:
        groups[(row["file_id"], row["_domain"], row["_cell"], row["_crnti"])].append(row)
    segments = []
    for key, records in sorted(groups.items()):
        previous, current = None, None
        for row in sorted(records, key=lambda r: r["_row_id"]):
            if not usable(row) or row["_slot"] is None:
                previous, current = None, None
                continue
            connected = (
                previous is not None
                and not row["flow_affected"]
                and not previous["flow_affected"]
                and row["_row_id"] == previous["_row_id"] + 1
                and 0 < row["_slot"] - previous["_slot"] <= max_gap_slots
            )
            if not connected:
                current = {
                    "file_id": key[0],
                    "domain_id": key[1],
                    "cell": key[2],
                    "crnti": key[3],
                    "rows": [],
                }
                segments.append(current)
            current["rows"].append(row)
            previous = row
    return segments


def features(rows, threshold):
    values = [r["number"] for r in rows]
    ordered = sorted(values)
    level = mean(values)
    differences = [finite(b - a) for a, b in itertools.pairwise(values)]
    differences = [d for d in differences if d is not None]
    slots = [r["_slot"] for r in rows]
    center = mean(slots)
    scale = max((abs(v) for v in values), default=0) or 1
    normalized = [v / scale for v in values]
    normalized_mean = mean(normalized)
    variance = math.fsum((slot - center) ** 2 for slot in slots)
    slope = (
        finite(
            math.fsum((slot - center) * (v - normalized_mean) for slot, v in zip(slots, normalized))
            / variance
            * scale
        )
        if variance
        else None
    )
    p25, p75 = quantile(ordered, 0.25), quantile(ordered, 0.75)
    return {
        "count": len(values),
        "level": {"mean": level, "median": quantile(ordered, 0.5)},
        "tails": {
            "p05": quantile(ordered, 0.05),
            "p95": quantile(ordered, 0.95),
            "p99": quantile(ordered, 0.99),
        },
        "trend": {"slope_per_slot": slope},
        "oscillation": {
            "mean_absolute_step": mean([abs(d) for d in differences]),
            "jump_fraction": sum(abs(d) >= threshold for d in differences) / len(differences)
            if differences
            else None,
            "direction_reversals": sum(a * b < 0 for a, b in itertools.pairwise(differences)),
        },
        "spread": {"iqr": finite(p75 - p25)},
        "continuity": {
            "start_slot": slots[0],
            "end_slot": slots[-1] + 1,
            "max_observed_gap_slots": max((b - a for a, b in itertools.pairwise(slots)), default=0),
        },
        "numeric_step_overflow_count": len(values) - 1 - len(differences),
    }
