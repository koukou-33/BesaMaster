"""Window-mean step candidates and isolated spike candidates; no significance claims."""

import math

from srs_agent.analysis.common import finite, mean, metric_rows, numeric_summary
from srs_agent.analysis.waveform import features, split_series
from srs_agent.data.query import FLOW_POLICY
from srs_agent.data.workspace import WorkspaceError


def detect_changes(workspace, scope, *, window=5, min_delta=1.0, max_gap_slots=1, max_events=100):
    if (
        not 2 <= window <= 1000
        or not 1 <= max_gap_slots <= 20480
        or not 1 <= max_events <= 1000
        or not math.isfinite(min_delta)
        or min_delta <= 0
    ):
        raise WorkspaceError(
            "Require window 2..1000, positive finite delta, gap 1..20480, events 1..1000"
        )
    rows, sources = metric_rows(workspace, scope)
    segments = split_series(rows, max_gap_slots)
    if len(segments) > 2000:
        raise WorkspaceError("More than 2000 disconnected series; narrow entity/time scope")
    summaries, candidates = [], []
    for index, segment in enumerate(segments):
        records = segment["rows"]
        identity = {k: v for k, v in segment.items() if k != "rows"}
        summaries.append(
            {
                "segment_index": index,
                **identity,
                "features": features(records, min_delta),
                "first_record_id": records[0]["_record_id"],
                "last_record_id": records[-1]["_record_id"],
            }
        )
        values = [r["number"] for r in records]
        steps = []
        for i in range(window, len(values) - window + 1):
            before, after = mean(values[i - window : i]), mean(values[i : i + window])
            delta = finite(after - before)
            if delta is not None and abs(delta) >= min_delta:
                steps.append((abs(delta), i, delta, before, after))
        suppressed = bytearray(len(values))
        for score, i, delta, before, after in sorted(steps, key=lambda s: (-s[0], s[1])):
            if suppressed[i]:
                continue
            left, right = max(0, i - window + 1), min(len(values), i + window)
            suppressed[left:right] = b"\x01" * (right - left)
            candidates.append(
                {
                    "kind": "WINDOW_MEAN_SHIFT",
                    "segment_index": index,
                    **identity,
                    "slot": records[i]["_slot"],
                    "record_id": records[i]["_record_id"],
                    "before_mean": before,
                    "after_mean": after,
                    "delta": delta,
                    "score": score,
                    "context_record_ids": [
                        records[i - window]["_record_id"],
                        records[i - 1]["_record_id"],
                        records[i + window - 1]["_record_id"],
                    ],
                }
            )
        for i in range(1, len(values) - 1):
            baseline = mean([values[i - 1], values[i + 1]])
            delta = finite(values[i] - baseline)
            if (
                delta is not None
                and abs(delta) >= min_delta
                and abs(values[i - 1] - values[i + 1]) <= min_delta / 2
                and (values[i] - values[i - 1]) * (values[i] - values[i + 1]) > 0
            ):
                candidates.append(
                    {
                        "kind": "ISOLATED_SPIKE",
                        "segment_index": index,
                        **identity,
                        "slot": records[i]["_slot"],
                        "record_id": records[i]["_record_id"],
                        "delta": delta,
                        "score": abs(delta),
                        "context_record_ids": [
                            records[i - 1]["_record_id"],
                            records[i + 1]["_record_id"],
                        ],
                    }
                )
    events = sorted(candidates, key=lambda c: (-c["score"], c["record_id"], c["kind"]))[:max_events]
    return workspace.save_artifact(
        {
            "tool_version": "changes.v1",
            "evidence_kind": "changepoint_scan",
            "scope": scope.model_dump(),
            "parameters": {
                "window_records": window,
                "min_delta_raw": min_delta,
                "max_gap_slots": max_gap_slots,
                "max_events": max_events,
            },
            "statistics": numeric_summary(rows),
            "segments": summaries,
            "events": events,
            "candidate_count": len(candidates),
            "events_truncated": len(candidates) > max_events,
            "sources": sources,
            "unit": "UNCONFIRMED_RAW_VALUE",
            "flow_policy": FLOW_POLICY,
            "interpretation": "DESCRIPTIVE_CANDIDATES",
            "limitations": [
                "Threshold is an explicit raw-value engineering parameter, not a physical limit or statistical significance level",
                "Window sizes count records; slope uses actual local slot spacing; different domains are not aligned",
                "Invalid metrics, duplicate/backward slots, source-row gaps and flow influence break segments",
                "Window mean shifts can include ramps or spikes; event labels are candidate shapes, not root causes",
                "Insufficient contiguous data produces no candidates, not evidence of stability",
            ],
        }
    )
