"""Descriptive A/B comparisons with common-support and repetition audits."""

import math
from collections import Counter, defaultdict

from srs_agent.analysis.common import (
    MAX_RECORDS,
    finite,
    mean,
    metric_rows,
    numeric_summary,
    usable,
)
from srs_agent.data.query import FLOW_POLICY
from srs_agent.data.workspace import WorkspaceError
from srs_agent.schemas import QueryScope


def compare_runs(
    workspace,
    runs_a,
    runs_b,
    metric,
    *,
    cell=None,
    crnti=None,
    stratify_metric=None,
    bin_width=5.0,
    min_samples=5,
):
    if not runs_a or not runs_b or len(runs_a) + len(runs_b) > 20:
        raise WorkspaceError("Supply both A and B runs, at most 20 in total")
    if len(set(runs_a + runs_b)) != len(runs_a + runs_b):
        raise WorkspaceError("A/B run IDs must be distinct")
    if not math.isfinite(bin_width) or bin_width <= 0 or min_samples < 2:
        raise WorkspaceError("Bin width must be finite and positive; minimum samples >=2")
    metadata = [workspace.run_info(run) for run in runs_a + runs_b]
    if len({run.experiment_id for run in metadata}) != 1:
        raise WorkspaceError("A/B runs must belong to the same experiment")
    if any(run.arm != ("A" if run.run_id in runs_a else "B") for run in metadata):
        raise WorkspaceError("Run arm metadata must match the requested A/B side")
    if len({(run.arm, run.repetition) for run in metadata}) != len(metadata):
        raise WorkspaceError(
            "Repetition numbers must be unique within each arm; mount shards in one run"
        )
    by_arm, by_run, groups, provenance = (
        defaultdict(list),
        {},
        defaultdict(lambda: defaultdict(list)),
        [],
    )
    seen_files, remaining, strata_unknown = set(), MAX_RECORDS, Counter()
    for run in metadata:
        scope = QueryScope(run_id=run.run_id, metric=metric, cell=cell, crnti=crnti)
        rows, sources = metric_rows(workspace, scope, limit=remaining)
        ids = {source["file_id"] for source in sources}
        if ids & seen_files:
            raise WorkspaceError(
                "A source is mounted in multiple compared runs; observations would be duplicated"
            )
        seen_files.update(ids)
        remaining -= len(rows)
        strata = {}
        if stratify_metric:
            extra, _ = metric_rows(workspace, scope.model_copy(update={"metric": stratify_metric}))
            strata = {r["_record_id"]: r for r in extra}
        for row in rows:
            row["run_id"] = run.run_id
            bucket = None
            if stratify_metric:
                value = strata[row["_record_id"]]
                if usable(value) and math.isfinite(value["number"] / bin_width):
                    bucket = math.floor(value["number"] / bin_width)
                else:
                    strata_unknown[run.arm] += 1
            groups[(row["_cell"], bucket)][run.arm].append(row)
        by_arm[run.arm].extend(rows)
        by_run[run.run_id] = numeric_summary(rows)
        provenance.extend({"run_id": run.run_id, **source} for source in sources)
    sides = {arm: numeric_summary(by_arm[arm]) for arm in ("A", "B")}
    comparisons = []
    for (group_cell, bucket), data in sorted(groups.items(), key=lambda x: str(x[0])):
        a, b = (numeric_summary(data[arm]) for arm in ("A", "B"))
        supported = min(a["numeric_count"], b["numeric_count"]) >= min_samples and (
            not stratify_metric or bucket is not None
        )
        comparisons.append(
            {
                "cell": group_cell,
                "stratum_index": bucket,
                "A": a,
                "B": b,
                "common_support": supported,
                "mean_difference_b_minus_a": finite(b["mean"] - a["mean"])
                if a["mean"] is not None and b["mean"] is not None
                else None,
                "sample_record_ids": {
                    arm: [r["_record_id"] for r in data[arm] if usable(r)][:3] for arm in ("A", "B")
                },
            }
        )
    supported = [
        c for c in comparisons if c["common_support"] and c["mean_difference_b_minus_a"] is not None
    ]
    weight = sum(c["A"]["numeric_count"] + c["B"]["numeric_count"] for c in supported)
    adjusted = None
    if weight:
        adjusted = finite(
            math.fsum(
                c["mean_difference_b_minus_a"]
                * ((c["A"]["numeric_count"] + c["B"]["numeric_count"]) / weight)
                for c in supported
            )
        )
    means = {
        arm: mean(
            [
                by_run[run.run_id]["mean"]
                for run in metadata
                if run.arm == arm and by_run[run.run_id]["mean"] is not None
            ]
        )
        for arm in ("A", "B")
    }
    a, b = sides["A"]["mean"], sides["B"]["mean"]
    return workspace.save_artifact(
        {
            "tool_version": "compare.v1",
            "evidence_kind": "ab_descriptive_comparison",
            "grain": "record",
            "scope": {
                "runs_a": runs_a,
                "runs_b": runs_b,
                "metric": metric,
                "cell": cell,
                "crnti": crnti,
            },
            "parameters": {
                "stratify_metric": stratify_metric,
                "bin_width": bin_width,
                "min_samples": min_samples,
            },
            "flow_policy": FLOW_POLICY,
            "unit": "UNCONFIRMED_RAW_VALUE",
            "sources": provenance,
            "run_metadata": [run.model_dump() for run in metadata],
            "per_run": by_run,
            "arms": sides,
            "pooled_difference_b_minus_a": finite(b - a)
            if a is not None and b is not None
            else None,
            "equal_run_means": means,
            "common_support_difference_b_minus_a": adjusted,
            "common_support_weight": "pooled_numeric_record_counts",
            "common_support_group_count": len(supported),
            "groups": comparisons,
            "exploratory_ranking": sorted(
                [
                    {
                        "cell": c["cell"],
                        "stratum_index": c["stratum_index"],
                        "absolute_mean_difference": abs(c["mean_difference_b_minus_a"]),
                    }
                    for c in supported
                ],
                key=lambda c: -c["absolute_mean_difference"],
            ),
            "composition": {
                arm: {
                    "cells": dict(Counter(r["_cell"] for r in by_arm[arm])),
                    "unknown_stratum_count": strata_unknown[arm],
                }
                for arm in ("A", "B")
            },
            "interpretation": "DESCRIPTIVE_ONLY",
            "limitations": [
                "No randomization, independence, significance, confidence interval or causal claim is established",
                "Cell and optional raw-value strata do not control unmeasured confounding",
                "Pooled observations and equal-run means have different weights; repetitions are not assumed paired",
                "Sparse or unknown strata are excluded from common support, not from whole-arm summaries",
                "Ranking is exploratory absolute raw mean difference; no multiple-testing significance claim",
                "No unit conversion, physical power mean or automatic overlap-event deduplication",
            ],
        }
    )
