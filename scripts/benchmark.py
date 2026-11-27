"""Reproducible synthetic scale checks; outputs stay outside version control.

Run: python scripts/benchmark.py --output workspace_storage/benchmark-01
The output directory must not exist. No production data or model API is used.
"""

import argparse
import json
import math
import platform
import statistics
import subprocess
import sys
import time
from pathlib import Path

import psutil


def write_fixture(path, *, columns=7, rows=None, minimum_bytes=0):
    head = ["uwTtiCnt1", "logicCellId", "crnti", "frmNum", "subFrmNum", "slotId", "metric"]
    head += [f"extra_{i}" for i in range(columns - 7)]
    tail = "," + ",".join(["123456"] * min(104, columns - 7) + [""] * max(0, columns - 111))
    if columns == 7:
        tail = ""
    size, index = 0, 0
    with path.open("w", encoding="utf-8", newline="") as stream:
        line = ",".join(head) + "\n"
        stream.write(line)
        size += len(line)
        while index < (rows or 0) or size < minimum_bytes:
            slot = index % 20480
            value = round(20 * math.sin(index / 57) + index % 11, 4)
            line = f"{index},1,9001,{slot // 20},{slot % 20 // 2},{slot % 2},{value}{tail}\n"
            stream.write(line)
            size += len(line)
            index += 1
    return {"bytes": path.stat().st_size, "rows": index, "columns": columns}


def worker(mode, root):
    from srs_agent.data.query import explain_record
    from srs_agent.data.workspace import Workspace
    from srs_agent.reporting.chart_html import build_chart
    from srs_agent.schemas import QueryScope, Run

    workspace = Workspace(root / "store")
    started = time.perf_counter()
    if mode in ("wide", "points"):
        result = workspace.ingest(root / f"{mode}.csv", Run(run_id=mode, experiment_id="synthetic"))
        result = result.model_dump()
    elif mode == "chart":
        result = build_chart(workspace, QueryScope(run_id="points", metric="metric"))
        result["html_bytes"] = Path(result["html_path"]).stat().st_size
    else:
        result = {}
        for run in ("wide", "points"):
            _, _, manifest = workspace.sources(run)[0]
            count = manifest.profile.record_count
            timings = []
            # Includes integrity verification and source decoding; same Python process.
            for i in range(21):
                row = 1 + (count - 1) * ((i * 8) % 21) // 20
                tick = time.perf_counter()
                answer = explain_record(workspace, run, f"{manifest.file_id}:{row}")
                assert answer["coordinates"]["file_row_id"] == row
                timings.append((time.perf_counter() - tick) * 1000)
            warm = sorted(timings[1:])
            result[run] = {
                "first_call_ms": timings[0],
                "warm_calls": len(warm),
                "warm_median_ms": statistics.median(warm),
                "warm_p95_ms": warm[math.ceil(0.95 * len(warm)) - 1],
                "samples_ms": timings,
            }
            tick = time.perf_counter()
            cli = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "srs_agent",
                    "explain",
                    "--workspace",
                    str(workspace.root),
                    "--run",
                    run,
                    "--record-id",
                    f"{manifest.file_id}:{count}",
                ],
                capture_output=True,
                check=True,
            )
            result[run]["fresh_cli_last_record_ms"] = (time.perf_counter() - tick) * 1000
            assert json.loads(cli.stdout)["coordinates"]["file_row_id"] == count
    result["operation_seconds"] = time.perf_counter() - started
    (root / f"{mode}-result.json").write_text(json.dumps(result, indent=2), encoding="utf-8")


def measured(mode, root):
    started = time.perf_counter()
    with (root / f"{mode}.log").open("w", encoding="utf-8") as log:
        child = subprocess.Popen(
            [sys.executable, __file__, "--worker", mode, "--output", str(root)],
            stdout=log,
            stderr=log,
        )
        process, peak = psutil.Process(child.pid), 0
        while child.poll() is None:
            try:
                peak = max(
                    peak,
                    sum(
                        p.memory_info().rss
                        for p in [process, *process.children(recursive=True)]
                        if p.is_running()
                    ),
                )
            except psutil.Error:
                pass
            time.sleep(0.05)
        if child.returncode:
            raise RuntimeError(f"{mode} failed; see {root / (mode + '.log')}")
    result = json.loads((root / f"{mode}-result.json").read_text(encoding="utf-8"))
    result.update(process_wall_seconds=time.perf_counter() - started, sampled_peak_rss_bytes=peak)
    print(
        f"{mode}: {result['operation_seconds']:.3f}s; sampled peak RSS {peak / 1024**2:.1f} MiB",
        flush=True,
    )
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--worker", choices=["wide", "points", "chart", "lookup"])
    args = parser.parse_args()
    root = args.output.resolve()
    if args.worker:
        worker(args.worker, root)
        return
    root.mkdir(parents=True, exist_ok=False)
    result = {
        "environment": {
            "platform": platform.platform(),
            "cpu": platform.processor(),
            "logical_cpus": psutil.cpu_count(),
            "physical_cpus": psutil.cpu_count(logical=False),
            "ram_bytes": psutil.virtual_memory().total,
            "python": sys.version,
            "memory_measurement": "process-tree RSS sampled every 50 ms; not instantaneous peak",
            "cache": "OS cache not flushed; synthetic fixtures freshly written; lookups in one process",
        }
    }
    result["fixtures"] = {
        "wide": write_fixture(root / "wide.csv", columns=4186, minimum_bytes=200_000_000),
        "points": write_fixture(root / "points.csv", rows=100_000),
    }
    for mode in ("wide", "points", "chart", "lookup"):
        result[mode] = measured(mode, root)
        (root / "results.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(root / "results.json")


if __name__ == "__main__":
    main()
