"""Phase 1 规模与延迟基准验收测试：
1. >= 200 MB（4,186 列）CSV 流式导入无 OOM；
2. 100,000 个原始点独立 WebGL Scattergl HTML 导出；
3. 随机 20 次单点 explain_result 回查 P95 延迟 < 100ms。
"""

from __future__ import annotations

import time
from pathlib import Path

import numpy as np
import pytest

from srs_agent.data.etl_srs import ingest_srs_csv
from srs_agent.data.workspace import Workspace, encode_record_id, make_run_mount
from srs_agent.tools import detect_change_points, explain_result


def _generate_large_4186_csv(
    csv_path: Path,
    headers: list[str],
    num_rows: int,
) -> int:
    """高速流式写出 >200MB 的 4,186 列合成 NR_SRS CSV（保持恒定极小内存占用）。"""
    n_cols = len(headers)
    # 预先构造每行固定的尾部全空逗号串，单行约 4,300~4,500 字节，50,000 行约 215 MB
    # 前 112 列填入真实结构化字段，112..4185 保持未启用空列以模拟典型外场采集宽表
    trailing_commas = "," * (n_cols - 112) + "\n"

    csv_path.parent.mkdir(parents=True, exist_ok=True)
    with csv_path.open("w", encoding="utf-8-sig", buffering=4 * 1024 * 1024) as fh:
        fh.write(",".join(headers) + "\n")
        base_prefix = ["0"] * 112
        base_prefix[0] = "74404564"
        base_prefix[1] = "0xabab2112"
        base_prefix[2] = "280"
        base_prefix[4] = "2026/10/11"
        base_prefix[6] = "1"
        base_prefix[7] = "101"
        base_prefix[16] = "1"
        base_prefix[23] = "0"
        base_prefix[24] = "12"
        base_prefix[27] = "4"
        base_prefix[40] = "2"
        base_prefix[98] = "-95"
        base_prefix[99] = "-94"
        base_prefix[100] = "-93"
        base_prefix[101] = "-92"
        base_prefix[106] = "800"

        for r in range(num_rows):
            row = base_prefix.copy()
            row[3] = str(100_000 + (r // 2))  # uwTtiCnt1
            sec_total = r // 2000
            hh = 10 + (sec_total // 3600)
            mm = (sec_total % 3600) // 60
            ss = sec_total % 60
            row[5] = f"{hh:02d}:{mm:02d}:{ss:02d}"
            slot_global = r
            slot_in_cyc = slot_global % 20480
            frm = slot_in_cyc // 20
            rem = slot_in_cyc % 20
            row[9] = str(frm)
            row[10] = str(rem // 2)
            row[11] = str(rem % 2)
            row[14] = str(5001 + (r % 4))     # 4 个并发 UE
            row[41] = str(r % 2)              # 2 个轮发 resourceId
            row[107] = str(16 + (r % 5))      # taValue
            row[108] = f"{12.0 + (r % 7) * 0.5:.1f}"   # preSinr
            row[109] = f"{-90.0 - (r % 2) * 3.0:.1f}"  # usrRsrp
            row[110] = f"{-108.0 + (r % 3) * 0.5:.1f}" # srsUeNiDb
            fh.write(",".join(row) + trailing_commas)

    return csv_path.stat().st_size


@pytest.mark.benchmark
def test_200mb_ingest_100k_webgl_chart_and_sub100ms_lookup(
    tmp_path: Path,
    temp_workspace: Workspace,
    real_4186_headers: list[str],
) -> None:
    # 50,000 行 * ~4,320 bytes/row ≈ 216 MB (> 200 MB 硬指标)
    csv_1 = tmp_path / "synthetic_216mb_part1.csv"
    size_bytes = _generate_large_4186_csv(csv_1, real_4186_headers, num_rows=50_000)
    size_mb = size_bytes / (1024 * 1024)
    assert size_mb >= 200.0, f"Expected >=200MB synthetic CSV, got {size_mb:.2f}MB"

    # 第二份 50,000 行分片挂载至另一 run，合并导出 100,000 点全量 Scattergl HTML
    csv_2 = tmp_path / "synthetic_216mb_part2.csv"
    _generate_large_4186_csv(csv_2, real_4186_headers, num_rows=50_000)
    # 微调首行以拥有独立 sha256 并测试 10 万点渲染（或直接生成一个 100,000 行单文件）
    csv_100k = tmp_path / "synthetic_100k_points.csv"
    size_100k_bytes = _generate_large_4186_csv(csv_100k, real_4186_headers, num_rows=100_000)
    assert size_100k_bytes / (1024 * 1024) >= 400.0

    # 删除临时分片释放磁盘空间，直接在单份 100,000 行 (>400MB，远超 200MB 门槛) 上做全套极限验收！
    csv_1.unlink(missing_ok=True)
    csv_2.unlink(missing_ok=True)

    mount = make_run_mount("bench_100k", "exp_bench")
    t_ing0 = time.perf_counter()
    ing = ingest_srs_csv(csv_100k, mount, temp_workspace)
    ingest_sec = time.perf_counter() - t_ing0
    assert ing.total_rows == 100_000
    assert ing.valid_rows == 100_000

    # 验收 100,000 点不降采样 WebGL HTML 图表生成
    t_chart0 = time.perf_counter()
    cp_art = detect_change_points(temp_workspace, run_id="bench_100k", metric="usrRsrp")
    chart_sec = time.perf_counter() - t_chart0
    assert cp_art.row_count == 100_000
    assert cp_art.chart_html_path is not None and Path(cp_art.chart_html_path).exists()
    html_size_mb = Path(cp_art.chart_html_path).stat().st_size / (1024 * 1024)
    pq_size_mb = Path(ing.main_parquet_path).stat().st_size / (1024 * 1024)

    # 预热一次再随机抽样 20 个不同位置的 record_id 验证单点回查 P95 < 100ms
    _ = explain_result(temp_workspace, record_id=encode_record_id(1, 500))

    rng = np.random.default_rng(42)
    sample_rows = rng.integers(low=1, high=100_000, size=20)
    latencies_ms: list[float] = []
    for r_id in sample_rows:
        rec_id = encode_record_id(1, int(r_id))
        res = explain_result(temp_workspace, record_id=rec_id, context_rows=3)
        assert res["items"][0]["file_row_id"] == int(r_id)
        latencies_ms.append(float(res["elapsed_ms"]))

    p50_ms = float(np.percentile(latencies_ms, 50))
    p95_ms = float(np.percentile(latencies_ms, 95))
    max_ms = float(np.max(latencies_ms))
    print(
        f"\n[BENCHMARK] csv_mb={size_100k_bytes / (1024 * 1024):.1f}MB | "
        f"ingest={ingest_sec:.2f}s | main_parquet={pq_size_mb:.2f}MB | "
        f"100k_chart={chart_sec:.2f}s ({html_size_mb:.2f}MB) | "
        f"explain_p50={p50_ms:.2f}ms | explain_p95={p95_ms:.2f}ms | max={max_ms:.2f}ms"
    )
    assert p95_ms < 100.0, f"Expected P95 explain_result latency < 100ms, got {p95_ms:.2f}ms"
    csv_100k.unlink(missing_ok=True)
