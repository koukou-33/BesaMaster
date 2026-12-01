# 01. 数据底座、极速 ETL 与存储管理详细设计

版本基线：v5.0（Layer 1 独立子域详设）  
适用范围：`src/srs_agent/data/`、`knowledge_assets/field_catalog/`  
核心交付界面：向上层工具链提供**不可变分源 Parquet（主表 + 长数组附表）+ DuckDB 只读安全视图 + SQLite 审计元数据**

## 1. 模块边界与性能目标

### 1.1 实测基准与性能目标

基于真实生产压测基准（34 个文件、6.4 GB、143.7 万行、约 3,907～4,186 列；共 45 条坏行且全部为尾部截断短行，10/34 文件完全干净）：

* **严禁纯 Python 逐行逐列单元格循环**（4.2 万行 × 4,000 列 ≈ 1.65 亿次迭代，单文件耗 5 分钟、34 文件需 3 小时）。
* **重构目标**：Python 仅处理第 1 行表头（循环约 4,000 次列），所有百万行数据扫描、短行补空、全空列裁剪、流控窗口与 Parquet 落盘全部下沉至 **C 级字节流预扫 + DuckDB C++ 向量化引擎 + 文件级多进程并发**，单文件实测已由 5 分钟压至 **~20～30 秒**（合并 Pass 2 单次读取消除第 3 遍 CSV 解析后进一步提速），34 文件（6.4 GB）多进程并发总耗时压缩至 **3～5 分钟内**。

### 1.2 上游输入与下游交付契约

* **上游输入**：`RunMount(run_id, experiment_id, arm, repetition, input_paths, source_types)` + 分源字段字典 `knowledge_assets/field_catalog/{source_type}/vN.yaml`。
* **下游交付**：
  1. SQLite 元数据表：`runs`、`source_files`（含 `column_profile_json`、短行/拒收审计、对齐状态）；
  2. 分源有序 Parquet：`{stem}_main.parquet`、`{stem}_arrays.parquet`（按需）、`coverage_windows.parquet`；
  3. DuckDB 动态只读视图：`v_l1_srs_valid`、`v_audit_rows`（通过 `union_by_name=true` 自动对齐多文件/A-B 轮次列差异）。

## 2. 混合输入路径解析与去重（`input_resolver.py`）

1. **混合路径支持**：统一接收 `input_paths: list[str]`，允许同时传入单个/多个文件路径和文件夹路径。
   * **显式文件路径**：直接纳入，不限制文件名格式。
   * **文件夹路径**：默认递归扫描，按数据源规则过滤（`l1_srs` 默认大小写不敏感匹配 `^NR_SRS(?:\(\d+\))?.*\.csv$`，自动跳过 `SYS_INFO*.csv`、`*_temp.csv`、`*.bak`），支持 `glob_pattern` 覆盖。
2. **SHA-256 幂等去重与部分成功（`PARTIAL_READY`）**：
   * 规范绝对路径后按字节内容 SHA-256 去重，重复文件仅处理一次并保留全部来源路径记录。
   * 逐文件独立事务写入，彻底损坏文件标为 `FAILED` 并记录错误，其余健康文件正常入库（轮次状态记为 `PARTIAL_READY`）。

## 3. 零硬编码动态表头规范化（`header_norm.py`）

不同软件版本与打点开关下，CSV 总列数会动态漂移（如实测出现 3,907 列与 4,186 列两种形态），**严禁硬编码任何列序号**。遵循以下 4 条确定性规则：

1. **动态 TLV 分段**：仅读取 CSV 第 1 行表头（兼容 `utf-8-sig / utf-8 / gbk`），每遇到 `tag` 列即递增 TLV 编号（`tlv0` 为首个 `tag` 之前的公共外层头，`tlv1 / tlv2 / tlv3` 为后续各段）。
2. **大小写不敏感判重（防 DuckDB 崩溃）**：
   * DuckDB 列名默认大小写不敏感，而实测表头存在 `ripMoveFlag` 与 `ripmoveFlag` 等仅大小写不同的重名列。
   * 判重字典 `seen_lower` 与全局兜底集合 `used_norm_lower` **全部按 `name.lower()` 判重**，保证输出列名在大小写不敏感意义下 100% 唯一。
3. **首次为主 + 后续前缀隔离**：
   * 首次出现保留原始大小写标准名（如 `preSinr`、`srsSpfSwitch`、`codeUsrSpfSw`、`spfPreSinrThd`、`isRsrp[0..255]`）；
   * 后续重名或大小写碰撞列自动加 `tlv{k}_dup{n}_` 前缀隔离（数组元素保持 `tlv{k}_dup{n}_{base}[idx]` 形态以便同族折叠），绝不覆盖首次主列，也不盲目合并；
   * 位于 `tlv_idx >= 2` 的裸 `slot` 自动重命名为 `tlv{k}_slot`，避免与主头 `slotId` 混淆。
4. **核心白名单保护（按规范化列名匹配，永不参与全空裁剪）**：
   * `uwTtiCnt1`、`uwDate`、`uwTime`、`logicCellId`、`symIdx`、`frmNum`、`subFrmNum`、`slotId`、`crnti`、`l2PhyCellInst`、`freqUserRbStart`、`freqUserRbNum`、`ueLayerNum`、`resourceId`（其中 `(uwTtiCnt1, logicCellId, symIdx)` 为单文件流控复合块键）。

## 4. 四步极速无损 ETL 流水线（`etl_srs.py`）

```mermaid
flowchart LR
    S1["Step 1: 读首行表头\n动态 TLV + 小写判重\n(< 5 ms)"] --> S2["Step 2: C 级字节流预扫\nbytes.count(b',') 抓短行号\n(~0.15 s/文件)"]
    S2 --> S3["Step 3 (Pass 1): DuckDB 全量扫空\nauto_detect=false, all VARCHAR\nnull_padding=true (~1~2 s)"]
    S3 --> S4A["Step 4A (Pass 2 主表)\n仅投影活跃标量+短数组(<=4)\nSQL窗口L3流控 → main.parquet"]
    S3 --> S4B["Step 4B (Pass 2 附表)\n非空长数组(>4) list_value()\n折叠 LIST<FLOAT> → arrays.parquet"]
```

### 4.1 关键工程实现规则

1. **Step 2：C 级短行预扫与异常行解耦**：
   * 用 8 MB 缓冲区顺序读字节流，调用底层 C SIMD 实现的 `line.count(b',')` 精准捕获所有列数少于表头的 `short_row_ids`（实测 34 文件仅 45 条）与超列行 `extra_row_ids`，单文件仅需 ~0.15 秒。
   * DuckDB 读取开启 `null_padding=true, strict_mode=false, preserve_insertion_order=true, auto_detect=false`（全列先声明为 `VARCHAR` + `nullstr=''`，避开 4,000 列类型嗅探开销）。
   * **短行与流控解耦**：仅缺尾部未启用 TLV 但 `crnti_present=true` 的短行右侧补 `NULL` 后正常参与业务统计，仅打标 `csv_structure_status='SHORT_ROW_PADDED'`；头部截断导致 `crnti_present=false` 才触发流控；极端损坏行隔离审计并打断相邻块。
2. **Step 3（Pass 1）：全量向量化全空列裁剪与留痕**：
   * 单条 SQL `SELECT COUNT("c0"), ..., COUNT("cN") FROM read_csv(...)` 全量统计非空数（**禁止前 N 行采样判断**）。
   * 未启用的 TLV 2/3 及全空列不落盘 Parquet，但在 `source_files.column_profile_json` 中登记 `AVAILABLE / PARTIAL_NULL / ALL_NULL_DROPPED`，使上层能准确区分“表头有但全空”与“版本无此字段（`FIELD_ABSENT`）”。
3. **Step 4（合并 Pass 2：单次 `read_csv` 物化内存临时表 + 双 Parquet 落盘）**：为避免重复解析第 3 遍 CSV 文本，Pass 2 通过单次 `read_csv` 同时投影活跃主列并将非空长数组直接 `list_value(...)` 折叠写入内存 `TEMP TABLE stage_raw`，随后分别从内存表导出以下两份 Parquet（导出后立即 `DROP TABLE stage_raw`）：
   * **主表 `l1_srs_main.parquet`**：仅投影核心白名单 + 非空标量列 + 长度 ≤ 4 短数组（如 `instBfSinrGain[0..3]`）；活跃数值列显式 `TRY_CAST` 为 `DOUBLE / BIGINT`（**杜绝 `DECIMAL`**）；用 DuckDB 原生窗口函数按复合块键 **`(uwTtiCnt1, logicCellId, symIdx)`** 划分连续块（三者均相同且物理行号严格连续才属同一块；任一缺失标 `INVALID_BLOCK_KEY` 并打断相邻块），再在块内以严格 `MIN(CASE WHEN NOT crnti_present THEN idx_in_block END) - 1` 向量化截断首个空 `crnti` 的前一行起往后整段为 `INVALID_FLOW_CTRL`，按 `(run_id, radio_slot)` 有序写入 ZSTD 压缩 Parquet。
   * **长数组附表 `l1_srs_arrays.parquet`（零数据丢失）**：所有长度 > 4 且至少有 1 个非空元素的长数组族（如 `isRsrp`、`beamLevelRsrp`、`freqAntNi`、`taPdp`），按原下标顺序保留至最大非空下标，通过 DuckDB 原生 `list_value(TRY_CAST(... AS FLOAT))` 折叠为单列 `LIST<FLOAT>` 与 `record_id, file_row_id` 一起落盘，既不丢失任何数据，又不拖慢主表与 LLM Schema。
4. **文件级多进程并发**：使用 `ProcessPoolExecutor(max_workers=3~4)` 并行处理多文件；每个 worker 默认配置 DuckDB `threads=2, memory_limit='4GB'` 并使用独立短临时目录 `tmp/w_{pid}`，写完 Parquet 后由主进程统一提交 SQLite 元数据。

## 5. `radio_slot` 时间轴、轮发 `data_level` 与覆盖语义

### 5.1 `radio_slot` 统一无线时间轴（`time_align.py`）

30 kHz 子载波间隔下，每帧 20 slot（500 µs/slot），10 位 SFN（`0..1023`）完整回卷周期为 **20,480 slot（10.24 秒）**：

```text
slot_in_frame = subFrmNum * 2 + slotId          # 0..19（537 直接取 slotNo）
slot_in_cycle = frame_raw * 20 + slot_in_frame  # 0..20479
radio_slot    = cycle_id * 20480 + slot_in_cycle
delta_us      = (radio_slot_b - radio_slot_a) * 500
```

单文件按 `file_row_id` 保序展开 `1023/19 → 0/0` 回卷（增量 1 slot），长缺口结合 `uwDate + uwTime` 推算跳过周期；轮内跨分片以粗时差枚举整数 `k` 校准并记录 `aligned / local_only / ambiguous / conflict`。连接段 `segment_id` 按 `(run_id, cell_key, crnti)` 及相邻间隔 `> 180s` 切分。

### 5.2 异常分层与 `coverage_windows` 覆盖语义

* **哨兵无效值 vs. 物理极端值**：硬件哨兵值（`-32768`、`0xFFFF`、`NaN/Inf`）、非法 `ueLayerNum`（非 `{1, 2, 4, 8}`）及 `INVALID_FLOW_CTRL / INVALID_BLOCK_KEY` 剔除出 `v_l1_srs_valid`（保留在 `v_audit_rows`）；物理极端值（如 `srsUeNiDb >= -80 dBm` 或 `usrRsrp >= -60 dBm`）保留在业务视图并打标 `is_extreme_value=true`，避免洗掉真实强干扰/近点故障样本。
* **覆盖状态自动映射**：无流控截断窗口标 `complete`，发生流控截断标 `partial` 并记丢弃行数（支持显式 `assumed_complete`）。仅 `complete`（或显式 `assumed_complete`）下无事件返回真 **0**；`partial / unknown` 下精确比率与速率必须返回 **`NULL`**，同时保留 `observed_cnt` 作为已观察下界。

### 5.3 多源扩展与 Windows 专项防坑

* **核心物理表**：SQLite 存 `runs`、`source_files`；Parquet 存 `l1_srs_main`、`l1_srs_arrays`、`coverage_windows`；DuckDB 按当前会话挂载的 `run_id` 动态创建 `v_l1_srs_valid`（统一用 `read_parquet(paths, union_by_name=true)` 自动对齐不同文件/A-B 轮次因全空列裁剪导致的 Schema 差异）。
* **L2 537 零重构扩展位**：新增解析器写入 `l2_537.parquet`（携带相同 8 个系统坐标列）并暴露 `v_l2_537_valid`。跨源联合视图 `v_segment_window` 采用双侧各自聚合再取并集杜绝笛卡尔积，且业务指标列强制带源前缀（`l1_*`、`s537_*`）；调度前最近测量使用 DuckDB 原生 **`ASOF JOIN`** 按 `available_slot <= decision_slot` 现场计算。
* **Windows 防坑**：所有 DuckDB/SQLite 连接严格用 `with` 短生命周期管理（查询一律 `read_only=True`）防文件句柄锁；全链路显式 `encoding="utf-8"`；DuckDB `temp_directory` 指向短路径避开 260 字符限制；多进程入口加 `multiprocessing.freeze_support()`。

## 6. Layer 1 独立验收门禁（供数据模块开发者自测）

| 验收项 | 强制断言 |
| --- | --- |
| **性能与内存** | 200 MB / ~4,000 列单文件入库 ~15～30 s；34 文件（6.4 GB）并发入库 < 5 分钟；单 worker `4GB` 无 OOM |
| **表头鲁棒性** | 3,907 列与 4,186 列无硬编码错位；`ripMoveFlag` / `ripmoveFlag` 大小写重名零报错；`slotId` 不被 TLV2 `slot` 覆盖 |
| **长数组无损** | `isRsrp` 等非空长数组完整写入 `*_arrays.parquet` 的 `LIST<FLOAT>` 列，下标无前移错位 |
| **异常行与流控** | 仅缺尾部列的短行标 `SHORT_ROW_PADDED` 且不误判流控；同 `uwTtiCnt1` 下不同 `logicCellId` 或 `symIdx` 独立分块互不误杀；缺 `crnti` 短行准确截断块边界；1023/19→0/0 展开差为 1 slot |
| **覆盖与跨集对齐** | `partial` 窗口精确比率返回 `NULL` 并留存 `observed_cnt`；A 有 B 无的裁剪列经 `union_by_name=true` 联合查询零报错 |
| **Windows 释放** | 查询结束后可立即重命名/删除对应 Parquet 与 SQLite 文件，无 `PermissionError` |
