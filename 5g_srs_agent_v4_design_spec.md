# 5G NR SRS 基带智能诊断 Agent 系统详细设计说明书（v4.3 开发基线版）

版本基线：v4.3（含全量 WebGL 独立 HTML 图表溯源规范与实现输出样例）  
适用定位：开发者自用与小团队内部定位工具 / Agent 工程实践代表作  
运行环境：Windows + 公司内部 OpenAI 兼容模型 API + 本地轻量化存储（DuckDB + Parquet + SQLite）

2026-11-27 用户确认：默认无流控，仅观测到 `crnti` 空值时判定存在流控影响；无明确其他指示时，子载波间隔默认使用 30 kHz。此约定优先于早期评审建议。

同日补充确认：同一 CSV 内重复表头选择最前面的一列；先选择首列，再做空值画像和全空列裁剪，不合并或回退到后面的同名列。原始样例保留全部列，审计记录首列和忽略列的位置。`NR_SRS_05-26_17-22-05.csv` 获授权作为仓库样例上传远端。

开发期间进一步确认：数据为 TLV 结构，无法判断最后一条非空记录从哪里开始损坏，因此流控块的最后一条非空 `crnti` 记录也必须剔除，连同其后的所有记录一起排除出业务统计；原始行仍保留用于审计。

## 1. 设计目标、业务范围与架构取舍

### 1.1 核心业务场景与演进策略

本系统从零构建，面向无线基带研发与测试工程师。**首版聚焦单源 `NR_SRS.*.csv`（单文件最大 200 MB）快速落地**，同时在数据模型、时间轴与表头命名空间上**原生预留多源（L2 537 调度跟踪、信令、小区统计）零重构扩展位**，并预留与 **Code Agent** 的离线/在线协同接口。

系统重点支撑四类高频深度分析场景，并具备未知问题的探索与经验自进化能力：

1. **非同期 A/B 测试对比分析**：同一路段或同一小区在不同时间采集的多轮测试（`arm=A` vs. `arm=B`，支持多次 `repetition` 与多文件分片）对比，自动完成背景混杂因素体检、RSRP 分层对比以及多维细分差异扫描（防止整体均值掩盖局部 `a2 vs b2` 异常）。
2. **连续测试数据中的突变检测与波形对比**：基于统一 `radio_slot` 时间轴扫描显著突变点与分段形态，通过“**图形数据化（6 维波形特征）**”在纯文本上下文下精准识别抬升、毛刺、缓漂、振荡与分层，并输出**不限点数的独立 WebGL HTML 交互图**供开发者自由放大、选点溯源与框选下钻。
3. **多份数据中的指标非零占比 / 生效比例分析**：批量统计条目级与连接段（会话）级占比，严格执行三值逻辑（`TRUE / FALSE / UNKNOWN`）、覆盖语义与分母守恒，并支持外挂特性规则拆解未生效原因。
4. **单份数据内多指标联动与预期校验**：针对如 `TA` 与 `DS` 同步变化等场景，通过时滞、形态、分段相关性与第三指标三角验证衡量联动关系，并结合物理硬边界、历史数据包络与物理角色第一性原理判断是否符合预期。

### 1.2 核心架构取舍总览

| 维度 | 旧版设计（v3.5 / 多源 v1.0） | 本版基线设计（v4.3） | 核心取舍理由 |
| --- | --- | --- | --- |
| **实验与数据集模型** | v3.5 单集隔离；多源 v1.0 建 20+ 张实体表 | **`experiment → run(arm, repetition) → source_file` 极简三级模型** | 原生支持 A/B 多轮分片与批处理，避免首版建表过重 |
| **物理存储形态** | 多源 v1.0 拆为 `fact + measurement_value` EAV 纵表 | **逻辑统一抽象，物理坚持分源 Parquet 宽表 + 全空列裁剪 + 按需 `ASOF JOIN`** | 200MB 宽表拆 EAV 会膨胀至数千万行卡死单机；裁剪全空列兼顾性能与 LLM 上下文瘦身 |
| **多源表头独立性** | 全局单字典易产生同名异义污染 | **按 `source_type` 全链路命名空间隔离**（分目录字典、分表视图、跨源强制前缀、RAG 强过滤） | 彻底解决 `NR_SRS` 与 `537` 同名字段单位/粒度冲突 |
| **时间与覆盖语义** | v3.5 遇回绕断线；多源 v1.0 定义 `radio_slot` 与 `coverage` | **吸收 `radio_slot` 统一时间轴 + `coverage_windows` 覆盖语义** | 解决 10.24s SFN 回绕断线，严格区分真 0、NULL 与已观察下界 |
| **图表输出与溯源** | 限制 2000 点降采样预览、绑定前端组件 | **独立 WebGL（`Scattergl`）HTML 全量点输出 + 轻量指针悬停/点击/框选 + DuckDB 毫秒回查** | 不丢帧级细节、可离线打开分享、10～30 万点流畅缩放且 O(1) 溯源到原始行号 |
| **深挖与指标联动** | 依赖 LLM 盲猜写 SQL 或静态穷举规则 | **多维子群扫描 + 6 维波形摘要 + 3 级预期标尺 + Code Agent 双态协同** | 不爆上下文，稳抓 `a2 vs b2` 异常并打通“数据定位现象 → 源码定位根因” |
| **Agent 拓扑与闭环** | 多次 LLM 串联 + LLM 审 LLM | **3 节点单向主图 + 声明式 Playbook + 纯 Python 确定性门卫 + 经验飞轮** | 旧问题防早停，新问题免改代码自进化；不确定时走 `FACT_ONLY` 交人工拍板 |

## 2. 总体系统架构与工程目录

### 2.1 四层架构与双 Agent 协同视图

```mermaid
flowchart TB
    subgraph L4["Layer 4: 交互、协同与评测层"]
        CLI["CLI 入口（ingest / diagnose / explain / eval）"]
        UI["Streamlit 开发者工作台 + 独立 WebGL HTML 图表（全量缩放 / 点击溯源 / 框选区间）"]
        CODE["Code Agent 协同接口\n离线：源码同步字典与规则 ｜ 在线：疑难边界接力查源码"]
        EVAL["Eval 评测与可观测（Golden Set / 确定性断言 / LLM-as-a-Judge / Tracing）"]
    end

    subgraph L3["Layer 3: LangGraph 编排与闭环引擎"]
        PLAN["1. plan_and_scope\n（RAG 匹配 Playbook + 确定 Grain + Goal Ledger）"]
        LOOP["2. analyze_loop 子图\n（工具调度 / HITL interrupt / 纯 Python Closure Gate）"]
        SYNTH["3. synthesize_and_render\n（证据冻结 / 数值与覆盖核验 / Jinja2 渲染 / 可选交接 Code Agent）"]
        PLAN --> LOOP --> SYNTH
    end

    subgraph L2["Layer 2: 高内聚领域工具 + 混合检索"]
        T_SCENE["场景深挖工具\nab_comparison / change_points / nonzero_activation\nscan_subgroup_divergence / analyze_metric_coupling"]
        T_DATA["底层数据与溯源工具\ninspect_schema / query_windows / explain_result / run_safe_sql"]
        T_KNOW["知识与多模态工具\nsearch_knowledge_base / compare_visual_charts"]
    end

    subgraph L1["Layer 1: 高性能数据底座（DuckDB + 分源 Parquet + SQLite）"]
        ETL["流式 ETL（200MB CSV → 按 radio_slot 有序分源 Parquet）\n单文件流控 / 全空列裁剪与留痕 / radio_slot 展开 / 覆盖窗生成 / 哨兵与极端值分离"]
        DB["DuckDB 安全视图（union_by_name 对齐 + source_type 隔离：v_l1_srs_valid / v_audit_rows）\nSQLite（LangGraph Checkpoints / FTS5 + 向量索引 / 审核记录）"]
        ETL --> DB
    end

    L4 --> L3
    LOOP --> L2
    L2 --> L1
    SYNTH -.->|"触达数据边界 / 违背物理预期"| CODE
    CODE -.->|"离线写入带源码行号的字典与规则"| L2
```

### 2.2 推荐工程目录结构

```text
srs-agent/
├── pyproject.toml                       # 依赖锁定（uv / poetry）
├── .env.example                         # 公司内部模型 API、预算与 Windows 路径配置
├── knowledge_assets/                    # 权威知识源（Git 管理）
│   ├── field_catalog/                   # 按 source_type 命名空间隔离的字段字典
│   │   ├── _concepts.yaml               # 公共物理角色（SIGNAL_POWER 等）、第一性原理因果图与系统坐标
│   │   ├── l1_srs/
│   │   │   └── v1.yaml                  # NR_SRS 表头、单位、缩放、哨兵值、物理角色与源码行号
│   │   └── l2_537/                      # 预留：Phase 5 接入 537 时独立扩展
│   │       └── v1.yaml
│   ├── domain_relations.yaml            # 无线先验联动规则与物理硬边界（如 TA 车速上限）
│   ├── playbooks/                       # 声明式诊断剧本（YAML）
│   │   ├── ab_comparison.yaml
│   │   ├── change_point.yaml
│   │   ├── nonzero_activation.yaml
│   │   └── metric_coupling.yaml
│   ├── features/                        # 特性规则（如 spf_rules.yaml）
│   └── cases/                           # 人工固化的图文案例包（CASE_ID/case.md + images/）
├── src/srs_agent/
│   ├── config.py                        # Pydantic Settings 配置加载
│   ├── schemas.py                       # 4 套核心数据契约
│   ├── llm/
│   │   └── client.py                    # 内部 OpenAI 兼容 API 适配、JSON 降级与超时重试
│   ├── data/
│   │   ├── time_align.py                # radio_slot 计算、跨分片周期展开与 align_status
│   │   ├── etl_srs.py                   # 单源 L1 SRS 流式 ETL、全空列裁剪、流控与 coverage 生成
│   │   ├── workspace.py                 # experiment/run 挂载、分源 union_by_name 视图与多源扩展位
│   │   ├── metrics.py                   # 线性功率均值、分位数、三值逻辑、覆盖口径
│   │   └── waveform.py                  # 折线 6 维形态特征提取、变点分段与效应量计算
│   ├── tools/
│   │   ├── registry.py                  # 工具注册、Artifact 三联落盘、哈希与指纹去重
│   │   ├── schema_tool.py               # inspect_datasets_and_schema（按 source_type 分块）
│   │   ├── ab_tool.py                   # analyze_ab_comparison
│   │   ├── changepoint_tool.py          # detect_change_points
│   │   ├── subgroup_tool.py             # scan_subgroup_divergence（多维/分段差异扫描）
│   │   ├── coupling_tool.py             # analyze_metric_coupling（联动时滞、相关性与三角验证）
│   │   ├── activation_tool.py           # analyze_nonzero_activation
│   │   ├── window_tool.py               # query_windows
│   │   ├── drilldown_tool.py            # explain_result（record_id/区间 → DuckDB 毫秒回查）
│   │   ├── sql_tool.py                  # run_safe_sql（sqlglot AST 只读校验）
│   │   └── visual_tool.py               # compare_visual_charts
│   ├── knowledge/
│   │   ├── catalog.py                   # 分源字段字典加载、物理角色查询与因果预期匹配
│   │   ├── store.py                     # SQLite FTS5 + 轻量向量混合检索（按 source_type 强过滤）
│   │   ├── playbook.py                  # Playbook YAML 加载与匹配
│   │   └── crystallizer.py              # 轨迹与人工结论蒸馏为 CaseCard / Playbook / 联动规则草稿
│   ├── agent/
│   │   ├── graph.py                     # LangGraph 3 节点主图 + SqliteSaver + HITL interrupt
│   │   ├── gate.py                      # 纯 Python 确定性 Closure Gate
│   │   ├── verifier.py                  # 证据冻结与数值/单位/覆盖程序核验
│   │   ├── code_handoff.py              # Code Agent 离线导入校验与在线疑难接力接口
│   │   └── prompts/                     # 版本化 Prompt 模板
│   ├── reporting/
│   │   ├── chart_html.py                # Plotly Scattergl 独立 HTML 导出与点击/框选溯源 JS 注入
│   │   ├── renderer.py                  # Jinja2 确定性报告渲染（CONCLUSIVE / FACT_ONLY）
│   │   └── templates/                   # report.md.j2 / fact_only.md.j2 / chart_wrapper.html.j2
│   └── app/
│       ├── cli.py                       # Typer CLI（ingest / diagnose / explain / eval）
│       └── streamlit_app.py             # 开发者工作台（内嵌独立 HTML 图表与框选回调）
├── evals/
│   ├── golden_dataset.jsonl             # 脱敏黄金评测集
│   ├── assertions.py                    # 确定性断言（工具/SQL/数字/分母/覆盖/门卫/子群）
│   ├── judge.py                         # LLM-as-a-Judge 轨迹与归因评分
│   └── run_eval.py                      # 自动化评测与基线对比脚本
├── tests/                               # 单元测试
└── workspace_storage/                   # 运行时目录（不入 Git：parquet / sqlite / artifacts / logs）
```

## 3. 数据底座设计（分源宽表 + 表头隔离 + `radio_slot` + 覆盖语义）

### 3.1 极简 5 核心物理对象与多源零重构扩展

物理存储坚持分源 Parquet 宽表（不做 EAV 纵表拆解），且**按 `(run_id, radio_slot)` 有序写入 Parquet**（利用 Parquet Row Group Min/Max 统计信息支撑后续毫秒级点/区间溯源）：

| 物理对象 | 存储形态 | 核心字段与主键 | 作用与多源扩展性 |
| --- | --- | --- | --- |
| `runs` | SQLite 表 | `run_id PK, experiment_id, name, arm(A/B/SINGLE/BATCH), repetition, scenario, created_at` | 管理单轮分析、A/B 对照组与多轮重复执行 |
| `source_files` | SQLite 表 | `file_id PK, run_id FK, source_type(L1_SRS/L2_537/...), format_version, original_name, sha256, byte_size, align_status, column_profile_json, parquet_path` | 文件归档、哈希幂等去重、时钟对齐状态及列级可用性画像登记 |
| `l1_srs` | Parquet 宽表 | **8 个统一系统坐标列**（`record_id, run_id, file_id, file_row_id, domain_id, radio_slot, cell_key, segment_id`）+ 质量标记（`crnti, ueLayerNum, flow_status, is_extreme_value`）+ 非空业务宽列 | 按 `(run_id, radio_slot)` 排序 + ZSTD 压缩，200MB CSV 约 20～40MB，支持毫秒级定位回查 |
| `coverage_windows` | Parquet 表 | `run_id, source_type, domain_id, cell_key, window_start_slot, window_end_slot, status(complete/partial/absent/unknown/assumed_complete), flow_ctrl_dropped_cnt, evidence_note` | 记录左闭右开时间窗 `[start, end)` 的采集覆盖完整性，由 L1 流控清洗自动生成 |
| `v_l1_srs_valid` / `v_audit_rows` | DuckDB 动态视图 | 按 `source_type` 独立建视图，使用 `read_parquet(paths, union_by_name=true)` 自动对齐裁剪后的列差异 | 隔离不同源表头，并过滤流控截断与哨兵无效值 |

**后续多源接入（零重构）**：接入 L2 537 时新增解析器写入 `l2_537.parquet`（携带相同 8 个系统坐标列）并暴露 `v_l2_537_valid`。跨源联合视图（`v_segment_window`）采用双侧各自聚合再取并集杜绝笛卡尔积，且**跨源视图内所有业务指标列强制带源前缀**（如 `l1_rsrp_avg`、`s537_sched_cnt`、`s537_bytes_sum`）；调度前最近测量使用 DuckDB 原生 **`ASOF JOIN`** 按 `available_slot <= decision_slot` 现场计算。

### 3.2 多源表头命名空间隔离与物理角色本体

为防止多源引入后发生“同名异义”污染（例如 `NR_SRS` 与 `537` 均存在 `slot`、`sinr`、`userNum` 但单位/粒度不同），实行**三层命名空间隔离**：

1. **字典层隔离**：`knowledge_assets/field_catalog/` 拆为公共层 `_concepts.yaml` 与分源版本文件 `l1_srs/v1.yaml`、`l2_537/v1.yaml`。每个业务字段的全局唯一标识为 `{source_type}.{field_name}`；同源版本变更时新增 `v2.yaml`，旧数据永久绑定旧版字典。
2. **物理角色归类与源码保真**：分源字典中每个字段记录 `unit`、`scale`、`sentinel_values`、`physical_role`（映射到 `_concepts.yaml` 中的物理概念，如 `SIGNAL_POWER`、`INTERFERENCE_NOISE`、`SINR`、`PROPAGATION_DELAY`、`CHANNEL_DISPERSION`、`BF_GAIN`、`FEATURE_FLAG`）以及可选的 `code_ref`（由 Code Agent 离线解析基带源码生成的 `文件路径:行号`）。未在字典登记且未经源码确认的新表头标为 `UNMAPPED_FIELD`，严禁模型凭缩写猜测。
3. **视图与检索层隔离**：`inspect_datasets_and_schema` 按表分块输出字段，绝不混排；SQLite 检索索引按当前会话实际挂载的 `source_types` 做前置强过滤。

### 3.3 `radio_slot` 统一无线时间轴与周期展开

**首版默认强约束为 30 kHz**：无明确其他指示时直接使用 30 kHz，不因缺少 SCS 字段而拒绝导入。存在明确非 30 kHz 指示时应报告不支持或冲突，不静默套用默认公式。记录 `scs_khz=30` 及其来源（默认约定或明确指示）。30 kHz 下，每帧 20 slot（每 slot 500 µs），10 位 SFN（`0..1023`）回卷周期为 **20,480 slot（10.24 秒）**：

```text
slot_in_frame = subFrmNum * 2 + slotId          # 0..19（537 直接取 slotNo）
slot_in_cycle = frmNum * 20 + slot_in_frame     # 0..20479
radio_slot    = cycle_id * 20480 + slot_in_cycle
delta_us      = (radio_slot_b - radio_slot_a) * 500
```

* **单文件保序展开**：按 `file_row_id` 检测 `1023/19 → 0/0` 连续回卷（增量为 1 slot）；长缺口结合 `event_ts` 粗时差推算跳过周期数；时钟重置或时间倒退时切分 `domain_id` 或标记断点。
* **轮内跨分片校准**：以锚点粗时差 `D` 枚举整数周期差 `k`，筛选满足秒量化误差与采集延迟边界的唯一解，标为 `aligned`；否则标为 `local_only / ambiguous / conflict` 并限制跨分片精确关联。

### 3.4 全空列裁剪、流控清洗、覆盖语义与 Windows 防坑

1. **ETL T 阶段全空列裁剪与留痕**：
   * DuckDB 流式全量扫描整份 CSV 计算每列 `COUNT(col)`（**禁止采样判定全空**）。
   * 核心列白名单（`uwTtiCnt1`、`logicCellId`、`crnti`、`uwDate`、`uwTime`、`frmNum`、`subFrmNum`、`slotId`、`ueLayerNum`）永不裁剪。本次样例的实际字段为 `uwDate` 与 `slotId`，旧文档的 `uwData` 与 `slot` 已纠正；其他格式需显式映射。
   * 非核心全空列不落盘 Parquet，同时在 `source_files.column_profile_json` 中登记 `AVAILABLE / PARTIAL_NULL / ALL_NULL_DROPPED`，确保 Agent 区分“表头存在但全空”与“版本无此字段（`FIELD_ABSENT`）”。多文件/A-B 挂载统一用 `read_parquet(paths, union_by_name=true)` 自动补 `NULL`。
2. **L1 单文件流控与异常分层**：
   * **默认无流控，仅观测到 `crnti` 空值时判定存在流控影响**；其他指标为空、slot 不连续或整段无记录不单独触发流控判定。导入检查将空字段及纯空白作为空值，数值 0 不当作空值；缺少整个 `crnti` 表头是格式问题，不等同于观测到空值。单文件内按 `file_row_id` 划分连续相同 `uwTtiCnt1` 块，存在 `crnti` 空值的块标记流控影响。**裁剪边界已确认：最后非空 `crnti` 行本身及其后所有行排除，标记 `INVALID_FLOW_CTRL`**；原因是 TLV 结构无法确定最后一条非空行从何处开始损坏。空 `crnti` 行不进入业务统计；全空块全部排除，无空值块不裁剪。原始行始终保留，统计分别报告受影响行数与实际排除行数。
   * **哨兵无效值**（`-32768`、`0xFFFF`、`NaN/Inf`、非法 `ueLayerNum`）剔除出业务视图；**物理极端值**（如 `srsUeNiDb >= -80 dBm` 或 `usrRsrp >= -60 dBm`）保留在业务视图并打标 `is_extreme_value=true`，避免洗掉真实强干扰或近点故障样本。
3. **流控映射为 `coverage_windows`**：在实际分析范围内，未观察到 `crnti` 空值时按默认无流控口径标 `complete`，并在 `evidence_note` 留下该业务约定；观察到空值的受影响窗标 `partial`。实际丢弃数仅在裁剪规则确定并执行后填写，不能用空值数冒充未知丢失数。此处 `complete` 表示按既定流控口径完整，不证明文件范围外或任意采集时段的物理完整性。按该口径完整覆盖下无事件返回 **0**；`partial / unknown` 下精确总体比率与速率返回 **`NULL`**，同时保留 `observed_cnt` 作为已观察下界。
4. **统计口径**：RSRP / NI 同时输出 **dBm 算术均值、线性功率均值（`10 * log10(mean(10^(x/10)))`）与 P50/P90/P95/P99**；非零占比严格执行三值逻辑与分母守恒，并列输出条目级与连接段级（180s 切分 `segment_id`）。
5. **Windows 防坑**：DuckDB/SQLite 全部短生命周期 `with` 上下文管理（查库一律 `read_only=True`）防文件锁占用；全链路显式 `encoding="utf-8"`（CSV 探测兼容 GBK/UTF-8-SIG）；DuckDB `temp_directory` 指向短路径避开 260 字符限制。

## 4. 四套核心数据契约（Pydantic v2）

```python
class RunMount(BaseModel):
    run_id: str
    experiment_id: str
    arm: Literal["A", "B", "SINGLE", "BATCH"]
    repetition: int = 1
    source_types: list[str] = ["L1_SRS"]

class AnalysisContext(BaseModel):
    """1. 固定请求与挂载范围（进入图后不可变）"""
    analysis_id: str
    question: str
    runs: list[RunMount]
    scope: ScopeFilter                    # cell_key / crnti / segment_id / radio_slot 或 HTML 框选区间
    primary_grain: Literal["record", "segment", "window", "segment_window", "change_point"]
    matched_playbook_id: str | None
    execution_mode: Literal["PLAYBOOK", "EXPLORATORY"]
    budget: BudgetConfig                  # max_steps / max_seconds / max_model_calls

class ToolArtifact(BaseModel):
    """2. 不可变工具产物（折线/大表“一拆为三”绑定同一 artifact_id）"""
    artifact_id: str
    tool_name: str
    evidence_type: str
    grain: str
    coverage_status: Literal["complete", "partial", "assumed_complete", "unknown"]
    query_fingerprint: str
    parquet_path: str | None              # 全量原始明细落盘（DuckDB 毫秒回查源）
    chart_html_path: str | None           # 独立 WebGL（Scattergl）交互式 HTML 路径（不限制点数）
    sha256: str
    row_count: int
    summary_dict: dict[str, Any]          # 紧凑摘要（含 6 维波形特征 / Top-K 显著子群 / 分子分母）
    sample_rows: list[dict[str, Any]]     # 最多 6 条覆盖样例
    units: dict[str, str]
    limitations: list[str]

class GoalItem(BaseModel):
    goal_id: str
    description: str
    required_evidence_types: list[str]
    status: Literal["PENDING", "VERIFIED", "BOUNDARY_REACHED", "UNRESOLVED"]
    supporting_artifact_ids: list[str] = []
    boundary_reason: str | None = None

class AgentState(TypedDict):
    """3. LangGraph 主图状态"""
    context: AnalysisContext
    goals: list[GoalItem]
    artifacts: list[ToolArtifact]
    messages: Annotated[list[BaseMessage], add_messages]
    step_count: int
    rejected_count: int
    stop_reason: str | None
    is_frozen: bool
    needs_code_handoff: bool              # 违背物理预期或触达算法边界时置 True
    final_report: FinalReport | None

class FinalReport(BaseModel):
    """4. 结构化最终输出（程序核验 + Jinja2 渲染）"""
    analysis_id: str
    output_mode: Literal["CONCLUSIVE", "FACT_ONLY_NEED_EXPERT", "PARTIAL_BUDGET"]
    stop_reason: str
    direct_answer: str | None             # FACT_ONLY 模式下强制为 None
    verified_claims: list[VerifiedClaim]  # 强绑定 artifact_id + 数值 + 单位 + evidence_kind
    boundary_and_gaps: list[str]
    code_handoff_payload: dict[str, Any] | None
    suggested_expert_actions: list[str]
    rendered_markdown: str
```

## 5. 深度分析引擎：独立 HTML 全量图、图形数据化、多维扫描与指标联动

### 5.1 折线图“一拆为三”：全量 WebGL 独立 HTML + 轻量指针高效溯源

为兼顾**“帧级全量点数不丢失、浏览器缩放不卡顿、任意点毫秒级溯源、LLM 绝不爆上下文”**，时序与对比工具统一输出 3 份绑定在同一 `artifact_id` 下的联动产物：

1. **独立 WebGL 交互式 HTML（给人看，存于 `artifacts/{artifact_id}.html`）**：
   * **全量不降采样**：使用 Plotly 硬件加速 **`go.Scattergl`（WebGL）** 替代默认 SVG，取消 2000 点上限，10 万～30 万原始点可在 Chrome/Edge 中丝滑缩放、平移与框选（仅在极端超过 50 万点时提示按小区/时段拆分视图）。
   * **轻量指针内嵌（拒绝宽表塞进 HTML）**：HTML 顶部仅放一张小型 `file_map` 字典（`{0: "NR_SRS_10-12.csv"}`），每个数据点在 `customdata` 中只挂 4 个紧凑整数 **`[record_id, file_idx, file_row_id, radio_slot]`**。悬停瞬间显示：`时间 | SFN/Slot | 指标值 | 源文件:行号 | record_id`。
   * **点击与框选原生 JS 溯源面板**：
     * **单击任意点**：底部溯源栏弹出该点定位信息，并提供一键复制回查命令（`srs-agent explain --artifact art_xxx --record-id <id>`）。
     * **鼠标框选区间（Box Select）**：自动提取选中区间的 `[start_radio_slot, end_radio_slot)` 与 `segment_id`，一键复制定向深挖参数（在 Streamlit 内嵌视图中直接回调传回 Agent Loop）。
2. **全量原始序列 Parquet（给代码毫秒级回查）**：按 `(run_id, radio_slot)` 有序落盘，DuckDB 借助 Row Group Min/Max 索引可在几十毫秒内通过 `record_id` 或 `[start_slot, end_slot)` 拉出完整宽表行与质量审计信息。
3. **6 维波形形态摘要 JSON（给 LLM 推理，< 1000 Token）**：对每个分段（如 `a1/a2/a3`、`b1/b2/b3`）一次性计算 6 维正交特征：

| 人眼关注的折线异常 | 确定性波形特征指标 |
| --- | --- |
| 整体抬升 / 跌落 | 均值、线性功率均值、中位数 |
| 偶发尖峰 / 掉坑毛刺 | P05 / P95 / P99、超阈值毛刺占比 |
| 缓慢爬坡 / 缓降漂移 | 段内线性回归斜率（`slope`） |
| 高频锯齿 / 乒乓振荡 | 一阶差分绝对值均值（`mean(\|Δx\|)`）、相邻跳变率 |
| 上下分层 / 双峰跳变 | 四分位距（IQR）、多峰离散度 |
| 断续 / 开关频繁通断 | 缺测率、流控断点数、状态翻转次数 |

### 5.2 多维细分差异扫描（`scan_subgroup_divergence`）

解决“整体均值平稳，但局部切片 `a2 vs b2` 差异显著”的深挖难题：在 DuckDB 内一次完成两组群体（A/B 轮次、开关变化前后、或 HTML 框选区间）在多个候选维度（小区、流数、资源、时隙、RSRP 分桶、自动时序分段）下的全部子群对比；结合**最小样本量门槛 + 6 维特征效应量**打分排序，自动把显著异常子群（`a2 vs b2`）顶到摘要首位，引导 LLM 定向追因。

### 5.3 单份数据内多指标联动与 3 级预期标尺（`analyze_metric_coupling`）

针对同份数据内双指标同步变化（如 `TA` 与 `DS` 同步变化），确定性工具在同连接段 `radio_slot` 轴上计算：① 突变起点时滞 `Δt_onset` 与互相关；② 6 维波形形态匹配（缓变 vs. 阶跃）；③ 分段 Spearman 秩相关与变化率比；④ 第三指标三角验证（`usrRsrp`、`srsUeNiDb`、`ueLayerNum`、`instBfSinrGain`）。随后按 3 级标尺判断预期：

1. **物理硬边界（代码强判）**：如 30 kHz 下 TA 步长约 39 米，若短时间 TA 跳变等效车速远超物理可能，直接判为非物理跳变（定时估计异常 / 抓错径）。
2. **历史数据基线包络（统计判定）**：以变化前或同小区正常段的联合分布 P05～P95 包络线为参照，越界标为 `OUT_OF_ENVELOPE`。
3. **物理角色第一性原理 + 领域先验规则库**：基于 `_concepts.yaml` 中的 `physical_role`（如 `SIGNAL_POWER ↑` 且 `INTERFERENCE_NOISE ≈` → `SINR ↑`）推导 `principle_inference`，结合 `domain_relations.yaml` 校验；未命中则自动降级 `FACT_ONLY_NEED_EXPERT` 交人工确认并沉淀进规则库。

### 5.4 高内聚领域工具总表（扁平参数适配内部模型）

| 工具名 | 核心职责 | 产出的 `evidence_type` |
| --- | --- | --- |
| `inspect_datasets_and_schema` | 按 `source_type` 分块返回挂载 `runs`、时钟 `align_status`、覆盖状态及非空列（可选查 `ALL_NULL_DROPPED` 清单） | `schema_overview` |
| `analyze_ab_comparison` | 非同期 A/B 对比（dBm 算术/线性均值、分位数、`B-A`），含混杂因素体检、RSRP 分层对比与独立 HTML 分布图 | `ab_main_diff`、`ab_confounder_check`、`ab_stratified_diff` |
| `detect_change_points` | 基于 `radio_slot` 扫描突变区间，产出三联产物（独立 WebGL HTML 图 + Parquet + 6 维分段摘要）及前后窗口快照 | `changepoint_scan`、`changepoint_context` |
| `scan_subgroup_divergence` | 多维/分段子群差异自动扫描，按样本量与 6 维效应量排序揪出 `a2 vs b2` 等局部显著差异 | `subgroup_divergence_scan` |
| `analyze_metric_coupling` | 同数据内多指标联动分析（时滞、形态、Spearman 相关、第三指标三角验证及 3 级预期校验） | `metric_coupling_analysis` |
| `analyze_nonzero_activation` | 多文件非零/生效占比批量统计（三值逻辑、条目级 + 连接段级、覆盖校验及特性规则拆解） | `activation_summary`、`off_group_breakdown` |
| `query_windows` | 左闭右开 `radio_slot` 窗口级统计，返回分子/分母、`coverage_status` 及已观察下界 | `window_series` |
| `explain_result` | 沿 `artifact_id` 或 HTML 复制的 `record_id`/slot 区间毫秒级回查完整原始宽表行与来源文件行号 | `evidence_drilldown` |
| `run_safe_sql` | 长尾探索兜底：仅查安全视图，经 `sqlglot` AST 只读校验，512MB / 15s 预算 | `sql_exploration` |
| `search_knowledge_base` | SQLite FTS5 + 轻量向量混合检索（按 `source_type` 强过滤） | `knowledge_retrieval` |
| `compare_visual_charts` | 可选多模态形态对比；内网不支持视觉时自动降级为 6 维摘要 + caption | `visual_comparison` |
| `finish_analysis` | 显式交账元工具，提交 Goal 终态与 `artifact_id` 触发确定性 Closure Gate | （触发门卫校验） |

## 6. 双轨闭环、自进化飞轮与 Code Agent 协同

### 6.1 双轨闭环与纯 Python 确定性 Closure Gate

```mermaid
flowchart TD
    START([START]) --> PLAN["plan_and_scope\nRAG 匹配 Playbook → 确定 Grain 与 Goal Ledger"]
    PLAN --> AGENT["analyze_loop：LLM 决策节点"]

    AGENT -->|"调用领域工具 / SQL / RAG"| EXEC["执行工具 → 三联 Artifact 落盘 → 更新账本"]
    EXEC --> AGENT

    AGENT -->|"口径/对象歧义"| HITL["LangGraph interrupt()\n展示当前数据与选项，等待开发者确认"]
    HITL -->|"开发者回复或 HTML 框选区间后恢复"| AGENT

    AGENT -->|"调用 finish_analysis"| GATE{"确定性 Closure Gate\n（纯 Python 规则引擎，0 LLM 消耗）"}
    GATE -->|"驳回：缺最小溯源链 / 缺子群扫描 / 缺证据绑定"| AGENT
    GATE -->|"放行：全部闭环 / 触达边界 / 探索结束 / 超预算"| FREEZE["冻结证据包（is_frozen = True）"]

    FREEZE --> SYNTH["synthesize_and_render\n结构化核验 → Jinja2 渲染（CONCLUSIVE / FACT_ONLY）"]
    SYNTH --> END([END])
```

* **确定性 Gate 4 项硬检查**：① Goal 全覆盖；② `VERIFIED` 绑定真实 `artifact_id`；③ 【剧本轨道】校验 `required_evidence` 与 `conditional_evidence`（A/B 缺混杂因素体检、开关前后对比缺 `subgroup_divergence_scan`、非零占比缺 `off_group_breakdown` 均直接驳回）；④ 连续 2 轮无新 `query_fingerprint` 或超预算时强制放行并标 `NO_PROGRESS / BUDGET_EXHAUSTED`。

### 6.2 人工介入、自进化飞轮与 Code Agent 协同

* **优雅降级（`FACT_ONLY_NEED_EXPERT`）**：探索模式无判据、触达 `BOUNDARY_REACHED` 或证据冲突时，关闭 LLM 归因总结权限，只交付经核验的数据表、独立 WebGL HTML 图、原始行号回查命令与阻塞边界。
* **一键经验固化（`crystallize_experience`）**：开发者补充人工结论后，经审核沉淀为 `CaseCard` + 新/修订版 **Playbook YAML** 或 **`domain_relations.yaml`**，实现免改代码自进化。
* **Code Agent 双态协同**：离线态读基带 C/C++ 源码同步带行号的 `field_catalog/{source_type}/vN.yaml`；在线态当 Data Agent 发现“违背物理预期”或“数据查到头”时，输出 `code_handoff_payload` 交由只读 Code Agent 定位源码中的限幅、滤波或隐藏条件分支。

## 7. 防幻觉护栏、内部 API 适配与 Eval 评测体系

* **单向冻结与核验**：`is_frozen=True` 后 `synthesize_and_render` 无任何查库权限；`verifier.py` 核验数字、单位与覆盖状态（`partial` 窗口禁报精确比率），失败最多修复 2 次，仍失败降级 `FACT_ONLY_NEED_EXPERT`；报告由 **Jinja2** 确定性渲染。
* **内部模型 API 适配**：`ChatOpenAI(base_url=...)` 分节点配模型；原生 `tool_calls` 与 JSON-mode 双路径回退；默认总预算 180 秒且全部 `.env` 可配。
* **自动化 Eval 三层指标**：① 确定性硬指标（工具合法率、SQL 只读拦截率、数字零幻觉率、分母/覆盖守恒率、Gate 拦截率、`a2 vs b2` 子群召回率）；② 轨迹效率（Goal 完成率、平均步数、重复查询率、耗时与 Token）；③ LLM-as-a-Judge（混杂识别、联动预期合理性、边界诚实拒答率）。

## 8. 分阶段实施路线图

| 阶段 | 核心交付物 | 验收标准 |
| --- | --- | --- |
| **Phase 1：数据底座、全量 HTML 图与核心工具（单源 L1 SRS，无 LLM）** | 工程骨架、`field_catalog/l1_srs/v1.yaml` + `_concepts.yaml`、`radio_slot` 展开引擎、L1 流式 ETL（全空列裁剪 + 流控 + `coverage_windows` + 按 `radio_slot` 有序落盘）、`waveform.py`、`chart_html.py`（`Scattergl` + 轻量指针 JS）及核心分析工具 | 200MB CSV 导入无 OOM；Windows 文件句柄正常释放；10 万点独立 HTML 缩放流畅且单点回查 < 100ms；通过全空列 `union_by_name`、1023/19→0/0 回卷、覆盖语义、`a2 vs b2` 召回与 `TA+DS` 联动单测 |
| **Phase 2：LangGraph 核心引擎与确定性闭环** | 内部模型 API 适配、3 节点主图、`run_safe_sql`、Playbook 加载、确定性 Closure Gate、数值核验器、Jinja2 报告与 CLI | 端到端跑通 A/B、突变、非零占比与指标联动 4 类问句；Mock 早停被 Gate 准确驳回；支持 `SqliteSaver` 断点恢复 |
| **Phase 3：混合检索、自进化飞轮与开发者工作台** | 分源过滤 SQLite FTS5 + 向量检索、HITL 中断、`FACT_ONLY` 与 `crystallize_experience`、Streamlit 工作台（内嵌独立 HTML 与框选回调） | 新问题走探索模式只交数据；HTML 框选两段区间可直接驱动定向深挖；人工固化后新 Playbook 二次提问自动命中 |
| **Phase 4：Eval 评测闭环与 Code Agent 协同接口** | 20～30 条 `golden_dataset.jsonl`、确定性断言 + LLM-as-a-Judge + Tracing、`code_handoff.py` 离线/在线接口 | 产出量化评测基线报告（数字零幻觉率、Gate 拦截率、子群召回率、平均步数与耗时） |
| **Phase 5（多源平滑扩展）：接入 L2 537 调度跟踪** | `field_catalog/l2_537/v1.yaml`、`l2_537.parquet`、带前缀 `v_segment_window` 与 DuckDB `ASOF JOIN` | 零重构接入双源且表头零冲突；100% 通过多源规范 11 文件黄金算例 |

## 9. 实现效果与输出样例（合成示意）

> 注：以下所有文件名、小区号、时间、数值与代码行号均为**合成示意数据**，仅用于直观展示系统落地后的交付形态、独立 HTML 溯源交互与 `FACT_ONLY` 边界降级体验。

### 9.1 样例 A：深度诊断报告输出（开关切换前后抓住 `a2 vs b2` + 指标联动）

用户在 CLI 或工作台提问：**“分析小区 101 中 `srsSpfSwitch` 切换前后关联指标的变化，重点看有没有局部异常。”** 系统经 `plan → analyze_loop（4 步工具调用，Closure Gate 校验通过）→ synthesize_and_render` 后，由 Jinja2 渲染输出如下报告：

```markdown
# 5G NR SRS 诊断报告（analysis_id: ana_20261126_0915）

- 输出模式：CONCLUSIVE（全部 Goal 已核验闭环） | 停止原因：GOALS_VERIFIED
- 挂载轮次：run_01（SINGLE，源文件：NR_SRS_11-26_09-00-00.csv，共 412,800 行，流控剔除 0.12%）
- 覆盖状态：complete（所有分析窗口均无流控断档） | 分析单位（Grain）：segment_window
- 独立交互式全量图表（双击浏览器打开）：artifacts/art_002_switch_timeline.html（含 186,420 个原始点，无降采样）

## 1. 核心结论（已通过程序数值与覆盖核验）

1. **[fact | art_001]** `srsSpfSwitch` 于 `10:04:12`（`radio_slot = 482,160`）由 `0` 切换为 `1`。切换前后整体 `usrRsrp` 均值仅变化 `-0.24 dB`（看似平稳），但多维细分扫描自动捕获到**4 流子群（`ueLayerNum=4`，对应片段 `a2 vs b2`）**出现显著异常。
2. **[fact | art_002, art_003]** 在 `ueLayerNum=4` 子群中，切换后（`b2`）的 `srsUeNiDb` 线性功率均值抬升 `+4.8 dB`（P99 抬升 `+9.2 dB`），且一阶差分抖动率由 `0.62 dB/step` 增至 `2.45 dB/step`（呈现高频尖峰毛刺），导致 `instBfSinrGain[0]` 均值下降 `-3.1 dB`。
3. **[principle_inference | art_004]** 联动分析显示：在 `b2` 异常段内，`taValue` 保持平稳（斜率 ≈ 0，排除拉远移动），`usrRsrp` 仅波动 `±0.5 dB`，而 `srsUeNiDb` 骤增与 `preSinr` 同步下降 `-4.3 dB`（Spearman ρ = -0.81，时滞 Δt = 0 slot），符合 `INTERFERENCE_NOISE ↑ & SIGNAL_POWER ≈ → SINR ↓` 物理预期，指向开关开启后 4 流场景下的局部底噪/干扰抬升。

## 2. 自动捕获的显著子群对比（`a2 vs b2`，来源：art_003）

| 细分维度与子群 | 样本数（前/后） | `srsUeNiDb` 线性均值（前→后） | P99 尖峰（前→后） | 一阶差分抖动（前→后） | 效应量得分 |
| --- | ---: | ---: | ---: | ---: | ---: |
| **`ueLayerNum = 4`（a2 vs b2）** | **14,200 / 13,850** | **-112.4 → -107.6 dBm（+4.8）** | **-106.1 → -96.9 dBm** | **0.62 → 2.45 dB** | **2.84（显著）** |
| `ueLayerNum = 2`（a1 vs b1） | 21,500 / 22,100 | -113.1 → -112.9 dBm（+0.2） | -107.0 → -106.6 dBm | 0.58 → 0.61 dB | 0.11（平稳） |
| `ueLayerNum = 1`（a3 vs b3） | 8,900 / 9,120 | -114.0 → -113.8 dBm（+0.2） | -108.2 → -107.9 dBm | 0.51 → 0.53 dB | 0.09（平稳） |

## 3. 快速下钻与原始行溯源

- 查看 `b2` 段 Top-5 极值原始行：`srs-agent explain --artifact art_003 --role top_outliers --limit 5`
- 打开交互图放大查看帧级毛刺：`workspace_storage/artifacts/art_002_switch_timeline.html`
```

### 9.2 样例 B：独立 WebGL HTML 图表的数据点悬停、点击与框选溯源交互

开发者双击打开 `art_002_switch_timeline.html` 后，页面主区域为 WebGL 全量折线图（自动用半透明阴影标出 `a2`、`b2` 区域），底部固定一条轻量级原生 JS 溯源操作栏：

```text
┌─────────────────────────────────────────────────────────────────────────────┐
│ [Plotly WebGL Scattergl 全量折线图：186,420 点 | 滚轮自由放大 | 工具栏切换框选] │
│                                                                             │
│   悬停浮窗（Hover，直接读取 4 整数轻量指针）：                                │
│   时间: 10:05:18 | SFN/Slot: 512/14 (radio_slot: 495,214)                   │
│   srsUeNiDb: -95.4 dBm  |  is_extreme_value: false                          │
│   原始定位: NR_SRS_11-26_09-00-00.csv : 第 248,917 行  (record_id: 248917)   │
├─────────────────────────────────────────────────────────────────────────────┤
│ [单击数据点溯源栏]                                                           │
│ 已选中点：record_id=248917 | 文件=NR_SRS_11-26_09-00-00.csv:248917           │
│ 回查完整宽表行（含全部非空列与质量审计）：                                     │
│ > srs-agent explain --artifact art_002 --record-id 248917       [一键复制]   │
├─────────────────────────────────────────────────────────────────────────────┤
│ [鼠标框选区间栏（Box Select，用于人工指定 a2 / b2 深挖）]                     │
│ 已框选区间：radio_slot [494,800, 496,200)（约 0.70 秒，共 1,412 个原始点）    │
│ > srs-agent deep-dive --run run_01 --slot-range 494800:496200   [一键复制]   │
└─────────────────────────────────────────────────────────────────────────────┘
```

开发者复制回查命令在 CLI 执行后，DuckDB 在约 30～80 ms 内返回该 `record_id` 对应的全部非空业务列、前后各 3 帧上下文及来源文件行号。

### 9.3 样例 C：不确定时的 `FACT_ONLY_NEED_EXPERT` 降级 + 经验固化草稿

当系统检测到**违背物理预期**（例如 `usrRsrp` 抬升 `+6 dB`、`srsUeNiDb` 稳定，但 `preSinr` 反而下降 `-3 dB`）或**数据触达边界**（SPF 五条件全满足但 `codeUsrSpfFlag` 仍为 0）时，系统严格不编造根因，输出如下：

```markdown
# 5G NR SRS 诊断报告（analysis_id: ana_20261126_1040）

- 输出模式：FACT_ONLY_NEED_EXPERT（已关闭自动根因推断，仅交付核验事实）
- 停止原因：BOUNDARY_REACHED（违背物理预期，当前 CSV 字段不足以解释内部算法逻辑）

## 1. 已核验事实摘要
- **[fact | art_011]** 在 `radio_slot [610,000, 622,000)` 内，共 3,420 条业务有效记录满足全部 5 项 SPF 生效条件，但 `codeUsrSpfFlag = 0`（残余未解释占比 18.4%）。
- **[fact | art_012]** 同期 `usrRsrp` 抬升 `+6.1 dB`、`srsUeNiDb` 变化 `+0.2 dB`，但 `preSinr` 反向下降 `-2.9 dB`（与 `SIGNAL_POWER ↑ & INTERFERENCE_NOISE ≈ → SINR ↑` 物理预期冲突）。
- **[fact | art_013]** 字段盘点确认：`spfFilterStage2Flag` 为 `ALL_NULL_DROPPED`（CSV 表头存在但整列全空）；无其他未核查的算法门限列。

## 2. 建议下一步动作（人机协同 / Code Agent 接力）
1. **交接给 Code Agent 查源码**（已自动生成交接包 `artifacts/ana_20261126_1040_code_handoff.json`）：
   - 核查 `preSinr` 计算函数（`code_ref: l1_srs_sinr.c:412`）是否存在高 RSRP 饱和限幅或平滑回退逻辑；
   - 核查 `codeUsrSpfFlag` 赋值处的隐藏互斥条件。
2. **人工确认并固化经验**：查明后执行 `srs-agent crystallize --analysis ana_20261126_1040 --conclusion "<你的经验结论>"`，自动生成案例包与新规则草稿。
```
