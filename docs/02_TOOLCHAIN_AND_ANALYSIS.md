# 02. 极简正交工具链与图形呈现详细设计

版本基线：v5.1（Layer 2 独立子域详设：工具与诊断方法论彻底解耦）  
适用范围：`src/srs_agent/tools/`、`src/srs_agent/knowledge/`、`src/srs_agent/data/metrics.py`、`waveform.py`、`reporting/chart_html.py`  
核心交付界面：消费 Layer 1 的 DuckDB 安全视图，向上层 Agent 编排层提供 **6 个与诊断方法论无关的最小正交原子工具 + 不可变三联 `ToolArtifact`**

## 1. 设计原则：工具与诊断方法论彻底分离

1. **只做客观原语，不写死诊断套路**：Layer 2 工具层仅负责**客观数据计算、散点图形呈现、原始行溯源与知识检索**；所有业务排查套路（如“A/B 要先查混杂再按 RSRP 分桶”“先从小区钻到用户再到资源和 RB”“用物理原理判是否符合预期”）全部上移至 Layer 3 的 **Playbook YAML**。新增诊断方法论时，工具代码一行不改。
2. **底层数学口径强保证**：虽然不含业务套路，但无线底层数学与统计纪律由工具代码 100% 强制保证——线性功率均值、三值逻辑与分母守恒、`partial` 覆盖返回 `NULL`、`data_level` 分线防假锯齿、以及 `ToolArtifact` 入口的 `Decimal / NumPy / NaN` JSON 安全清洗。
3. **极简正交 + 扁平参数**：仅暴露 **6 个核心原子工具**（外加 `finish_analysis` 交账元工具），边界零重叠，入参仅用基本类型与简单列表，最大化公司内部模型 API 的 Tool Calling 一次成功率。

## 2. 六个最小正交原子工具契约

| 工具名 | 唯一客观职责 | 核心扁平入参 | 产出的 `evidence_type` |
| --- | --- | --- | --- |
| **1. `inspect_schema`** | 盘点挂载 `runs`、异常短行/拒收审计、时钟对齐、覆盖状态、主表非空列与 `data_level`（按 `source_type` 分块，可选查 `ALL_NULL_DROPPED` 清单或长数组附表目录） | `run_ids`, `keyword_filter`, `include_dropped_null_cols` | `schema_overview` |
| **2. `compute_stats`** | **通用统计与对比计算器**：按任意 `drill_level`（`cell / segment / resource / freq_rb`）、任意分组或左闭右开 `radio_slot` 窗口，计算算术/线性功率均值、分位数（P05/P50/P90/P99）、三值非零占比（条目级 + 连接段/轮发去重级）、两组差值（`B-A` 及相对差）及 6 维效应量排名（自动把 `a2 vs b2` 等高效应量切片置顶） | `run_ids`, `metrics`, `drill_level`, `group_by`, `filter_a`, `filter_b`, `window_slots`, `flag_field`, `feature_rule_id` | `stats_summary`, `group_comparison`, `confounder_check`, `stratified_comparison`, `subgroup_rank`, `activation_ratio`, `window_series` |
| **3. `analyze_series`** | **通用时序与联动数学引擎**：① 单指标按 `radio_slot` 扫描变点/分段并提取 6 维波形特征（水平、毛刺、斜率、抖动、分层、断点）；② 双指标同轴计算突变起点时滞 `Δt_onset`、互相关与分段 Spearman 秩相关 | `run_id`, `metrics`, `drill_level`, `scope_filter`, `segment_mode`, `window_slots` | `series_profile`, `changepoint_scan`, `metric_coupling` |
| **4. `plot_scatter`** | **固化散点图呈现工具**：输出全量不降采样的独立 WebGL 纯散点 HTML（`mode='markers'`，点间不连线），支持 1～3 个指标共享 X 轴上下联动缩放、按 `drill_level` / 任意列分色、高亮物理极端值与异常段阴影，内嵌 4 整数轻量指针实现悬停/点击/框选溯源 | `run_ids`, `metrics`, `drill_level`, `color_by`, `scope_filter`, `highlight_ranges` | `scatter_chart` |
| **5. `drilldown_and_sql`** | **溯源回查 + 受控只读 SQL**：包含两个轻量入口——① `explain_result`：沿 `artifact_id` 或 HTML 复制的 `record_id / slot_range` 毫秒级回查完整宽表行、长数组附表与 `source_file:file_row_id`；② `run_safe_sql`：经 `sqlglot` AST 只读白名单校验的兜底查询（仅查安全视图，512MB / 15s 预算） | `artifact_id / record_id / slot_range` 或 `sql, purpose` | `evidence_drilldown`, `sql_exploration` |
| **6. `search_knowledge`** | **分源 Hybrid RAG**：基于 SQLite FTS5（BM25）+ 轻量向量余弦相似度融合检索字段语义、物理角色、Playbook 剧本、特性规则与历史案例（按当前挂载 `source_types` 强过滤） | `query`, `asset_types`, `source_types`, `top_k` | `knowledge_retrieval` |

> 注：图内另设 1 个不落盘数据的元工具 **`finish_analysis`**，仅供 Agent 显式交账触发 Closure Gate；若公司内网模型支持视觉，可按需挂载可选辅助工具 `compare_visual_charts`（不支持时自动跳过）。

## 3. 四级标准呈现粒度（`drill_level`）与 `data_level` 驱动

`compute_stats`、`analyze_series` 与 `plot_scatter` 统一支持 4 个正交的原子呈现粒度，不强制调用顺序（顺序由 Layer 3 Playbook 编排或开发者手动指定）：

| `drill_level` | 分组/分色核心键 | 定位视角 |
| --- | --- | --- |
| **`cell`**（L1 小区级） | `logicCellId` | 宏观判断单小区异常还是全站普发 |
| **`segment`**（L2 用户/连接段级） | `segment_id`（`crnti` + 会话） | 区分全小区普发还是少数边缘/活跃用户拉偏 |
| **`resource`**（L3 资源级） | `resourceId` | 区分全天线整体恶化还是 1T4R 中单根天线/单轮发资源独立劣化或 DTX |
| **`freq_rb`**（L4 频域位置级） | `(freqUserRbStart, freqUserRbNum)` + 可选 `slot_in_frame` | 暴露窄带外干扰、特定跳频子带碰撞或 RB 边缘性能劣化 |

## 4. 核心算法与呈现规范

### 4.1 固化纯散点图工具（`plot_scatter` & `chart_html.py`）

1. **纯散点不连线（`mode='markers'`）**：彻底消灭 DRX 休眠、流控断档、轮发间隔与 SFN 断点处的虚假连线，采样疏密、偶发毛刺与上下分层一目了然。
2. **全量 WebGL 渲染 + 共享 X 轴联动**：基于 Plotly **`go.Scattergl`**（取消 2000 点上限，10 万～30 万点流畅缩放；极端超 50 万点提示按小区/时段拆分）；传入 2～3 个指标时自动排布为共享 `radio_slot` X 轴的上下联动子图，物理极端值（`is_extreme_value=true`）用空心菱形高亮。
3. **底层 `radio_slot` 布局 + 自适应双行人类刻度**：底层数值坐标保持 `radio_slot`（保证 0.5 ms 线性间距与跨 10.24s 回绕不失真），但 X 轴刻度利用时钟域锚点（`base_slot ↔ base_wall_ms`）零冗余换算并按缩放层级自适应显示——宏观（跨度 > 2s）显示 `HH:MM:SS` + `F:frm`，放大到微观（≤ 2s）自动展开 `HH:MM:SS.mmm` + `F:frm/slot`，同时提供顶部一键切换（双行自适应 / 仅时分秒 / 仅帧隙 / `radio_slot`）。
4. **4 整数轻量指针 + 毫秒级溯源**：HTML 内仅存小型 `file_map` 字典，每点 `customdata` 仅挂 **`[record_id, file_idx, file_row_id, radio_slot]`**。悬停直看 `源文件:行号`，单击一键复制 `srs-agent explain --artifact <id> --record-id <id>`，鼠标框选（Box Select）一键导出 `[start_radio_slot, end_radio_slot)` 区间参数回传定向深挖。

### 4.2 图形数据化：6 维正交波形特征（`waveform.py`）

`analyze_series` 与 `compute_stats` 在生成摘要（< 1000 Token）时，对每个分段或对比子群统一计算 6 维波形特征与效应量排名，确保纯文本内部模型不看图也能抓住 `a2 vs b2`。

## 5. Layer 2 独立验收门禁

| 验收项 | 强制断言 |
| --- | --- |
| **JSON 边界安全** | 所有工具产出经 `ToolArtifact` 构造后，`json.dumps(..., allow_nan=False)` 100% 通过，零 `Decimal / NumPy / NaN` 泄漏 |
| **独立散点 HTML 与溯源** | 10 万点 `Scattergl` 纯散点 HTML 无连线、缩放流畅；横轴按缩放自适应展示 `HH:MM:SS + F:frm`（放大 ≤ 2s 展开毫秒与 `F:frm/slot`）且支持模式切换；`customdata` 仅含 4 整数指针；`explain_result` 单点回查 < 100 ms |
| **四级粒度与防假锯齿** | `cell / segment / resource / freq_rb` 四级切换准确；1T4R 存在 5 dB 通道差时按 `resourceId` 分色，不误报高频锯齿 |
| **局部子群召回** | 合成整体平稳但 `a2 vs b2`（均值/毛刺/抖动异常）数据集，`compute_stats` 效应量排序 Top-1 召回率 100% |
| **安全 SQL 与覆盖守恒** | `DROP / INSERT / ATTACH / 越界表名` 100% 被 `sqlglot` 拦截；`N_on + N_off + N_unknown = N`；`partial` 窗口精确比率返回 `NULL` |
