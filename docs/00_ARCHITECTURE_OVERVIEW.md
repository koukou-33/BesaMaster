# 00. 5G NR SRS 基带智能诊断 Agent 总体架构与跨层契约

版本基线：v5.1（模块化拆分基线：6 个最小正交工具与诊断方法论彻底解耦）  
文档定位：全局总纲与跨模块接口契约（供全体开发者对齐边界，各子域细节见 `01`～`03` 分册）  
适用环境：Windows + 公司内部 OpenAI 兼容模型 API + 本地轻量化存储（DuckDB + Parquet + SQLite）

## 1. 文档分册与并行开发分工

为支持多人并行开发与独立演进，本系统详设拆分为 4 份职责正交的文档（统一存于仓库 `docs/` 目录）：

| 文档 | 管辖层级 | 对外暴露的唯一稳定界面 | 独立验收重点 |
| --- | --- | --- | --- |
| **`00_ARCHITECTURE_OVERVIEW.md`**（本文） | 全局总纲 | 4 套核心 Pydantic 契约 + JSON 安全边界 + 目录布局 | 跨层接口一致性 |
| **`01_DATA_ETL_AND_STORAGE.md`** | Layer 1：数据底座与极速 ETL | DuckDB 只读安全视图（`v_l1_srs_valid` / `v_audit_rows`）+ Parquet + SQLite 元数据 | 6.4GB/34 文件极速入库、流控、覆盖语义、Windows 句柄释放 |
| **`02_TOOLCHAIN_AND_ANALYSIS.md`** | Layer 2：领域工具链与算法 | 扁平参数工具函数 + 不可变三联 `ToolArtifact`（Parquet + WebGL HTML + JSON 摘要） | 6 维波形特征、`a2 vs b2` 子群召回、指标联动、HTML 毫秒溯源 |
| **`03_AGENT_ORCHESTRATION_AND_EVAL.md`** | Layer 3 & 4：Agent 编排、工作台与评测 | LangGraph 状态机、Playbook 闭环门卫、`FinalReport` 与 Eval 套件 | Gate 拦截准确率、数字零幻觉率、断点恢复与自进化飞轮 |

## 2. 核心业务场景与演进策略

首版聚焦单源 `NR_SRS.*.csv`（单文件最大 200 MB、实测约 3,907～4,186 列 TLV 宽表）快速落地，同时在数据模型、时间轴与表头命名空间上**原生预留多源（L2 537 调度跟踪、信令、小区统计）零重构扩展位**，并预留与 **Code Agent** 的离线/在线协同接口：

1. **非同期 A/B 测试对比分析**：同一路段或小区在不同时间采集的多轮测试（`arm=A` vs. `arm=B`）对比，自动完成背景混杂因素体检、RSRP 分桶分层对比与多维子群差异扫描。
2. **连续测试数据中的突变检测与波形对比**：基于统一 `radio_slot` 与 `data_level`（按 `(segment_id, resourceId)` 分线消假锯齿）扫描突变与分段形态，通过 6 维波形特征实现“图形数据化”，输出不限点数的独立 WebGL HTML 交互图供缩放、选点溯源与框选下钻。
3. **多份数据中的指标非零占比 / 生效比例分析**：批量统计条目级、连接段级与轮发去重级占比（消除 1T4R vs 2T4R 资源数权重偏差），严格执行三值逻辑（`TRUE / FALSE / UNKNOWN`）、覆盖语义与分母守恒。
4. **单份数据内多指标联动与预期校验**：针对如 `TA` 与 `DS` 同步变化等场景，结合时滞、波形、分段相关性、第三指标三角验证与 3 级预期标尺（物理硬边界、历史包络、物理角色第一性原理）判断是否符合预期。

## 3. 四层系统架构与工程目录

```mermaid
flowchart TB
    subgraph L4["Layer 4: 交互、协同与评测层（见 03 分册）"]
        CLI["CLI 入口（ingest / diagnose / explain / eval）"]
        UI["Streamlit 开发者工作台 + 独立 WebGL HTML 图表"]
        CODE["Code Agent 协同接口（离线源码同步 / 在线疑难接力）"]
        EVAL["Eval 评测与可观测（Golden Set / 确定性断言 / LLM-as-a-Judge / Tracing）"]
    end

    subgraph L3["Layer 3: LangGraph 编排与闭环引擎（见 03 分册）"]
        PLAN["1. plan_and_scope（匹配 Playbook + 确定 Grain + Goal Ledger）"]
        LOOP["2. analyze_loop 子图（工具调度 / HITL interrupt / 纯 Python Closure Gate）"]
        SYNTH["3. synthesize_and_render（证据冻结 / 数值核验 / Jinja2 渲染）"]
        PLAN --> LOOP --> SYNTH
    end

    subgraph L2["Layer 2: 6 个最小正交原子工具（与诊断方法论解耦，见 02 分册）"]
        T_CALC["计算与时序原语（inspect_schema / compute_stats / analyze_series）"]
        T_VIEW["呈现与溯源原语（plot_scatter 纯散点 HTML / drilldown_and_sql / search_knowledge）"]
    end

    subgraph L1["Layer 1: 极速数据底座（见 01 分册）"]
        ETL["零硬编码动态表头 + C 级短行预扫 + DuckDB 两趟向量化 ETL + 多进程并发"]
        DB["分源主表/长数组附表 Parquet + DuckDB 安全视图（union_by_name）+ SQLite 元数据"]
        ETL --> DB
    end

    L4 --> L3
    LOOP --> L2
    L2 --> L1
    SYNTH -.->|"触达边界 / 违背物理预期"| CODE
    CODE -.->|"离线写入带源码行号的字典与规则"| L2
```

### 工程目录结构

```text
srs-agent/
├── pyproject.toml                       # 依赖锁定（uv / poetry）
├── .env.example                         # 公司内部模型 API、预算与 Windows 路径配置
├── docs/                                # 本套模块化设计说明书（00 ~ 03）
├── knowledge_assets/                    # 权威知识源（Git 管理）
│   ├── field_catalog/                   # 按 source_type 命名空间隔离的字段字典
│   │   ├── _concepts.yaml               # 8 个系统坐标、物理角色本体与第一性原理因果图
│   │   ├── l1_srs/v1.yaml               # L1 SRS 字段语义、data_level、哨兵值与源码引用
│   │   └── l2_537/v1.yaml               # 预留：Phase 5 接入 L2 537
│   ├── domain_relations.yaml            # 无线先验联动规则与物理硬边界
│   ├── playbooks/                       # 声明式诊断剧本（YAML）
│   ├── features/                        # 特性规则（如 spf_rules.yaml）
│   └── cases/                           # 人工固化的图文案例包（CASE_ID/case.md + images/）
├── src/srs_agent/
│   ├── config.py                        # Pydantic Settings 配置加载
│   ├── schemas.py                       # 4 套核心跨层契约 + sanitize_json_value 清洗器
│   ├── llm/client.py                    # 内部 OpenAI 兼容 API 适配、JSON 降级与超时重试
│   ├── data/                            # [Layer 1] input_resolver / header_norm / time_align / etl_srs / workspace / metrics / waveform
│   ├── tools/                           # [Layer 2] registry / inspect_schema / compute_stats / analyze_series / plot_scatter / drilldown_and_sql / search_knowledge
│   ├── knowledge/                       # [Layer 2] catalog / store / playbook / crystallizer
│   ├── agent/                           # [Layer 3] graph / gate / verifier / code_handoff / prompts/
│   ├── reporting/                       # [Layer 3] chart_html / renderer / templates/
│   └── app/                             # [Layer 4] cli / chat_shell / streamlit_app
├── evals/                               # [Layer 4] golden_dataset.jsonl / assertions / judge / run_eval
├── tests/                               # 各层独立单元测试
└── workspace_storage/                   # 运行时产物目录（不入 Git）
```

## 4. 四套核心跨层数据契约（`schemas.py`）

各模块间严禁私自透传未校验的裸字典或数据库游标，统一通过以下 4 个 Pydantic v2 模型交接：

```python
class RunMount(BaseModel):
    run_id: str
    experiment_id: str
    arm: Literal["A", "B", "SINGLE", "BATCH"]
    repetition: int = 1
    input_paths: list[str]                # 同时支持单/多文件路径与文件夹路径混合配置
    source_types: list[str] = ["L1_SRS"]

class AnalysisContext(BaseModel):
    """1. 固定请求与挂载范围（进入图后不可变）"""
    analysis_id: str
    question: str
    runs: list[RunMount]
    scope: ScopeFilter                    # cell_key / crnti / segment_id / resourceId / radio_slot 或 HTML 框选区间
    primary_grain: Literal["record", "resource", "segment", "window", "segment_window", "change_point"]
    matched_playbook_id: str | None
    execution_mode: Literal["PLAYBOOK", "EXPLORATORY"]
    analysis_depth: Literal["OBSERVE", "DIAGNOSE"]   # OBSERVE 仅描述趋势/突变防加戏；DIAGNOSE 允许二阶归因
    subject_assertion: str | None = None             # 如 USER_ASSERTED_SINGLE_SUBJECT（多 CRNTI 联合单主体）
    budget: BudgetConfig                  # max_steps / max_seconds / max_model_calls

class ToolArtifact(BaseModel):
    """2. 不可变工具产物（散点/大表“一拆为三”绑定同一 artifact_id）"""
    artifact_id: str
    tool_name: str
    evidence_type: str
    grain: str
    coverage_status: Literal["complete", "partial", "assumed_complete", "unknown"]
    query_fingerprint: str                # 精确指纹（含全部参数，用于缓存复用）
    semantic_fingerprint: str             # 语义指纹（剥离 bin 宽/limit/SQL 写法，防换 bin 空转）
    parquet_path: str | None              # 全量原始明细落盘（DuckDB 毫秒回查源）
    chart_html_path: str | None           # 独立 WebGL（Scattergl）交互式 HTML 路径（不限制点数）
    sha256: str
    row_count: int
    summary_dict: dict[str, Any]          # 紧凑摘要（入口强清洗，仅含 JSON 原生类型）
    sample_rows: list[dict[str, Any]]     # 最多 6 条覆盖样例（入口强清洗）
    units: dict[str, str]
    limitations: list[str]
    # 强约束：@field_validator("summary_dict", "sample_rows", mode="before") 自动执行 sanitize_json_value()

class GoalItem(BaseModel):
    goal_id: str
    description: str
    required_evidence_types: list[str]
    status: Literal["PENDING", "VERIFIED", "BOUNDARY_REACHED", "UNRESOLVED"]
    supporting_artifact_ids: list[str] = []
    boundary_reason: str | None = None

class AgentState(TypedDict):
    """3. LangGraph 主图状态（只存引用与小摘要）"""
    context: AnalysisContext
    goals: list[GoalItem]
    artifacts: list[ToolArtifact]
    messages: Annotated[list[BaseMessage], add_messages]
    step_count: int
    rejected_count: int
    stop_reason: str | None
    is_frozen: bool
    needs_code_handoff: bool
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

### 4.1 全链路 JSON 边界清洗与类型安全契约（防 `Decimal / NumPy / NaN` 崩溃）

DuckDB 聚合返回 `decimal.Decimal`、NumPy 返回 `np.float32 / np.int64`、`float('nan') / float('inf')` 会导致标准 `json.dumps` 崩溃或内网 OpenAI 网关报 `400`。系统立**三道架构防线**彻底根治：

1. **源头收敛**：Layer 1 ETL 落盘 Parquet 时显式 `TRY_CAST` 为 `DOUBLE / FLOAT / BIGINT / INTEGER`，禁止写入 `DECIMAL` 列。
2. **单一入口收口**：在 `ToolArtifact` 上通过 Pydantic v2 `@field_validator("summary_dict", "sample_rows", mode="before")` 挂载递归清洗器 `sanitize_json_value()`：`Decimal → float`、`np.integer/floating/bool_/ndarray → 原生 int/float/bool/list`、`NaN/Inf/pd.NA → None`、`datetime/Timestamp → .isoformat()`、`Path/UUID → str`。确保非 JSON 原生类型物理上无法进入 `AgentState` 与 `SqliteSaver`。
3. **出口兜底**：全项目禁用裸 `json.dumps`，统一使用 `safe_json_dumps(..., allow_nan=False)` 或 Pydantic v2 原生 `model_dump_json()`。

## 5. 分阶段实施路线图与跨模块交付门禁

| 阶段 | 负责分册 | 核心交付物 | 跨模块交付门禁 |
| --- | --- | --- | --- |
| **Phase 1：数据底座与核心工具（无 LLM）** | `01` + `02` | 极速向量化 ETL、无硬编码动态表头、长数组附表、全量 WebGL HTML 图表、6 维波形特征与核心分析工具 | 34 文件（6.4 GB）多进程入库达分钟级；大小写重名零碰撞；短行/流控/覆盖/1023→0 回卷/`Decimal+NaN` 序列化/`a2 vs b2` 召回单测全绿 |
| **Phase 2：LangGraph 核心闭环与 CLI** | `03` | 内部 API 适配、3 节点主图、`run_safe_sql`、Playbook 加载、确定性 Closure Gate、数值核验与 Jinja2 报告 | 跑通 A/B、突变、非零占比、指标联动 4 类问句；Mock 早停被 Gate 准确驳回；`SqliteSaver` 断点恢复通过 |
| **Phase 3：混合检索、自进化与工作台** | `02` + `03` | 分源过滤 SQLite FTS5 + 向量检索、HITL `interrupt`、`FACT_ONLY` 与 `crystallize_experience`、Streamlit 工作台 | 未知问题走探索模式只交数据；HTML 框选两段区间驱动定向深挖；固化新 Playbook 后二次提问自动命中 |
| **Phase 4：Eval 评测与 Code Agent 协同** | `03` | 20～30 条 `golden_dataset.jsonl`、确定性断言 + LLM-as-a-Judge + Tracing、`code_handoff.py` | 产出量化评测基线（数字零幻觉率、Gate 拦截率、子群召回率、耗时与 Token） |
| **Phase 5：多源扩展（接入 L2 537）** | `01` + `02` | `l2_537/v1.yaml`、`l2_537.parquet`、带前缀 `v_segment_window` 与 DuckDB `ASOF JOIN` | 零重构接入双源且表头零冲突；100% 通过多源规范 11 文件黄金算例 |
