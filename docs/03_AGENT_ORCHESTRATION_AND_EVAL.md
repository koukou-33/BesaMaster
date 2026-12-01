# 03. Agent 编排、诊断方法论（Playbook）、自进化与评测体系详细设计

版本基线：v5.1（Layer 3 & 4 独立子域详设：方法论全部外置，组合调用 Layer 2 极简工具）  
适用范围：`src/srs_agent/agent/`、`knowledge_assets/playbooks/`、`domain_relations.yaml`、`src/srs_agent/llm/`、`src/srs_agent/reporting/`、`src/srs_agent/app/`、`evals/`  
核心交付界面：组合调度 Layer 2 的 **6 个正交原子工具**，输出经核验的 **`FinalReport` + 独立散点 HTML 图表 + 自动化 Eval 评测基线**

## 1. LangGraph 三节点单向主图与双轨闭环

```mermaid
flowchart TD
    START([START]) --> PLAN["1. plan_and_scope\nRAG 匹配 Playbook 方法论 → 确定 Grain 与 Goal Ledger"]
    PLAN --> AGENT["2. analyze_loop：LLM 决策节点"]

    AGENT -->|"组合调用 Layer 2 6 个正交原子工具"| EXEC["执行工具 → 落盘三联 Artifact → 更新账本"]
    EXEC --> AGENT

    AGENT -->|"口径/对象歧义"| HITL["LangGraph interrupt()\n展示当前数据与选项，等待开发者确认"]
    HITL -->|"开发者回复或 HTML 框选区间后恢复"| AGENT

    AGENT -->|"调用 finish_analysis"| GATE{"确定性 Closure Gate\n（纯 Python 规则引擎，0 LLM 消耗）"}
    GATE -->|"驳回：缺 Playbook 声明的必查证据或下钻层级"| AGENT
    GATE -->|"放行：全部闭环 / 触达边界 / 探索结束 / 超预算"| FREEZE["冻结证据包（is_frozen = True）"]

    FREEZE --> SYNTH["3. synthesize_and_render\n结构化核验 → Jinja2 确定性渲染（CONCLUSIVE / FACT_ONLY）"]
    SYNTH --> END([END])
```

## 2. 诊断方法论外置化（Playbook YAML + 预期标尺）

Layer 2 工具不含任何业务排查套路；所有无线诊断方法论统一沉淀在 `knowledge_assets/playbooks/` 与 `domain_relations.yaml` 中，由 Agent 按需组合调用 6 个原子工具执行，并由 Closure Gate 确定性校验：

1. **L1 小区级（`drill_level='cell'`）**：调用 `compute_stats` + `plot_scatter` 锁定异常小区；
2. **L2 用户级（`drill_level='segment'`）**：若非全小区普发，下钻锁定 Top 贡献连接段；
3. **L3 资源级（`drill_level='resource'`）**：针对 `resource` 级指标下钻排查单天线/单轮发资源劣化；
4. **L4 频域位置级（`drill_level='freq_rb'`）**：若存在底噪抬升或 SINR 异常，继续下钻锁定具体 RB 区间（`freqUserRbStart..freqUserRbEnd`）。

## 3. 双轨闭环、纯 Python Closure Gate 与自进化飞轮

1. **双轨运行**：命中 Playbook 走【剧本轨道】（`PLAYBOOK`），未命中的全新问题走【探索轨道】（`EXPLORATORY`，有界探索 ≤ 5 步，无判据直接交付 `FACT_ONLY`）。
2. **双向防失控机制（既防偷懒早停，又防 Goal Creep / 换 bin 空转）**：
   * **分析深度分级（`analysis_depth`）**：`plan_and_scope` 严格区分 **`OBSERVE`**（如“TA 变化情况怎么样”——拿到全范围分段趋势、突变点与散点图即闭环，严禁模型擅自升级为根因排查）与 **`DIAGNOSE`**（用户明确追问原因或关联变化时才开启二阶下钻）；识别到“所有 CRNTI 为同一用户重复接入”时绑定 `subject_assertion = USER_ASSERTED_SINGLE_SUBJECT`，1 步联合查询全部接入段，杜绝逐个 CRNTI 轮询爆炸。
   * **达标即发收口信号 + 主动早停（Proactive Stop）**：每轮调 LLM 前，程序动态检查当前 `artifacts` 是否已覆盖所有 Goal 所需 `evidence_type`；一旦齐备，立刻向模型注入系统强提示要求下一步直接调用 `finish_analysis`；若在 `OBSERVE` 模式下仍继续发散查无关指标，编排层直接主动冻结放行。
   * **双层指纹语义判重（防“换 bin / 改写等价 SQL”空转）**：除精确 `query_fingerprint` 外，同步计算剥离了 `window_slots`（bin 宽）、`limit`、`bucket_edges` 等微调参数的 **`semantic_fingerprint`**（仅哈希 `tool_name + runs + scope + metrics + evidence_type + drill_level`）。若新查询命中已有 `semantic_fingerprint` 且未显著收窄时间范围（如收窄至原跨度 ≤ 30%）或切换新 `drill_level`，直接标为 `REDUNDANT_SEMANTIC_RETRY`（不计有效信息增量并累加停滞计数），阻断无意义换 bin 重查。
   * **Closure Gate 4 项硬检查（`gate.py`，纯 Python，0 LLM 消耗）**：① Goal 全覆盖（仅允许 `VERIFIED` 或 `BOUNDARY_REACHED`）；② `VERIFIED` 绑定真实 `artifact_id`；③ 【剧本轨道】核对 `required_steps` 与已触发的 `conditional_steps`；④ 连续 2 轮无新有效进展（含精确重复、语义重复或 Goal 覆盖度无新增）或超预算（默认 180 秒）时强制放行冻结，标为 `NO_PROGRESS / BUDGET_EXHAUSTED`。

## 4. Layer 3 & 4 独立验收门禁

| 验收项 | 强制断言 |
| --- | --- |
| **单向冻结与零幻觉** | 冻结后无工具绑定；故意篡改结论数字或单位时 `verifier.py` 100% 拦截并修复或降级 `FACT_ONLY` |
| **Closure Gate 拦截** | Mock LLM 仅算完整体均值就调 `finish_analysis`，Gate 100% 按 Playbook 驳回并指出缺失项 |
| **防空转与语义判重** | `OBSERVE` 类问题查齐证据后触发收口/主动早停；对同范围同指标仅换 `window_slots`（换 bin）重查被 `semantic_fingerprint` 准确识别为无信息增量并触发刹车 |
| **断点与 HITL 恢复** | `interrupt` 挂起后重启进程，从 `SqliteSaver` 恢复不丢 Artifact、不清零累计预算 |
| **方法论无代码自进化** | 未知问题输出 `FACT_ONLY`；经 `crystallize_experience` 写入新 Playbook 后二次提问自动命中，无需改工具代码 |
| **内部 API 容错** | Mock 非标准工具调用 JSON 或单次超时，适配层平滑回退或在预算耗尽时输出 `PARTIAL_BUDGET` 事实报告 |
