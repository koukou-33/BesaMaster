# 开发自主决策记录与待确认依赖事项清单（v4.7）

本文档汇总了 `byAgyDev` 分支完成 **Phase 1 ～ Phase 5 非阻塞全栈开发与 v4.7 实战数据流加固** 期间所做的工程技术决策，以及后续投产实测前**需要你确认或提供外部输入**的具体事项。

---

## 一、已完成交付里程碑一览

| 阶段 | 核心能力状态 | 验证基准 |
| --- | --- | --- |
| **v4.7 实战数据流与 JSON 类型安全加固** | 已完成（单/多文件与文件夹混合展开 `input_resolver.py`、跨路径 SHA-256 幂等去重、单文件故障隔离与 `PARTIAL_READY`、4,186 列容错短行补空/超长截断/坏行隔离 `v_rejected_rows`、短行与 TLV 流控解耦、三道防线 JSON 类型消毒与全工程零裸 `json.dumps` 强制收敛、`deep-dive` 命令与多 `tool_calls` 兼容） | 混合输入/断电短行/断引号坏行/`Decimal`+`numpy`+`NaN`/`Inf` 全链路零崩溃回归验证通过 |
| **Phase 1：数据底座、全量 WebGL 图与核心工具** | 已完成（4,186 列流式 ETL、重复列隔离、全空列裁剪、长数组 `LIST<FLOAT>` 折叠、流控最后非空 `crnti` 截断、`radio_slot` 回卷展开、独立离线 `Scattergl` 图、8 个核心工具与 CLI） | 416.7 MB（10 万行 × 4,186 列）导入无 OOM；10 万点全量 HTML 流畅导出；单点 `explain` 回查 **P95 = `45.59 ms`（< 100 ms）** |
| **Phase 2：LangGraph 核心引擎与确定性闭环** | 已完成（3 节点单向主图、`SqliteSaver` 断点持久化、HITL `interrupt/resume`、4 类 YAML 剧本、纯 Python `Closure Gate`、单向冻结 `Verifier` 与 Jinja2 报告） | 4 大场景端到端闭环；Mock 偷懒早停 100% 驳回；捏造数值被拦截并安全降级 `FACT_ONLY_NEED_EXPERT` |
| **Phase 3：混合检索、经验飞轮与开发者工作台** | 已完成（按 `source_type` 强隔离的 SQLite FTS5 + 256 维本地向量 RRF 混合检索、6 维视觉对比无损降级、`DRAFT -> APPROVE / REVOKE` 乐观锁案例审核飞轮、Streamlit 四页签工作台） | `l2_537` 与 `l1_srs` 零跨源污染；未知问题固化新 Playbook 后免改代码二次提问自动命中 |
| **Phase 4：黄金评测体系与 Code Agent 协同** | 已完成（24 条 `golden_dataset.jsonl`、三层评测引擎 `evals/run_eval.py`、Code Agent 离线补丁校验导入与在线无敏感数据 ZIP 交接包） | **24 / 24（100%）通过**，零幻觉率、SQL 拦截率、分母守恒率、Gate 拦截率与 `a2 vs b2` 召回率均达 `100.0%` |
| **Phase 5：多源零重构扩展骨架（L2 537）** | 已完成非阻塞骨架（`multisource.py` 共享 8 个统一系统坐标、双侧先聚合再关联的防笛卡尔积带前缀视图 `v_segment_window`、因果 `available_slot <= decision_slot` 的 DuckDB `ASOF JOIN`） | 通过双源同名字段（`preSinr`）零冲突与零未来穿越单测 |

---

## 二、自主拍板的工程决策清单（均可配置调整，无需改代码）

以下实现细节在非阻塞前提下采用了稳健默认值，你若希望调整，直接修改 `.env` 或 `knowledge_assets/*.yaml` 即可生效：

### 1. 连接段切分与折线图断线“双阈值解耦”
- **决策**：
  - **连接段切分阈值** `SRS_SEGMENT_MAX_GAP_SLOTS=360000`（30kHz 下对应 **3 分钟 = 180 秒**，按你此前指示设定；如需改为 5 分钟只需在 `.env` 设为 `600000`），仅当超过该时长才判定为新用户会话 `segment_id`。
  - **视觉连线断开阈值** `SRS_CHART_LINE_BREAK_SLOTS=4000`（**2 秒**）：同一 `segment_id` 内若出现超过 2 秒的短时 DRX 空窗，仅在 WebGL 折线图插入 `null` 断开视觉连线，防止跨几秒空窗拉出虚假直线，但**不拆散该用户的连接段统计**。

### 2. 跨小区微乱序容忍与 `radio_slot` 环形相位展开
- **背景**：实测样例 `NR_SRS_05-26_17-22-05.csv` 中多小区共用缓存刷盘时存在数个 slot 的微小逆序（各小区内部严格递增）。
- **决策**：在 `time_align.py` 中使用环形有符号模差（容忍窗 `-400 slots = -200ms`）：
  - `1023帧/19时隙 -> 0帧/0时隙` 自动平滑进位 `+1 slot`；
  - 跨小区几 slot 微乱序保持在同一 `cycle_id`，绝不误判为 10.24s 回绕或时钟重置；
  - 同秒内负跳变超过 `400 slots` 或墙钟倒退超过 `2 秒` 时，自动切分新 `domain_id`；墙钟缺口 `> 6 秒` 时按粗时差推算跳过的完整周期整数倍 `k`。

### 3. `record_id` JS 安全整数编码
- **决策**：采用 `record_id = file_seq * 1_000_000_000 + file_row_id`（单文件最高支持 10 亿行，且恒小于浏览器 JavaScript `Number.MAX_SAFE_INTEGER = 2^53 - 1`），既避免浏览器点击 WebGL 数据点时发生 64 位整数精度截断，又支持在 `explain_result` 中 O(1) 反解目标 Parquet 文件实现 `< 50ms` 极速回查。

### 4. 模型 API 双路径自适应与无密钥离线保底
- **决策**：
  - `.env` 变量命名直接兼容 `E:\Project\Analysis-Helper`（支持单一 `LLM_MODEL` 或分节点 `LLM_MODEL_PLANNER / ANALYZER / SYNTHESIZER`）。
  - 请求时优先尝试原生 OpenAI `tool_calls`；若内网模型返回不支持则自动切换为 JSON-mode 并剥离 `<think>...</think>` 思维链标签。
  - 当未配置 API Key 或传入 `--offline` 时，自动回退至 `RuleGuidedFallbackModel` 确定性编排策略，保证离线环境所有 CLI、工作台与 CI 评测随时可用。

### 5. 内网零外部依赖的混合检索实现
- **决策**：在不依赖外部 Embedding 服务的前提下，使用 **SQLite FTS5 全文索引 + 256 维确定性词元与字符 2/3-gram L2 归一化哈希向量 + RRF（Reciprocal Rank Fusion）融合排序**，天然适配中英文无线术语混合召回，并在 SQL 层强制绑定 `source_type` 过滤。

---

## 三、待你确认或提供外部输入的依赖项（明日核查清单）

### 1. 【环境依赖】填入公司内部模型 API 凭据并实测在线模型表现
请在本地复制 `.env.example` 为 `.env`（已被 `.gitignore` 忽略，不会上传远端），填入内部接口参数：

```ini
LLM_BASE_URL=http://<内部兼容端点>/v1
LLM_API_KEY=<你的密钥>
LLM_MODEL=<模型名称，如 glm-5.3-flash / qwen / deepseek>
LLM_ENABLE_VISION=false
```

配置后执行以下两条命令验证真实模型链路：
```powershell
cd D:\Project\TryTry\srs-agent
.\.venv\Scripts\srs-agent.exe model-check
.\.venv\Scripts\srs-agent.exe eval --live-llm --output-dir .\workspace_storage\live_eval
```

### 2. 【业务/源码依赖】确认 `l1_srs/v1.yaml` 中 `unit: raw` 字段的基带源码定标系数
当前 [knowledge_assets/field_catalog/l1_srs/v1.yaml](../knowledge_assets/field_catalog/l1_srs/v1.yaml) 中以下字段的物理换算比例为 `scale: null, unit: raw`（运行时严格禁止自动换算米数或车速，Tier 1 物理硬边界处于保护性挂起 `RAW_UNIT_UNSCALED` 状态）：

| 字段名 | 列号 | 当前状态 | 需结合基带 C/C++ 源码确认的内容 |
| --- | ---: | --- | --- |
| `taValue` | 107 | `unit: raw, scale: null` | 1 个单位对应多少 $T_A$（30kHz 下标准 1 $T_A \approx 39.0625\text{ m}$）或采样点？源码文件与行号？ |
| `srsMaxTmDelay` | 494 | `unit: raw, scale: null` | 最大时延扩展单位是采样点、ns 还是 $\mu\text{s}$？定点小数位 `scale` 是多少？ |
| `kFactor` | 106 | `unit: raw, scale: null` | 莱斯 K 因子是线性值放大（如 `Q8`）还是 `0.1 dB` 步长？ |
| `userDopplerLevel` | 492 | `unit: raw, scale: null` | 各枚举整数对应的多普勒频偏 Hz 区间或车速档位定义？ |
| `bfGainNumerator / Denominator` | 451..458 | `unit: raw` | 分子分母是否为线性功率量纲，是否存在固定移位缩放？ |

**一键同步方式**：由你或只读 Code Agent 查明源码后，编写如下 `patch.yaml` 并执行导入命令即可自动更新字典并激活硬物理车速边界校验：
```yaml
source_type: l1_srs
format_version: v1
field_updates:
  taValue:
    unit: TaStep
    scale: 1.0
    code_ref: phy/srs/l1_srs_ta_est.c:218
  srsMaxTmDelay:
    unit: ns
    scale: 10.0
    code_ref: phy/srs/l1_srs_delay.c:145
```
```powershell
.\.venv\Scripts\srs-agent.exe import-catalog-patch .\patch.yaml          # 先预览 diff
.\.venv\Scripts\srs-agent.exe import-catalog-patch .\patch.yaml --apply  # 确认无误后写入
```

### 3. 【业务规则依赖】核对 SPF 特性生效前置条件是否完整
当前 [knowledge_assets/features/spf_rules.yaml](../knowledge_assets/features/spf_rules.yaml) 按优先级配置了 5 级未生效拆解链：
1. `srsSpfSwitch == 1`（小区总开关）
2. `codeUsrSpfSw == 1`（用户级开关）
3. `spfFreqEnFlag == 1`（频域使能标志）
4. `preSinr >= spfPreSinrThd`（历史预估 SINR 门限）
5. `preSinr >= spfPreSinr3D4DThd`（3D/4D 瞬时 SINR 门限）

**待你确认**：实际基带实现中，`codeUsrSpfFlag == 1` 是否还要求特定 `ueLayerNum`（如流数限制）、最小 RB 数（`freqUserRbNum`）或 `isAiranActInd`？若有，直接在 `spf_rules.yaml` 追加规则项即可降低 `residual_unexplained` 残余未解释比例。

### 4. 【多源数据依赖】Phase 5 实测 `L2_537` CSV 表头核准
多源接入引擎（[multisource.py](../src/srs_agent/data/multisource.py)）已实现 `v_l2_537_valid`、带前缀防笛卡尔积联合视图 `v_segment_window` 与因果 `ASOF JOIN`（`l1.radio_slot <= s537.radio_slot`）。
当你准备接入真实 L2 537 调度跟踪日志时，请提供一份脱敏 537 CSV 首行表头，对齐 [knowledge_assets/field_catalog/l2_537/v1.yaml](../knowledge_assets/field_catalog/l2_537/v1.yaml) 中的帧号、时隙号、C-RNTI 与吞吐量/MCS 列名即可直接联合分析。
