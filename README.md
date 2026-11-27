# BesaMaster

面向 Windows 的 5G NR SRS 基带诊断工具，计划支持本地 CSV 分析、证据溯源及内部模型 API。

已实现 CSV/Parquet/SQLite 数据闭环、TLV 流控过滤、独立离线图表、条目级非零占比、描述性 A/B、突变候选和局部时滞联动，以及自然语言计划 → 本地工具 → 证据核验 → 事实报告。段级规则、物理结论和多源功能仍受 [待确认业务事项](docs/pending-decisions.md) 限制。

## 设计资料

- [原始设计 v4.3](5g_srs_agent_v4_design_spec.md)
- [设计评审与待确认事项](docs/design-review-v4.3.md)
- [样例接入记录与已确认口径](docs/sample-intake.md)
- [开发计划与里程碑](docs/development-plan.md)
- [规模与离线交互实测](docs/performance-baseline.md)

设计文档已同步默认流控、30 kHz、重复列取首列及 TLV 裁剪边界。其余评审事项按开发阶段处理。

## 开发启动

本批以 Windows + Python 3.12 验证。在仓库根目录执行（PowerShell）：

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.lock
.\.venv\Scripts\python.exe -m pip install --no-deps --no-build-isolation -e .
.\.venv\Scripts\srs-agent.exe --help
.\.venv\Scripts\srs-agent.exe --version
```

`requirements.lock` 固定本批实际解析的运行、开发及构建依赖；支持环境为 Python 3.12 / Windows。数据层使用 DuckDB、PyArrow 和标准库 SQLite，图表使用 Plotly；Agent 依赖后续引入。

## CSV 预检

```powershell
.\.venv\Scripts\srs-agent.exe inspect .\NR_SRS_05-26_17-22-05.csv
.\.venv\Scripts\srs-agent.exe inspect .\NR_SRS_05-26_17-22-05.csv --output .\workspace_storage\profile.json
```

默认输出摘要；`--json` 输出含全部原始列位置的详细 JSON，`--output` 保存详细 JSON（拒绝覆盖现有文件）。编码默认先尝试 UTF-8-SIG，再尝试 GBK；可用 `--encoding gbk` 显式指定。没有 SCS 参数时按 30 kHz 处理，`--scs-khz 60` 等显式冲突会报错。

当前样例输出 97 条记录、4186 个原始列位置、3933 个首列逻辑字段；逻辑字段中 3822 个全空，111 个有值。CRNTI 无空值；跨小区出现一次负 slot 增量，各小区内部没有倒退。此命令不进行实际裁剪、哨兵转换、单位推断或 SFN 展开。

## 导入、查询与回查

```powershell
.\.venv\Scripts\srs-agent.exe ingest .\NR_SRS_05-26_17-22-05.csv --experiment demo --run sample-01
.\.venv\Scripts\srs-agent.exe inspect --run sample-01
.\.venv\Scripts\srs-agent.exe query --run sample-01 --cell 2 --metric usrRsrp
.\.venv\Scripts\srs-agent.exe explain --run sample-01 --record-id <query返回的record_id>
```

工作区默认 `workspace_storage`，可通过 `.env` 中的 `SRS_WORKSPACE_DIR` 或命令的 `--workspace` 指定。离线数据命令不校验模型配置，也不请求模型。

- `ingest`：原始 CSV 按字节归档；仅首列业务字段进入 Parquet，非核心全空列裁剪但留痕。支持 `--arm A/B/SINGLE/BATCH` 和 `--repetition`。相同内容和解析配置在同一 run 重复导入不增加记录；可挂载到其他 run，同一 run 的实验属性不得静默更改。
- `query`：返回原始值的有限数值计数、最小值、最大值、算术均值，以及空值、缺列、解析失败、非有限值和流控排除计数。单位未确认，暂不换算线性功率或判断物理异常。`--file-id` 可缩小来源，`--crnti` 筛选 UE，`--limit 1..50` 控制溯源样本数量。
- `explain`：以 `file_id:逻辑记录号` 回查归档原始行，展示原始列序号、同名列选择、文本行起止及流控块边界；`--include-empty` 同时返回空字段。逻辑记录号从 1 开始且不含表头；带引号的多行字段有独立文本行坐标。
- 时间暂为每文件/小区的局部周期坐标；负增量另起 domain 并标记 ambiguous，不自动展开回卷。时间筛选需指定 `--domain-id`，再使用 `--start-slot` / `--end-slot`，采用左闭右开区间。不同文件的重叠事件尚不自动去重。

**TLV 流控规则**：同一文件内连续相同 `uwTtiCnt1` 为一个块。块内出现空 CRNTI 时，最后一条非空 CRNTI 记录及之后的记录均排除；空 CRNTI 行本身也不进入统计。全空块全部排除，无空值块不裁剪。被排除行仍保存在归档和审计表中。受影响块中的已保留样本可做描述性统计，但覆盖标记仍为 partial，不据此输出精确总体比例。

工作区包含 `catalog.sqlite3`、`assets/`（原始 CSV、数据/块审计 Parquet、哈希清单）、`artifacts/`（查询结果与参数、规则版本、证据绑定）和 `staging/`。SQLite 事务提交前的文件不对查询可见；失败重试不会把未登记资产加入结果。失败留下的 staging/未登记资产暂保留，自动垃圾回收后续实现。查询和回查每次均核验完整资产哈希；同一 Workspace 对象按需维护最多 4 个文件的稀疏文本位置索引，减少重复 CSV 扫描。新 CLI 进程需重新建立索引。200 MB 文件实测回查 P95 约 341 ms，尚未达到 <100ms。

## 离线图表

```powershell
.\.venv\Scripts\srs-agent.exe chart --run sample-01 --cell 2 --metric usrRsrp
.\.venv\Scripts\srs-agent.exe chart --run sample-01 --cell 2 --crnti 57086 --metric usrRsrp
```

打开返回的 `html_path` 即可离线查看，全部脚本内联，不调用模型或 CDN。图表命令与 query 共用 `--file-id`、`--domain-id`、`--start-slot`、`--end-slot` 范围和 TLV 过滤。

- 点击点显示原始文件、逻辑记录号、小区、UE 和数值，可复制 `explain` 命令；需激活虚拟环境，或将复制命令中的 `srs-agent` 替换为 `.\.venv\Scripts\srs-agent.exe`。
- 框选后可下载精确记录 ID 的 JSON，或复制按实体拆分的左闭右开时间窗查询。时间窗会包含区间内未被框选的其他数值，不能替代精确记录集合。
- 每份产物含 `chart.html`、完整已绘制序列 `series.parquet` 和带输入/输出哈希的 `manifest.json`。原始全部数据仍在 assets 中；manifest 分开记录流控、非数值、无效时间的未绘制数量。
- 仅同文件/domain/小区/UE、源记录相邻且间隔不超过 `--max-gap-slots`（默认 1）时连线；流控影响和无效点处断线。不对齐不同 domain，不做降采样。超过 `--max-points`（默认及上限 500000）时要求缩小范围；当前实测规模为 100000 点。

`srs-selection.v1` JSON 含 `artifact_id`、`run_id`、`metric`、`mode: record_set`、`record_ids` 和 `windows`。当前支持导出供审计；应用内自动接收选区留到工作台阶段。

## 条目级非零占比

```powershell
.\.venv\Scripts\srs-agent.exe nonzero --run sample-01 --cell 2 --metric usrRsrp
```

使用精确十进制原始值判断非零，支持与 query 相同的文件/小区/UE/局部时间范围。输出 TRUE、FALSE、UNKNOWN、流控剔除及原因计数，满足 `observed = TRUE + FALSE + UNKNOWN + excluded_flow`。已知样本分母为 TRUE+FALSE；全空或缺列时返回未知而非 0%。有未知值或流控影响时不提供完整观测范围占比。按文件/小区分组并保留样本 record_id；数字非零不等同业务生效，段级和物理规则见 [待确认清单](docs/pending-decisions.md)。

## 描述性 A/B 对比

```powershell
.\.venv\Scripts\srs-agent.exe ingest .\local_data\a.csv --experiment exp1 --run a1 --arm A --repetition 1
.\.venv\Scripts\srs-agent.exe ingest .\local_data\b.csv --experiment exp1 --run b1 --arm B --repetition 1
.\.venv\Scripts\srs-agent.exe compare --run-a a1 --run-b b1 --metric preSinr --stratify-metric usrRsrp --bin-width 5
```

重复 `--run-a` / `--run-b` 可比较多轮；要求同一实验、正确 arm、每组 repetition 唯一。分片应挂载到同一 run；拒绝跨比较 run 重复挂载同一源文件，以免重复计数。输出每轮和每组的原始值均值/分位数、按记录加权与各轮等权结果、小区构成、按小区及可选原始值桶的共同支持对比，以及探索性差异排名。

`--min-samples` 默认每侧至少 5 个有效样本；稀疏/未知分层不进入共同支持，但保留在组总体审计中。分桶用 `floor(raw_value / bin_width)`，桶区间左闭右开；不推断物理单位。结果仅为描述性差异，不给显著性、置信区间或因果结论。最多 20 个 run、总计 20 万条观测，超限要求缩小小区/UE 范围，不自动采样。

## 突变候选与指标联动

```powershell
.\.venv\Scripts\srs-agent.exe changes --run sample-01 --cell 2 --metric usrRsrp --window 5 --min-delta 3
.\.venv\Scripts\srs-agent.exe coupling --run sample-01 --cell 2 --metric usrRsrp --metric-y preSinr --third-metric srsUeNiDb --max-lag-slots 4
```

`changes` 按同文件/domain/小区/UE 的连续片段输出均值/分位数、按实际 slot 回归的斜率、跳变/振荡、IQR、连续性摘要，以及窗口均值变化和孤立尖峰候选。阈值为显式原始值工程参数，不是显著性或物理阈值。默认只连接相邻原始记录且 slot 间隔 ≤1 的点；可通过 `--max-gap-slots` 明确放宽。样例采样稀疏，默认可能没有足够连续点；无候选不等于没有异常。

`coupling` 仅在同实体连续片段内精确 slot 配对，计算含并列秩处理的 Spearman 及局部时滞扫描；正 lag 表示 X(t) 与 Y(t+lag)。重复实体时间点全部排除，缺测/流控影响处断开，不插值。常量或不足 `--min-pairs` 的输入为未知；第三指标提供同时刻的描述性对照。最佳时滞是探索结果，不代表因果或通过物理预期校验。所有事件/配对均保留记录 ID，结果保存为不可变证据。

## 模型配置

沿用 Analysis-Helper 的 `LLM_*` 环境变量：复制 `.env.example` 为本地 `.env`，设置 provider、base URL、model 和 key。操作系统环境变量优先于 `.env`。模型配置仅由模型命令加载，不影响离线预检。

参考项目实际使用 OpenAI 兼容 `/chat/completions` 接口及 `glm-5.3-flash`。`bigmodel_glm53flash` 能力配置仅允许对应端点/模型，携带 `thinking` 和 `reasoning_effort`；其他服务可留空能力配置。真实凭据只保存在本地 `.env`，不提交。

```powershell
.\.venv\Scripts\srs-agent.exe model-check
```

该命令发送固定的 `{"ok":true}` 合成探测，不发送 CSV。适配器包含总调用预算、单次请求超时、有限重试、响应大小限制和脱敏错误。Agent 使用已验证的 JSON 计划路径；未启用原生 tool_calls。

## 自然语言分析与恢复

```powershell
.\.venv\Scripts\srs-agent.exe ask "统计 usrRsrp 原始值非零占比，绘制图表，只描述事实" --run sample-01 --cell 2
.\.venv\Scripts\srs-agent.exe ask "比较 preSinr 的 A/B 原始值差异" --run-a a1 --run-b b1
.\.venv\Scripts\srs-agent.exe cancel <job_id>
.\.venv\Scripts\srs-agent.exe resume <job_id>
```

模型只接收问题、已固定的范围、run 元信息和有界字段目录，不发送原始记录或数据数值。JSON 计划最多 4 个步骤，仅允许 query/nonzero/compare/changes/coupling/chart，不能指定文件路径、SQL、代码或越出给定 run。通用数值阈值随证据记录；不以模型意见覆盖业务规则。

每个步骤在独立本地子进程执行，默认总预算 180 秒（`--budget-seconds 1..600`），含模型请求/重试和工具执行。`jobs/<job_id>/state.json` 保存计划、来源快照、指纹、已消耗时间与证据哈希。取消会终止当前工具；恢复复用已核验结果和剩余预算，已发布但未完成回执的工具也复用同一产物 ID。异常退出后的未记账时间保守计入预算；预算耗尽需创建新任务，不会自动重置。单任务 SQLite 锁避免并发重复执行。

`report.html` 由程序直接从已核验的证据渲染，数字不经过模型改写。Gate 检查工具版本、scope、参数、单位、流控政策、来源、哈希和非零分母守恒。`VERIFIED_FACTS` 仅指已计算观测事实；空分母、常量联动或不足连续点为 `INDETERMINATE`，不算完成物理诊断。报告统一为 FACT_ONLY；`NEEDS_EXPERT` 保留必要业务确认，失败、预算耗尽、无进展都有明确停止状态。

本轮使用直接 Python 状态机实现三阶段和恢复，尚未引入 LangGraph、自由探索 SQL、RAG Playbook 或模型自由撰写结论。模型可提出补充信息建议，但不能标记 Goal 完成。无效计划不执行；同一任务最多允许两次规划调用（通过 resume 重试）。

## 本地工作台

```powershell
.\.venv\Scripts\srs-agent.exe serve
```

打开终端输出的 `http://127.0.0.1:8765`。支持选择/导入 CSV、选择轮次与小区/UE、手动运行六类工具、自然语言分析、查看任务和报告、取消/恢复，以及直接打开交互图表。手动工具使用相同的证据与恢复链路，不需要模型配置。

内嵌图表框选后，左侧可对**精确记录集合**重新统计；服务端核对原图 HTML/Parquet 哈希和选中 ID 归属，重算半开窗口，不信任浏览器传来的窗口。结果独立保存为 selection.v1 证据。已有独立图表需重新生成才带工作台回调；离线打开仍支持复制命令和 JSON 下载。

工作台仅监听本机 IPv4，校验 Host/Origin 和写请求 token，最多同时运行两个分析。可用 `--workspace` 和 `--port` 指定本地工作区与端口；Ctrl+C 关闭时取消运行任务。当前页面显示最近 50 个任务；上传暂存于工作区 uploads，未自动清理。页面不提供模型密钥输入或远程部署入口。

## 案例草稿、审核与检索

```powershell
.\.venv\Scripts\srs-agent.exe case-draft --job-id <job_id> --title "案例标题" --conclusion "人工结论与成立条件"
.\.venv\Scripts\srs-agent.exe case-history <case_id>
.\.venv\Scripts\srs-agent.exe case-review <case_id> --revision 1 --decision approve --reviewer "审核人" --note "审核依据"
.\.venv\Scripts\srs-agent.exe knowledge "usrRsrp"
```

工作台也可从当前报告创建草稿、查看历史、审核和检索。草稿绑定已验证的任务证据；只有人工显式 `approve` 后才进入 FTS5/字面关键词检索。`reject` 驳回草稿，`revoke` 撤回已通过案例；审核必须带当前 revision，避免覆盖并发修改，历史版本不删除。

检索严格按 `source_type` / `source_version` 过滤，排除证据或原始来源损坏的案例。自然语言任务最多引用三个已审核案例，固定引用版本，仅作为规划上下文，不作为当前数据的证明。模型工具表不包含草稿审核能力，不自动创建或批准业务规则。当前未接入向量检索，也不把经验文本自动变成可执行物理规则。

## 源码排查交接与端到端评测

```powershell
.\.venv\Scripts\srs-agent.exe handoff --job-id <job_id> --note "需要源码侧核实的问题"
.\.venv\Scripts\python.exe scripts/evaluate.py --output workspace_storage/eval-new
```

工作台也可从当前报告下载交接 ZIP。包内包含 scope、来源快照、未确认问题和逐项 SHA-256 绑定的 JSON 证据；不附带原始 CSV、完整绘图序列或凭据。未提供基带源码时明确标记 NOT_PROVIDED，不生成虚构文件/行号或根因。

`tests/golden/cases.json` 有 26 个合成用例，经过持久化计划、真实本地工具子进程、证据核验和报告链路；覆盖三值/流控、缺测、极小非零、突变正反例、间隔、常量、重复时间、已知时滞、A/B 构成偏差及非法计划。评测不请求模型，已加入 Windows CI；输出目录需尚不存在。结果见 [评测基线](docs/evaluation-baseline.md)。真实业务验证仍需 [待确认资料](docs/pending-decisions.md)。

## 开发检查

```powershell
.\.venv\Scripts\python.exe -m ruff check src tests scripts
.\.venv\Scripts\python.exe -m ruff format --check src tests scripts
.\.venv\Scripts\python.exe -m pytest -q
```

Windows CI 使用锁文件安装并执行相同检查。模型单测全部使用模拟传输，不需要密钥，不会请求真实服务。受限 Windows 沙箱可能阻止 asyncio 创建本地 socketpair；此时需在允许本地套接字的环境运行模型测试。若系统临时目录权限冲突，可加 `--basetemp workspace_storage/test-<新的唯一名称>`；该目录必须专用于测试，因为 pytest 会清理它。

## 数据与提交边界

本地原始采集数据放在 `local_data/`，运行结果放在 `workspace_storage/`，两者均不入 Git。API 密钥仅存于本地 `.env`；可公开的合成测试数据后续放入 `tests/fixtures/`。

用户授权的样例 `NR_SRS_05-26_17-22-05.csv` 单独纳入版本管理，保留原始内容。重复表头的业务读取规则为选择最前列；其他根目录 NR_SRS CSV 仍默认忽略。

仓库名为 BesaMaster，Python 包名为 `srs_agent`，命令名为 `srs-agent`，与设计中的命令约定保持一致。

## 首个可验收里程碑

已跑通：导入当前授权样例 → 保存原始坐标与质量信息 → 按小区/UE 查询和绘图 → 点击/框选定位 → 回查原始记录。TLV 裁剪规则已确认并完成边界测试；200 MB 导入和 10 万点离线交互已实测。精确跨周期时间展开、独立覆盖窗、段级口径和字段单位仍待后续完善；完整阶段与验收标准见开发计划。
