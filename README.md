# BesaMaster

面向 Windows 的 5G NR SRS 基带诊断工具，计划支持本地 CSV 分析、证据溯源及内部模型 API。

已完成第一批输入预检和模型接入：支持流式 CSV 列画像、重复表头首列选择、流控空值检测、30 kHz 局部时间检查，以及模型 JSON 连通性检查。Parquet/SQLite 导入、统计、图表及 Agent 尚未实现。

## 设计资料

- [原始设计 v4.3](5g_srs_agent_v4_design_spec.md)
- [设计评审与待确认事项](docs/design-review-v4.3.md)
- [样例接入记录与已确认口径](docs/sample-intake.md)
- [开发计划与里程碑](docs/development-plan.md)

设计文档已按用户确认更新默认流控与 30 kHz 口径，并纠正样例对应的字段名；其余评审建议仍待确认，业务功能尚未实现。

## 开发启动

本批以 Windows + Python 3.12 验证。在仓库根目录执行（PowerShell）：

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.lock
.\.venv\Scripts\python.exe -m pip install --no-deps --no-build-isolation -e .
.\.venv\Scripts\srs-agent.exe --help
.\.venv\Scripts\srs-agent.exe --version
```

`requirements.lock` 固定本批实际解析的运行、开发及构建依赖；支持环境为 Python 3.12 / Windows。后续按阶段引入 DuckDB、Plotly 和 LangGraph。

## CSV 预检

```powershell
.\.venv\Scripts\srs-agent.exe inspect .\NR_SRS_05-26_17-22-05.csv
.\.venv\Scripts\srs-agent.exe inspect .\NR_SRS_05-26_17-22-05.csv --output .\workspace_storage\profile.json
```

默认输出摘要；`--json` 输出含全部原始列位置的详细 JSON，`--output` 保存详细 JSON（拒绝覆盖现有文件）。编码默认先尝试 UTF-8-SIG，再尝试 GBK；可用 `--encoding gbk` 显式指定。没有 SCS 参数时按 30 kHz 处理，`--scs-khz 60` 等显式冲突会报错。

当前样例输出 97 条记录、4186 个原始列位置、3933 个首列逻辑字段；逻辑字段中 3822 个全空，111 个有值。CRNTI 无空值；跨小区出现一次负 slot 增量，各小区内部没有倒退。此命令不进行实际裁剪、哨兵转换、单位推断或 SFN 展开。

## 模型配置

沿用 Analysis-Helper 的 `LLM_*` 环境变量：复制 `.env.example` 为本地 `.env`，设置 provider、base URL、model 和 key。操作系统环境变量优先于 `.env`。模型配置仅由模型命令加载，不影响离线预检。

参考项目实际使用 OpenAI 兼容 `/chat/completions` 接口及 `glm-5.3-flash`。`bigmodel_glm53flash` 能力配置仅允许对应端点/模型，携带 `thinking` 和 `reasoning_effort`；其他服务可留空能力配置。真实凭据只保存在本地 `.env`，不提交。

```powershell
.\.venv\Scripts\srs-agent.exe model-check
```

该命令发送固定的 `{"ok":true}` 合成探测，不发送 CSV。适配器包含总调用预算、单次请求超时、有限重试、响应大小限制和脱敏错误。当前只实现 JSON 响应路径，未接入工具调用、Agent 或结构化恢复。

## 开发检查

```powershell
.\.venv\Scripts\python.exe -m ruff check src tests
.\.venv\Scripts\python.exe -m ruff format --check src tests
.\.venv\Scripts\python.exe -m pytest -q
```

Windows CI 使用锁文件安装并执行相同检查。模型单测全部使用模拟传输，不需要密钥，不会请求真实服务。受限 Windows 沙箱可能阻止 asyncio 创建本地 socketpair；此时需在允许本地套接字的环境运行模型测试。若系统临时目录权限冲突，可加 `--basetemp workspace_storage/test-<新的唯一名称>`；该目录必须专用于测试，因为 pytest 会清理它。

## 数据与提交边界

本地原始采集数据放在 `local_data/`，运行结果放在 `workspace_storage/`，两者均不入 Git。API 密钥仅存于本地 `.env`；可公开的合成测试数据后续放入 `tests/fixtures/`。

用户授权的样例 `NR_SRS_05-26_17-22-05.csv` 单独纳入版本管理，保留原始内容。重复表头的业务读取规则为选择最前列；其他根目录 NR_SRS CSV 仍默认忽略。

仓库名为 BesaMaster，Python 包名为 `srs_agent`，命令名为 `srs-agent`，与设计中的命令约定保持一致。

## 首个可验收里程碑

先交付工程环境、CSV 预检与已确认规则，再实现：导入当前授权样例 → 保存原始坐标与质量标记 → 按小区查询一项指标 → 回查原始记录。合成边界测试同步交付；流控裁剪、段级口径与字段单位的未决问题只阻塞相关功能。完整阶段与验收标准见开发计划。
