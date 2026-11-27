# BesaMaster

面向 Windows 的 5G NR SRS 基带诊断工具，计划支持本地 CSV 分析、证据溯源及内部模型 API。

当前处于仓库初始化和设计评审阶段，仅提供 Python 包骨架与 CLI 帮助/版本入口。ETL、分析工具、图表及 Agent 尚未实现。

## 设计资料

- [原始设计 v4.3](5g_srs_agent_v4_design_spec.md)
- [设计评审与待确认事项](docs/design-review-v4.3.md)
- [样例接入记录与已确认口径](docs/sample-intake.md)

设计文档已按用户确认更新默认流控与 30 kHz 口径，并纠正样例对应的字段名；其余评审建议仍待确认，业务功能尚未实现。

## 开发启动

需要可用的 Python 3.11 或更高版本。在仓库根目录执行（PowerShell）：

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e .
.\.venv\Scripts\srs-agent.exe --help
.\.venv\Scripts\srs-agent.exe --version
```

目前无第三方运行时依赖，构建使用 setuptools。后续按阶段引入 DuckDB、Pydantic、Plotly、Typer 和 LangGraph，并生成实际解析的依赖锁文件；当前未声称依赖已经锁定。

`.env.example` 是未来配置接口的占位说明，目前 CLI 不读取这些配置。

## 数据与提交边界

本地原始采集数据放在 `local_data/`，运行结果放在 `workspace_storage/`，两者均不入 Git。API 密钥仅存于本地 `.env`；可公开的合成测试数据后续放入 `tests/fixtures/`。

用户授权的样例 `NR_SRS_05-26_17-22-05.csv` 单独纳入版本管理，保留原始内容。重复表头的业务读取规则为选择最前列；其他根目录 NR_SRS CSV 仍默认忽略。

仓库名为 BesaMaster，Python 包名为 `srs_agent`，命令名为 `srs-agent`，与设计中的命令约定保持一致。

## 首个可验收里程碑

先确认真实 CSV 格式、流控规则、时间和覆盖语义，再实现：导入一份合成 CSV → 保存原始坐标与质量标记 → 查询一项指标 → 回查原始记录。边界测试与该里程碑同步交付。完整四场景分析、LLM 编排和工作台按后续阶段推进。
