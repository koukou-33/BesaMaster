# 5G NR SRS 基带智能诊断 Agent 系统（v4.7）

面向无线基带研发与测试工程师的本地智能诊断系统，聚焦 `NR_SRS.*.csv`（4,186 列 TLV 宽表）高容错流式处理、全量离线 WebGL 溯源图表、三道防线 JSON 类型安全架构、LangGraph 确定性闭环诊断、混合检索经验飞轮与三层自动化评测，并原生具备多源（L2 537 调度跟踪）零重构扩展位与 Code Agent 双态协同接口。

## 必读文档与待确认决策清单

- **详细设计说明书（v4.7 实战数据流加固版）**：[5g_srs_agent_v4_design_spec_v47.md](5g_srs_agent_v4_design_spec_v47.md)
- **历史设计说明书（v4.5 基线归档）**：[5g_srs_agent_v4_design_spec1.md](5g_srs_agent_v4_design_spec1.md)
- **待确认决策与外部依赖交接总表**：[docs/DECISIONS_AND_USER_DEPENDENCIES.md](docs/DECISIONS_AND_USER_DEPENDENCIES.md)
- **24 条黄金评测集量化基线报告**：[docs/eval_baseline_report.md](docs/eval_baseline_report.md)
- **L1 SRS 权威字段字典（4,186 列实测契约）**：[knowledge_assets/field_catalog/l1_srs/v1.yaml](knowledge_assets/field_catalog/l1_srs/v1.yaml)

## 快速开始（Windows PowerShell）

```powershell
cd D:\Project\TryTry\srs-agent

# 0. 【最简推荐】唤起类 codeagent 的交互式自然语言对话框（免手动 ingest，自动识别路径与 UDT 重接拼接）
.\srsagent.cmd
# 进入 srsagent> 后直接输入：
#   我在D:/Tmp下放置了一份数据，是一个用户的所有数据，分析其TA在这段时间中的变化
#   /open    （一键在浏览器打开生成的全量 WebGL 交互折线图）
# 或单句直跑：
.\srsagent.cmd "我在D:/Tmp下放置了一份数据，是一个用户的所有数据，分析其TA在这段时间中的变化" --open-chart
# 或直接唤起图形化 Web 对话框：
.\srsagent.cmd --ui

# 1. 显式命令模式：混合容错流式导入（支持单文件、多文件、外场文件夹混合传入；自动去重、短行补空、坏行隔离与 PARTIAL_READY 故障隔离）
.\.venv\Scripts\srs-agent.exe ingest .\NR_SRS_05-26_17-22-05.csv --experiment demo --run sample_01
.\.venv\Scripts\srs-agent.exe inspect --run sample_01

# 2. 自然语言闭环诊断（未配置 .env 模型密钥时可加 --offline 走本地确定性编排）
.\.venv\Scripts\srs-agent.exe diagnose "分析 taValue 突变与窗口趋势" --run sample_01 --offline

# 3. 按 data_level 分线扫描突变并导出独立离线 WebGL (Scattergl) 全量折线图
.\.venv\Scripts\srs-agent.exe changepoints --run sample_01 --metric taValue

# 4. 毫秒级单点回查 (<100ms) 或框选区间一键深挖
.\.venv\Scripts\srs-agent.exe explain --record-id 1000000001
.\.venv\Scripts\srs-agent.exe deep-dive --run sample_01 --slot-range 987500:988000 --metric taValue

# 5. 分源强过滤混合知识检索、经验固化审核与 Code Agent 交接包导出
.\.venv\Scripts\srs-agent.exe search-kb "最大时延扩展 DS" --source-type l1_srs
.\.venv\Scripts\srs-agent.exe handoff --analysis <analysis_id> --note "排查高 RSRP 下 SINR 回落"

# 6. 启动本地 Streamlit 开发者诊断工作台
.\.venv\Scripts\srs-agent.exe workbench

# 7. 运行 24 条黄金评测集（三层防幻觉与子群召回断言）
.\.venv\Scripts\srs-agent.exe eval --output-dir .\workspace_storage\eval_run
```

## 开发规范与全量自动化测试

```powershell
# 静态检查
.\.venv\Scripts\ruff.exe check --no-cache src evals tests

# 全量功能、v4.7 实战容错与 JSON 类型安全回归单测
.\.venv\Scripts\pytest.exe -m "not benchmark" -p no:cacheprovider

# >200MB 宽表导入 + 10万点 WebGL 图表 + <100ms 单点回查压测
.\.venv\Scripts\pytest.exe tests/test_scale_benchmark.py -s -p no:cacheprovider
```
