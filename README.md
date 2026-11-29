# 5G NR SRS 基带智能诊断 Agent 系统（v4.5）

面向无线基带研发与测试工程师的本地智能诊断工具，首版（Phase 1）聚焦单源 `NR_SRS.*.csv`（4,186 列 TLV 宽表）高性能流式数据底座、全量离线 WebGL 溯源图表与确定性诊断工具链，并在数据模型、时间轴与命名空间上原生预留多源（L2 537 等）零重构扩展位与 Code Agent 协同接口。

## 核心设计文档与权威资产

- 详细设计说明书（v4.5 最终开发归档版）：[5g_srs_agent_v4_design_spec1.md](5g_srs_agent_v4_design_spec1.md)
- L1 SRS 权威字段字典（4,186 列实测契约）：[knowledge_assets/field_catalog/l1_srs/v1.yaml](knowledge_assets/field_catalog/l1_srs/v1.yaml)
- 物理角色与第一性原理本体：[knowledge_assets/field_catalog/_concepts.yaml](knowledge_assets/field_catalog/_concepts.yaml)
- 无线先验联动与物理硬边界：[knowledge_assets/domain_relations.yaml](knowledge_assets/domain_relations.yaml)
- SPF 特性生效拆解规则：[knowledge_assets/features/spf_rules.yaml](knowledge_assets/features/spf_rules.yaml)
- 授权实测样例：[NR_SRS_05-26_17-22-05.csv](NR_SRS_05-26_17-22-05.csv)

## 本地环境与快速开始（Windows PowerShell）

项目根目录已配置基于 Python 3.12 的 `.venv` 虚拟环境：

```powershell
cd D:\Project\TryTry\srs-agent

# 查看命令帮助与版本
.\.venv\Scripts\srs-agent.exe --help
.\.venv\Scripts\srs-agent.exe version

# 1. 流式导入实测样例并查看 Schema 与覆盖窗口画像
.\.venv\Scripts\srs-agent.exe ingest .\NR_SRS_05-26_17-22-05.csv --experiment demo --run sample_01
.\.venv\Scripts\srs-agent.exe inspect --run sample_01

# 2. 扫描突变点并生成独立离线 WebGL (Scattergl) 全量折线图（双击输出的 .html 即可浏览器打开）
.\.venv\Scripts\srs-agent.exe changepoints --run sample_01 --metric taValue

# 3. 双指标联动分析与 3 级预期标尺校验
.\.venv\Scripts\srs-agent.exe coupling --run sample_01 --metric-x TA --metric-y usrRsrp

# 4. 非零占比 / SPF 生效比例多粒度统计与未生效原因拆解
.\.venv\Scripts\srs-agent.exe activation --run sample_01 --metric codeUsrSpfFlag --feature spf

# 5. 毫秒级单点或框选区间原始宽表回查
.\.venv\Scripts\srs-agent.exe explain --record-id 1000000001
```

## 开发检查与自动化测试

```powershell
# 代码静态检查
.\.venv\Scripts\ruff.exe check --no-cache src tests

# 运行功能单元测试
.\.venv\Scripts\pytest.exe -m "not benchmark" -p no:cacheprovider

# 运行 >200MB 宽表导入 + 10万点 WebGL 图表 + <100ms 回查基准验收
.\.venv\Scripts\pytest.exe tests/test_scale_benchmark.py -s -p no:cacheprovider
```
