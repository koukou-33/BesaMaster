# 单源首版验收记录

日期：2026-11-28。全部业务规则仍以已确认内容为限；本页记录真实执行结果。

- 黄金用例：26/26 通过，耗时 27.866 秒；Python 3.12.14 / Windows 11 build 26200。
- 完整自动化回归：117/117 通过，最终一轮耗时 51.61 秒；覆盖核心计算、异常路径、并发发布、接口和审核/交接。
- 覆盖链路：CSV 导入 → 固定范围和人工确定计划 → 独立工具子进程 → 来源/参数/哈希 Gate → FACT_ONLY HTML。每例模型调用数为 0，避免把模型随机输出作为数值断言基准。
- 覆盖场景：查询、三值非零、TLV 最后非空行排除、未知分母、精确极小非零、非法字段计划拒绝、阶跃/尖峰、无变化负例、时间缺口、实际 slot 斜率、正负相关、常量、重复时间、缺配对、已知时滞、A/B 原始差异和构成偏差。
- 模型联调：配置中的 OpenAI 兼容服务已对非零、突变、联动、A/B 合成问题生成可执行计划；本地工具结果经过 Gate。突变/联动试跑附带专家建议时保留 NEEDS_EXPERT。测试没有发送真实 CSV 或真实记录数值。
- 工作台：真实浏览器操作验证任务创建、完成报告、图表打开、20 点框选回传、选区均值 5、桌面/窄屏布局；草稿创建、历史查看、未审核检索隔离通过。HTTP 回归另验证上传、跨来源请求拒绝、报告哈希和显式审核流程。
- 安装包：wheel 包含图表和工作台模板。依赖一致性、Ruff 和语法检查通过。

原始评测摘要见 [evaluation-baseline.json](evaluation-baseline.json)。复现：

```powershell
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe scripts/evaluate.py --output workspace_storage/eval-new
```

每次使用新目录。浏览器复现脚本为 `scripts/check_chart.cjs` 和 `scripts/check_workbench.cjs`，需要已有 Playwright 与本地 Edge/Chromium；Python CI 不需要浏览器。

合成正确性验证不能代替真实基带业务验收，不证明物理根因或统计因果关系。当前宽表回查 P95 约 341 ms，详见性能基线。GitHub Actions 已配置；本轮未认证的 API 无法读取远端运行状态，因此不宣称远端 CI 已通过。
