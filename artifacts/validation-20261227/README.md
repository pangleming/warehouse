# 完整数据集验收证据

本目录是 2026-12-27 在 Windows 本机三端运行后保存的 JSON 证据；当前部署状态以在线探活为准。

- `warehouse-manifest.json`：13 张公共 Parquet 表的数量、参数及来源清单；不含实际表文件。
- `final-acceptance.json`、`query-verification.json`：装载与 54 项目录查询验收。
- `result-equivalence.json`：四组统一电影类型统计同结果核对。
- `boundary-and-comparison-verification.json`：UTC 日期左闭右开边界及比较约束。
- `a-independent-reconciliation.json`：A 评论评分与源数据的独立核对。
- 原始逐次三端调用、状态、耗时和返回结构见上级 `query-verify.json`。

证据中的本机路径、历史版本标识和数据指纹用于溯源，换机器后不会指向本机文件。部分 JSON 引用的数据库备份、原始数据及运行日志没有上传。158 次支持调用通过，4 次明确不支持；同结果验证范围不代表所有参数都已做全面验证。
