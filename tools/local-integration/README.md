# 本机装载与复测脚本

这些是本次完整数据集实际使用的准备、装载、统计更新、验收和成对测量脚本。文件名保留原有技术标识；项目以一个完整数据集交付。

脚本原来位于工作区 `outputs/integration/`，依赖同一工作区中的本机虚拟环境、`baseline-20261226`、`p4-release-20261227` 等历史目录和已有数据；它们不是克隆仓库即可执行的跨平台一键安装器。需按 `p4_release.py` 和 `run_service.py` 配置目录及数据库，不能对共享数据库直接盲目重跑装载。

- 准备、装载：`prepare_p4_release.py`、`export_p4_a.py`、`load_p4_a.py`、`p4_spark_delta.py`、`p4_graph_delta.py`。
- 统计刷新：`finalize_p4_a_metadata.py`，以及源代码内的 Spark 优化表和 Neo4j 统计构建脚本。`repair_a.sql` 是原始一次性建表修复 SQL，重复执行前必须检查目标表。
- 核对与验收：`verify_p4_queries.py`、`verify_p4_expected_a.py`、`verify_p4_equivalence.py`、`verify_p4_web.py`、`finalize_p4_acceptance.py`。
- 成对实验：`benchmark_p4_a.py`、`p4_paired_bc.py`、`merge_spark_rating_retry.py`、`publish_paired_bc.py`。B/C 测量脚本在容器使用 `/app/python`、`/dataset`、`/runtime` 挂载。

现有数据已完成装载；使用已有服务演示网页时无需重新运行 ETL 或装载。代码中读取的 `.env` 仅存在本机，不包含在 Git 仓库。
