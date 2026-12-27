# 服务运行说明

本次完整数据集在 Windows + Docker Desktop 验证。这里的命令连接已装载的服务，不会自动创建或下载数据库。数据和凭据需另行配置，Mac 本地部署尚未验证。

## 统一网页

在仓库根目录使用已安装依赖的 Python 执行 `python tools/serve_web.py`，默认网页为 http://127.0.0.1:8088，A/B/C 服务地址分别为 8001/8002/8003。可用 `ENGINE_A`、`ENGINE_B`、`ENGINE_C` 环境变量覆盖地址，`WAREHOUSE_DIR` 指向完整 Parquet 目录以显示数据概览。

网页仅调用三端 HTTP API，读取的仓库清单与验收 JSON 仅用于展示；缺少数据库时真实查询显示离线。静态验收证据不是在线查询结果。

## 三端入口

- A：安装 `requirements.txt` 和 `python/relational/requirements.txt`，配置 `PGHOST`、`PGPORT`、`PGDATABASE`、`READER_USER`、`READER_PASSWORD`；在 `python/relational` 执行 `python -m uvicorn warehouse.package_api:app --host 127.0.0.1 --port 8001`。
- B：Spark 4.0 与 Java 环境、完整数据和优化表准备完毕后，配置 `WAREHOUSE_DIR`、`OPTIMIZED_DIR`，执行 `python python/spark/server.py`。优化结构构建入口为 `python/spark/optimize.py`。
- C：Neo4j 数据装载完毕后，配置 `NEO4J_URI`、`NEO4J_USER`、`NEO4J_PASSWORD`、`NEO4J_DATABASE` 和 `WAREHOUSE_DIR`，执行 `python python/graph_c/api.py`。当前优化统计的就绪报告读取 `/runtime/query-repair-graph.json`，容器须提供该挂载路径；构建入口为 `build_query_stats.py`、`build_review_days.py`、`verify_query_stats.py`。

`requirements-services.txt` 列出运行服务用到的额外 Python 依赖。`Dockerfile`、`runtime_entry.py` 保留本次 B/C 使用的 Spark 镜像构建方式；代码、数据、优化表、报告和凭据的容器挂载仍需配置，不是完整的一键部署。

## 本次测量的资源边界

Spark 前四组实验为 2 GB 堆、16 个 shuffle 分区；单片评分为 4 GB 堆、64 分区和容器本地临时目录，每一对基础/优化写法的配置相同。不能把不同配置之间的耗时当作统一资源下的横向排名。详细配置、SQL、每轮耗时和执行计划保存在 `artifacts/performance-20261227/`。
