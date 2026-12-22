# A：openGauss 关系型数据仓库

**最终交付入口：**[A存储设计](docs/final/A-storage-design.md)、[项目报告章节](docs/final/A-project-report.md)、[运行手册](docs/final/A-runbook.md)、[答辩提纲](docs/final/A-defense-notes.md)。给B/C的接口契约、真实样例和检查工具位于[integration](integration/README.md)，版本1.0.0，待B/C共同验收。

当前范围和剩余共同事项见 [A交接验收单](docs/final/A-acceptance.md)。

当前验收数据版本为 `warehouse-20261215`。把组内共享的 13 张 Parquet 表和 `_manifest.json` 放到仓库的 `data/full/warehouse/`，并使用 `integration/dataset-lock.json` 核对文件。导出脚本也支持旧版工作区的 `warehouse/` 目录。数据库端口为 `15433`，HTTP 端口为 `8001`。

[查询与性能页面](http://127.0.0.1:8001/performance)可以看图表和数值，并执行查询；[API文档](http://127.0.0.1:8001/docs)提供16类查询。服务未启动时按下文启动。

| 路径 | 用途 |
|---|---|
| `warehouse/` | Python代码：准备数据、装载、查询、API、优化、验收 |
| `sql/` | 样例、源表、数仓模型、优化和分区DDL |
| `docs/` | ER图、数据口径、阶段验收和运行说明 |
| `output/` | 结果、图表、实测记录，见 [结果索引](output/README.md) |
| `web/` | 查询与性能页面 |
| `tests/` | 单元测试 |
| `config/`、`compose.yaml` | 数据库资源与容器配置 |
| `runtime/` | 本机COPY中转文件、进程日志、诊断记录，不提交 |
| `.venv/`、`.env` | 本机依赖和凭据，不提交 |

`data/full/warehouse/` 存放 Parquet 数据，`relational/warehouse/` 存放 Python 代码。运行 `python -m warehouse...` 时先进入 `relational/`。

## 启动与验证

以下使用已准备好的本机环境，在PowerShell中执行：

```powershell
cd relational
docker compose start database
.venv\Scripts\python.exe -m uvicorn warehouse.package_api:app --host 127.0.0.1 --port 8001
```

如果服务已经在运行，不要再次启动。数据库容器为`amazon-movie-a-db`，凭据从本目录`.env`读取。

```powershell
# 在另一个终端从仓库根目录进入 relational
cd relational
.venv\Scripts\python.exe -m pytest -q
.venv\Scripts\python.exe -m warehouse.smoke_package
.venv\Scripts\python.exe -m warehouse.smoke_advanced
```

依赖锁定在`requirements-lock.txt`；Parquet导出和绘图使用本机Anaconda的pyarrow/Matplotlib，相关命令加`-s`。初次部署和重建流程见阶段说明。

## 阅读顺序

1. [第二步：提供数据包装载](docs/step2-package.md)：完整包范围、缺失来源、日期与电影筛选口径。
2. [当前ER模型](docs/package-model.md)：事实、维度、桥接表。
3. [第三步：复杂查询与性能验收](docs/step3-performance.md)：统计定义、优化、测试和边界。
4. [性能报告](output/benchmark-report.md)：七组查询的实测结果。

当前源包评论为22,152条样本，并非SNAP791万条全量。三系统协议对齐和完整网页证据仍需组内协作。只有上映年份的数据不补成完整日期；评分≥4代理不等于文本情感分析。

## 历史阶段

[第一步验收](docs/step1-acceptance.md)、[最小ER模型](docs/model.md)和README中的详细记录保留3部电影样例历史。`01_pilot.sql`、`prepare.py`、`load.py`及样例报告均继续保留；当前入口使用`package_api:app`。
