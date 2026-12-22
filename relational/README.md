# A：openGauss 关系型数仓最小流程

**当前完整导航与启动方式：[START_HERE.md](START_HERE.md)。** 以下保留历史样例阶段说明。

**当前入口已更新：使用用户提供的 Parquet 包，见 [第二步装载说明](docs/step2-package.md)。**
复杂查询、分区、预聚合及性能实验已实现，见 [第三步验收](docs/step3-performance.md)。打开 [查询与性能页面](http://127.0.0.1:8001/performance) 可查看数值、图表并执行查询。
当前数据库端口为 `15433`，HTTP 入口为 `warehouse.package_api:app`，查询数据为 `warehouse-20261215`。
以下第一阶段记录仍保留，旧示例需要改用当前数据库端口，且不可与新 API 同时占用 8001。

第一阶段目标：固定已有 ETL 基线，将 3 部电影的商品版本和评论装载到真正的 openGauss，通过 `http://127.0.0.1:8001` 查询版本和评分，并与基线逐项核对。

## 范围与数据口径

- 输入：`../shared-data-packages/baseline-v1/data/target/amazon_movies.db`，只读访问。
- 基线 SHA256：`40edadb624654c98e167593929047a27049e731c52efa7cde5aa017c2310676e`。每次导出均完整重算后核对。
- 样本固定为 Carousel、White Oleander、Bandits；接口 `scope=pilot_3_movies`。
- 3 个作品、9 个商品、328 个用户、857 条逻辑评论、859 条原始评论映射。
- 仅唯一 `single` 商品映射计入作品评分；合集、未确认关系不分摊评分。发现歧义直接停止装载。
- `fact_review` 每行一条 canonical 逻辑评论，原始重复观测保存在 `review_source_map`。
- 上映年份和日期精度原样保留；`dim_date` 是 **UTC 评论日期**，不能用于假装具备完整上映日期。
- 本阶段不包含全量迁移、人物/类型模型、分区、优化前后实验或性能结论。

## 运行

在 PowerShell 中执行，Docker Desktop 需已启动：

```powershell
cd D:\learning\Database\relational
python -m venv .venv
.venv\Scripts\python.exe -m pip install --no-cache-dir -r requirements-lock.txt

# 生成随机本地密码并启动独立数据库，创建装载账号和查询账号
.venv\Scripts\python.exe -m warehouse.provision

# 完整校验基线、导出固定样本，约读取 20 GB 文件
.venv\Scripts\python.exe -m warehouse.prepare

# 在单个事务中建表、装载、核对并授权只读查询
.venv\Scripts\python.exe -m warehouse.load

# 重复运行相同输入时核验已有数据，不产生重复记录
.venv\Scripts\python.exe -m warehouse.load

# 在当前终端启动接口；另开终端执行 smoke
.venv\Scripts\python.exe -m uvicorn warehouse.api:app --host 127.0.0.1 --port 8001
```

```powershell
cd D:\learning\Database\relational
.venv\Scripts\python.exe -m pytest -q
.venv\Scripts\python.exe -m warehouse.verify_database
.venv\Scripts\python.exe -m warehouse.smoke
```

打开 [接口文档](http://127.0.0.1:8001/docs)。`GET /metadata` 提供样本电影 ID、输入校验值和数量。

```powershell
$requestBody = @{
  query_id = 'movie_rating'
  params = @{movie_id = 'mov_12dc8313e263d19c24db89bb'}
} | ConvertTo-Json
Invoke-RestMethod -Uri http://127.0.0.1:8001/query -Method Post -ContentType 'application/json' -Body $requestBody
```

将 `query_id` 改成 `movie_versions` 可查询版本。只接受注册的查询，全部参数绑定；未知电影返回 404，未知查询或参数返回 422。API 使用只读数据库账号、连接池和 15 秒语句超时。

## 环境与隔离

- 数据库：`enmotech/opengauss:6.0.0`；运行后应在 `output/environment.json` 中保存实际镜像 digest 和数据库版本。
- 容器：`amazon-movie-a-db`，Compose 项目：`amazon-movie-a`。
- 数据库只绑定 `127.0.0.1:15432`；API 只绑定 `127.0.0.1:8001`。
- 数据库命名空间：`dw_a_pilot`。所有源数据库和其他 Docker 项目均不修改。
- Docker 内存约 8 GiB：本样例配置 `max_process_memory=3GB`、`shared_buffers=256MB` 和较小的 MOT 内存/恢复线程数；添加 `SYS_NICE` 以允许 MOT 恢复线程设置调度策略，未开启全特权模式。全量实验前需要重新规划并记录资源。
- `.env` 是随机生成的本地凭据，已忽略，不提交或共享；`a_loader` 拥有自己的 schema，`a_reader` 仅获得查询权限。
- 停止数据库用 `docker compose stop`，恢复用 `docker compose start`。不要删除命名卷，卷保存已装载数据。
- 若端口冲突，需要同时调整 `compose.yaml`、`.env` 或 API 启动端口，以及客户端地址。
- 锁定文件和依赖列表可提交；包含正文的 `output/pilot.json` 不提交。`.env` 丢失后，不能指望新生成密码自动覆盖已有数据库账号。

## 模型与证据

- [DDL](sql/01_pilot.sql)、[ER 图](docs/model.md)。源自然 ID 保持不变，便于与 B/C 系统核对。
- `output/baseline-lock.json`：已验证基线、样本范围、导出数量。
- `output/load-verification.json`：装载数量、三部电影评分/版本核对、重跑状态。
- `output/api-verification.json`：实际 HTTP 返回、数量与评分核对、无效参数验证。
- `output/database-verification.json`：真实 COPY 特殊字符往返、主键拒绝重复、查询账号禁止更新。
- `requirements-lock.txt`：实际验证环境的精确依赖版本。

计时 `execute_fetch_ms` 覆盖数据库执行和完整获取结果；`service_ms` 还包括连接获取、元数据/电影存在性查询与事务结束，不包含 ASGI 调度和 JSON 序列化。当前小样本耗时仅用于验证计时字段，不用于三引擎性能比较。

## 后续扩展

这一流程通过后，再接入完整维度/事实、人物与类型桥接、全量装载和共同查询协议。当前装载器仅接受固定样本快照，不提供偷偷替换已有不同版本数据的行为。它通过事务回滚处理失败，相同 payload 可幂等重跑；后续全量装载需要另外实现分批检查点。

参考：[镜像说明](https://github.com/enmotech/enmotech-docker-opengauss)、[openGauss COPY](https://docs.opengauss.org/en/docs/latest/sql_reference/copy.html)。
