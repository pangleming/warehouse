# A：运行与交接手册

## 已配置本机

```powershell
cd relational
docker compose start database
.venv\Scripts\python.exe -m uvicorn warehouse.package_api:app --host 127.0.0.1 --port 8001
```

已有8001服务时不要重复启动。查询与性能页`http://127.0.0.1:8001/performance`，接口文档`/docs`，契约`/contract`，数据范围`/metadata`。数据库15433由独立容器承载，不与其他项目15432混用。

## 新机器准备

源码目录为 `relational/`。将同版本的 13 张 Parquet 表和 `_manifest.json` 放到整合仓库的 `data/full/warehouse/`。集成验收使用 `relational/integration/dataset-lock.json` 记录的快照。运行凭据及数据库卷在本机配置。

```powershell
cd relational
python -m venv .venv
.venv\Scripts\python.exe -m pip install --no-cache-dir -r requirements-lock.txt
.venv\Scripts\python.exe -m warehouse.provision
```

provision为本机生成随机`.env`，创建独立容器和装载/查询账号。PGPORT、compose默认均为15433；已有卷必须配套原凭据，不会自动重置密码。若端口占用，先在`.env`设置新PGPORT，再重建本项目容器映射。不要删除数据卷来处理普通启动问题。

Parquet导出还需要pyarrow，绘图需要Matplotlib。当前原机器使用Anaconda中已有版本，通过`python -s`避开用户级NumPy覆盖。其他机器可在独立环境安装兼容pyarrow和Matplotlib后使用同一命令；具体记录在package-lock/阶段说明，首次导入不应依赖原机器D盘绝对路径。

```powershell
python -s -u -m warehouse.prepare_package
.venv\Scripts\python.exe -u -m warehouse.load_package
.venv\Scripts\python.exe -m warehouse.verify_package
.venv\Scripts\python.exe -m warehouse.optimize
.venv\Scripts\python.exe -m warehouse.verify_advanced
.venv\Scripts\python.exe -m uvicorn warehouse.package_api:app --host 127.0.0.1 --port 8001
```

## 验收和接口交接

```powershell
# 另开终端
.venv\Scripts\python.exe -m pytest -q
.venv\Scripts\python.exe -m warehouse.smoke_package
.venv\Scripts\python.exe -m warehouse.smoke_advanced
.venv\Scripts\python.exe integration/check_backend.py --url http://127.0.0.1:8001 --engine opengauss --output output/contract-verification.json
```

发给B/C的是integration交接包及同版本数据；对方按其实际服务地址运行独立脚本。测试A通过不代表B/C通过。接口版本和源快照有改动时先更新契约/样例并通知组员，不各自改变计数口径。

## 失败与恢复

- 数据库未启动：检查Docker Desktop和`docker compose ps`，再启动本项目database。
- API不可用：查看`runtime/package-api.stderr.log`，确认数据库15433和当前`.env`。
- 输入指纹不一致：停止对比，核对源文件，使用新版本/命名空间；不要绕过校验。
- 装载中断：同一源包重跑load_package，复用已完成表检查点。
- 422：检查该query_id允许参数；404：区分未知电影与合法空结果。
- 503：数据库不可用或连接池忙；504：查询超时。保留request_id定位日志，禁止用0毫秒替代错误。

停止API使用其运行终端Ctrl+C；停止数据库使用`docker compose stop database`。默认本机监听，跨机器访问和浏览器跨域须经小组明确配置。
