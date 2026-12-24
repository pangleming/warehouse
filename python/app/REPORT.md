# 电影数据仓库 Web 应用 · 应用层报告

## 一、目标与边界

本应用是**纯查询编排层**，回答一个问题：同一批业务问题，在 openGauss / Spark / Neo4j 三种引擎上分别怎么查、跑多快、结果是否一致。

硬性边界（贯穿全部实现）：

- **不直读 parquet，不做本地计算**。任何一行结果都必须来自 A / B / C 三端 HTTP 服务。
- 某端没有语义等价的查询时，如实返回「该端不支持」，**不用近似查询冒充**。
- 三端服务未启动时，应用照常运行，只显示该端离线，不抛错、不兜底造数。

## 二、系统结构

```
浏览器 (127.0.0.1:8088)
        │  静态页面 + JSON API
        ▼
python/app/server.py          纯标准库 HTTP，无第三方 Web 框架依赖
        ├── catalog.py        54 个统一查询 → 三端原生查询映射
        ├── engine_remote.py  三端适配器 + 健康探测 + 参数翻译 + 响应归一化
        └── web/              index.html / app.js / style.css，原生 JS 无构建
        │
        ├── A  openGauss  POST http://127.0.0.1:8001/query   {query_id, params, variant}
        ├── B  Spark      POST http://127.0.0.1:8002/query   {query_id, params}
        └── C  Neo4j      GET  http://127.0.0.1:8003/query/<name>?k=v
```

选择标准库 `ThreadingHTTPServer` 而不是 FastAPI：目标机器只需 Python，无需安装任何包，演示环节少一个失败点。

## 三、统一查询目录（54 条）

`catalog.py` 按 `queries.md` 的编号组织 54 条查询（T 时间 / M 名称 / D 导演 / A 演员 / R 关系 /
G 类型 / V 评价 / C 组合 / L 溯源），每条都映射到三端原生查询名；某端没有语义等价实现时为 `None`，
前端显示「不支持」，不用近似查询冒充。

逐条的原生查询名、实测行数与耗时见 [query-coverage.md](../../artifacts/query-coverage.md)，
原始证据见 [query-verify.json](../../artifacts/query-verify.json)。

覆盖统计（2026-12-22 对三端真实服务逐条实测）：

| 端 | 可支持 | 未覆盖 | 说明 |
|---|---|---|---|
| A · openGauss | 52 / 54 | V03、L01 | 独有字段血缘与评论溯源 SQL；无文本情感、无 ETL 分层 |
| B · Spark | 51 / 54 | M08、L06、L07 | 独有 VADER 文本情感与治理漏斗；Spark 视图未暴露字段/评论血缘表 |
| C · Neo4j | 52 / 54 | V03、L01 | 独有图上的组合爆炸查询；无文本情感、无 ETL 分层 |

**54 条全部至少一端可用**；**三端都能跑的有 49 条**（除 V03、M08、L06、L07、L01 之外），
是固定参数做三端横向对比的可信样本。未覆盖的 5 个格子不是「没写查询」，而是该端数据层里根本没有
这份信息：VADER 情感分只在 B 端 UDF 里算过，ETL 各阶段原始留存只在 B 端分层数据里，字段/评论血缘
只有 A 的数仓视图与 C 的图节点持有。

## 四、应用层接口

| 方法 | 路径 | 用途 |
|---|---|---|
| GET | `/` `/static/*` | 前端页面与静态资源 |
| GET | `/api/meta` | 查询目录 + 三端健康状态 + 数仓行数概览 |
| GET | `/api/engines` | 强制重新探测三端（前端「刷新状态」用） |
| POST | `/api/query` | 执行一次统一查询，返回三端各自结果 |
| GET | `/api/evidence` | 读取三端已落盘的基准/证据 JSON，供性能页展示 |

`POST /api/query` 请求体：

```json
{ "query_id": "R05", "params": { "genre": "Action", "min_reviews": 1, "limit": 10 } }
```

响应中每端一个结果对象，状态取 `ok / unsupported / offline / error / skipped` 之一：

```json
{
  "query_id": "R05",
  "results": {
    "A": { "status": "ok", "rows": [], "row_count": 10, "wall_ms": 12.4,
           "engine_ms": 8.1, "native_query": "actor_combinations",
           "native_params": { "genre": "Action", "combination_size": 3, "min_reviews": 1, "limit": 10 } },
    "B": { "status": "offline", "reason": "服务未启动（URLError: Connection refused）" },
    "C": { "status": "unsupported", "reason": "该端没有语义等价的查询" }
  }
}
```

## 五、三端适配：差异与处理

三端不是同一套协议，应用层做了四类适配：

### 1. 传输形态不同

A 与 B 是 `POST /query`，C 是 `GET /query/<name>?k=v`。适配器按端分发到 `_call_a / _call_b / _call_c`，对外暴露统一结构。

### 2. 响应体字段不同

| 端 | 耗时字段 | 行数字段 | 说明 |
|---|---|---|---|
| A | `timing.execute_fetch_ms` / `timing.service_ms` | `returned_rows` | 完整契约体，含 `semantics`、`possibly_truncated` |
| B | `elapsed_ms` 或 `timing.*` | `returned_rows` / `row_count` | 兼容两种写法 |
| C | `elapsed_ms`（含 Bolt 往返） | `row_count` | 无 service 层计时 |

归一化后每个端都有 `rows / row_count / wall_ms / engine_ms` 四个可比字段，同时保留 `native_query / native_params` 便于讲清「同一问题在三端是怎么写的」。

### 3. 参数名与主键不同

同一个业务参数在三端叫法不同，且 A 端部分查询只接受 IMDb 主键：

| 业务参数 | A | B | C |
|---|---|---|---|
| 片名 | — | `title` | `title` |
| 电影主键 | `movie_id`（tconst） | — | — |
| 人名 | — | `director` / `actor` | `name` |
| 人员主键 | `person_id`（nconst） | — | — |

因此目录对这类查询同时暴露 `title` 与 `movie_id`（或 `name` 与 `person_id`），在表单里标注「哪一端用哪个」。这是三端接口设计差异的直接体现，也是应用层存在的理由。

字数型参数（`combination_size`、`has_positive_score`）用字面量固定传入，不做用户暴露。

### 4. 参数校验规则不同

- A 端 pydantic 用 `extra='forbid'`，且字符串参数 `min_length=1`。适配器在翻译阶段剔除全部空字符串与 `None`，避免把用户留空的选填项传下去。
- 参数映射的判定依据是「该查询是否声明过这个参数名」，而不是「本次是否传了值」。否则用户把可选参数留空时，参数名本身会被当成字面量传下去（本实现开发期确实出现过这个问题，已修复并回归验证）。
- C 端 `field_lineage` 的 `field` 参数不能为空，目录中已标注。
- 必填参数为空时应用层直接返回 400，不把错误透传到后端。

## 六、启动与演示

```bash
cd python
python3 -m app.server                 # 默认 http://127.0.0.1:8088
PORT=9000 python3 -m app.server       # 换端口
ENGINE_A=http://10.0.0.2:8001 python3 -m app.server   # 三端不在本机时改地址
```

启动时会打印三端探测结果：

```
电影数据仓库应用已启动: http://127.0.0.1:8088
  A · openGauss 关系型      在线  opengauss
  B · Spark 分布式          离线  URLError: <urlopen error [Errno 61] Connection refused>
  C · Neo4j 图数据库         在线  neo4j
```

演示顺序建议：

1. 打开 `数仓概览`，讲 13 张表的行数（movie 45,517 / product 173,120 / movie_person 781,252 / review 22,152）。
2. 切到 `查询台`，按左侧九类目录逐类点开：时间 → 名称 → 导演 → 演员 → 关系 → 类别 → 评价 → 组合 → 溯源。
3. 重点演示 R03 / R04 / R05（三端全支持），展示同一业务问题在三端耗时差异与 `native_query` 差异。
4. 演示 C03（A 端独有）、V02（B 端独有）、D02 与 L11（C 端独有），讲「为什么这类查询只有这个引擎做得动」。
5. 切到 `三端性能证据`，展示各端已落盘的基准 JSON（A 的 baseline/optimized 对比、B 的优化前后、C 的 PROFILE db hits）。

## 七、验证记录

| 项目 | 方式 | 结果 |
|---|---|---|
| 后端语法 | `py_compile` 三个模块 | 通过 |
| 目录加载 | `/api/meta` | 54 条查询、9 个分类、13 张表行数正常返回 |
| 三端全量验收 | `python/app/verify_queries.py` | 54 条 × 三端逐条实跑：A 52、B 51、C 52 通过，49 条三端全覆盖 |
| 三端调度 | 临时桩模拟 A/C 协议 | T01/T02/R03/R05/L06/V03/C03/M02 均正确路由到对应原生查询 |
| 参数翻译 | C03 传空 `actor_id` | 空值被剔除，未把参数名当字面量传下去 |
| 必填校验 | L11 不传 `review_id` | 返回 400「参数 review_id 为必填项」 |
| 未知查询 | `query_id=Z99` | 返回 404 |
| 前端渲染 | 浏览器实测 | 引擎状态标签、左侧目录、三端结果卡片、数据表格、数仓概览均正常 |
| 三端离线降级 | 关闭全部服务 | 应用正常运行，页面显示三端离线，不报错 |

> 说明：调度逻辑最早用**临时协议桩**验证过；三端真实服务在 8001/8002/8003 起来之后，已用
> [verify_queries.py](verify_queries.py) 对 54 条查询逐条实跑，证据落盘在 `artifacts/query-verify.json`。

## 八、已知限制

1. **B 端 HTTP 壳已补齐**：`python/spark/server.py`（端口 8002），`POST /query` 直接调 `queries.run()` / `lineage.run()`，`GET /health` 不触发 Spark 启动（首个查询才拉起 SparkSession，冷启动约 20 秒），因此探活不会超时。
2. **三端耗时不可直接横向比较**。A 的 `engine_ms` 是 SQL 执行时间，C 的 `elapsed_ms` 含 Bolt 往返，B 是 Spark 作业的 execute+collect 时间。前端同时展示 `wall_ms`（客户端往返）与 `engine_ms`，并保留 `native_query` 供解释差异。
3. **49 条查询三端全支持**，未覆盖的 5 条（V03、M08、L06、L07、L01）是该端数据层里没有这份信息，不是漏写；报告里如实呈现，不用近似查询替代。
4. **评论覆盖面天然受限**。A/C 装载有商品页匹配的评论 5,393,448 条（B 保留全量 7,880,399 条），仅覆盖已爬取商品集；L03 专门用于展示这一覆盖率边界。
5. **网页快照溯源存在登记缺口**。`source_record` 已全量登记（`source_html_limit=0`），但部分早期 ASIN 的 `product.source_record_id` 为空，L05 会返回 `lineage_status=missing_source_record`，这不代表没爬过网页。
6. **A 端的聚合口径比 B/C 窄**。A 沿用 `title_type='movie'`（34,714 部）过滤，B/C 覆盖全量 45,517 部，所以 G01/G02/D04/A04 这类计数 A 会偏小；这是数据口径差异，已在每条查询的 `note` 里写明。
