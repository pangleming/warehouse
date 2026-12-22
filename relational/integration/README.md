# 发给 B/C：统一接口参考 v1.0.0

这是 **A 已实现并验收的参考契约，待 B/C 接受和联调**。B/C 尚未完成，因此这里没有声称三系统已联调通过，也不提供虚构的 Spark/Neo4j 结果或耗时。

## 先看哪些文件

| 文件 | 用途 |
|---|---|
| `contract-v1.json` | 接口版本、16类查询、参数/默认值、输出类型、排序、统计口径 |
| `fixtures-v1.json` | A真实执行得到的请求/响应和错误样例；rows可以作为同快照对账参考 |
| `dataset-lock.json` | 当前数据指纹、13张源表SHA256、质量限制和源处理参数 |
| `openapi-a.json` | A实际OpenAPI，供前端和客户端生成工具使用；动态行字段以contract为准 |
| `engines.example.json` | A/B/C地址配置，当前仅A已实现 |
| `check_backend.py` | 独立兼容性检查，除了httpx不依赖A工程或数据库 |
| `IMPLEMENTATION.md` | 后端适配顺序和查询语义 |

## 最小实现

端口按分工为A=8001、B=8002、C=8003。统一实现：

```text
GET  /health     准备就绪才返回 status=ok，engine为opengauss/spark/neo4j
GET  /metadata   dataset_version、fingerprint、scope、contract_version及数据范围
GET  /queries    查询能力表，包含required_parameters/defaults/ordering/variants
GET  /contract   返回contract-v1.json对应契约
POST /query      接收相同请求，执行自己的存储引擎并返回相同业务结果
```

基线是同一逻辑查询的正确实现，不要求B/C复制A的SQL或物理模型。16类都应支持baseline；optimized由各引擎按实际实现声明，未实现的优化不得静默改跑baseline。未完成查询返回501和`NOT_IMPLEMENTED`，兼容性检查会报告失败，不能算通过。

```json
{"query_id":"movie_filters","params":{"genre":"Action","min_reviews":1,"min_score":3,"limit":5},"variant":"baseline"}
```

成功响应保留 `rows`（对象数组）、`returned_rows`、`limit`、`possibly_truncated`、`timing.execute_fetch_ms`、`timing.service_ms`，并带上版本、引擎、数据指纹及request_id。响应头`X-Request-ID`必须与正文相同；`X-Contract-Version=1.0.0`。

错误保留`detail`，新增统一的`error.code/message/request_id`。422=INVALID_REQUEST、404=NOT_FOUND、409=CONFLICT、501=NOT_IMPLEMENTED、503=UNAVAILABLE、504=TIMEOUT、500=INTERNAL_ERROR。不要把数据库密码、连接串、堆栈放入响应。

## 数据与结果对齐

1. 使用相同13张源表，逐文件核对`dataset-lock.json`的SHA256；沿用其中的fingerprint，不因存入不同引擎而重新定义业务数据指纹。
2. movie_id=tconst，person_id=nconst，product_id=ASIN，reviewer_id沿用源包匿名ID。不可跨引擎重新编码这些ID。
3. 默认电影范围 `title_type=movie`；TV电影和video保留但不纳入默认电影统计。无映射不等于非电影。
4. 评论按源review逻辑记录计数。仅唯一、非合集标记、指向默认电影的商品映射才能用于作品评分；其他评论保留并排除作品评分。
5. 演员只取actor/actress，同一作品同一人去重；组合ID严格升序。导演演员按导演→演员方向，排除自配对。不要把全部工作人员当演员。
6. 平均分使用有效1～5分的score_sum/score_count；0个评分返回null。评分≥4仅为正面代理。NULL与0、空字符串、缺字段不同。
7. 时间窗口使用UTC评论时间、左闭右开。只有年份的上映信息不能扩成月日。星期为ISO 1～7。
8. 按contract声明的顺序排序后再LIMIT。字符串ID/类型的排序须匹配固定快照中的字典序；年份NULLS LAST。人物、类型多值关联不得重复放大评论。
9. series_lineage只使用显式八部候选核心作品，人工确认仍待完成；已登记网页数0表示当前包来源缺失，不是证明没有网页。

## 跑兼容性检查

在交接目录执行，安装 `httpx>=0.27,<1`（A已使用0.29.0验证）：

```powershell
python check_backend.py --url http://127.0.0.1:8001 --engine opengauss --output check-a.json
python check_backend.py --url http://127.0.0.1:8002 --engine spark --output check-b.json
python check_backend.py --url http://127.0.0.1:8003 --engine neo4j --output check-c.json
```

脚本检查版本、指纹、目录、默认值、顺序、所有参考请求结果、字段类型、NULL、错误状态和计时字段；优化版本若在能力表中声明，也会核对业务结果一致。23个成功样例、6个错误样例不能覆盖全部参数空间；最终仍应执行三系统共同验收。

多台电脑运行时，`127.0.0.1`各指各的电脑，应把配置替换成实际可达地址。统一前端建议同源反向代理；不要假定不同端口自动允许浏览器跨域。A默认仅监听本机，如需供局域网访问，需要明确配置监听地址和网络访问范围。

## 性能比较

Spark必须在action/collect取回返回行后停止计时；不能只计惰性DataFrame/SQL计划创建。Neo4j要完整消费结果。共同计时范围为执行+收集返回结果，HTTP往返另行计时。

比较前先验结果一致，使用同一参数、同一limit、相同快照。记录各引擎硬件、缓存、并发及重复运行条件。服务不可达或未实现时显示“不可用/未实现”，不补0毫秒。当前A的benchmark.json只代表A内部优化实验，不是跨引擎排行榜。
