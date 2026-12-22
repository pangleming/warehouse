# 第三步验收：复杂查询、物理优化和性能展示

验收日期：2026-12-16。使用原 `warehouse-20261215` 快照；22,152 条评论中，12,130 条归属到 236 部默认范围的电影。没有增加合成评论或放大数据。

## 本次完成

接口从 9 类扩展为 16 类。在 `/query` 中新增 `variant=baseline|optimized`，仅七个新查询接受此选项；原查询继续使用 baseline 并保持响应字段兼容。

| query_id | 用途 | 参数 |
|---|---|---|
| movie_filters | 组合筛选、电影评分及评分代理正面评论 | title、genre、actor_id、director_id、year_from/to、min_score、min_reviews、has_positive_score |
| actor_collaborations | 演员合作作品数 | genre 可选、min_works 默认 2 |
| director_actor_collaborations | 导演与演员合作作品数 | genre 可选、min_works 默认 2 |
| actor_combinations | 指定类型下评论最多的二人或三人演员组合 | genre 必填、combination_size 为 2/3、min_reviews |
| review_window | 时间窗口评论统计 | date_from/date_to 必填，time_grain 为 year/month/quarter/weekday |
| classification_scope | 评论按商品映射作品类型分组 | 无 |
| series_lineage | 八部显式配置核心候选电影的版本和来源覆盖 | 无 |

所有查询支持 limit（1～1000），超出行数仅返回排序后的前 N 行，不代表完整结果已经返回。ID 使用 source 的 IMDb nconst/tconst；查询结果演员 ID 可与 `dim_person` 关联查姓名。

## 统计语义

- 演员集合仅使用 actor/actress，按 (作品, 人物) 去重；不是把全部工作人员当演员，也不把角色排序强行定义为“主演”。
- 演员合作每部作品计一次，二人/三人 ID 严格升序，排除自己与自己组合。导演演员可方向明确，排除同一人在同片兼任两种身份产生的自配对。
- 热门组合按其共同作品的逻辑评论数求和，一部共同作品贡献一次；组合涉及多部电影时先在作品层聚合评分，避免演员、类型关联放大评论数。只计具有评论的共同作品。
- `has_positive_score=true` 表示至少一条评分≥4 的有效评论，是评分代理，不是评论正文的情感分析。平均分只使用有效的 1～5 分，始终保留评分数和评分总和。
- 日期为 UTC 评论日期，窗口为 `[date_from,date_to)`。星期为 ISO 1=周一到7=周日。源数据只给上映年份，仍无法真实统计首映月份、季度或星期。
- 分类结果为 movie 12,130 条、tvMovie 586 条、video 106 条、unmapped 9,330 条。unmapped 不直接判为非电影，video 也不能自动等同 TV。此处是评论范围统计，不是全量 SNAP 的分类准确率。

## 物理优化

原始 `dw_a_v2` 保留为基础模型；额外建立 `opt_a_v2`：

1. `movie_rating`：逐作品评论数、有效评分数、评分总和、均分及≥4分评论数。
2. `movie_credit`：仅默认电影范围、按作品人物角色去重的 actor/director 投影，增加人物角色检索索引。
3. `review_partitioned`：按评论年份范围分区，范围来自实际数据 1998～2012，另有未知、早期、未来分区。本地分区索引支持日期范围。原 nullable date_key 保留，新增 partition_date_key 用 -1 表示未知日期，未伪造日期。
4. `review_unindexed`：仅用于隔离索引收益的实验副本，未删改基础模型的任何索引。

实际执行计划出现 Partition Iterator（Iterations: 1）和 Partitioned Index Scan，2011 窗口命中对应分区。本地基础索引日期扫描仍更快，说明裁剪成功不等于端到端耗时必然降低。

DDL：`sql/03_optimization.sql`、`sql/03_review_partitions.sql`。物化数据固定到输入 fingerprint，版本改变须以新命名空间重建，不自动混入旧快照。当前校验报告记录复用检查耗时，不能当作首次构建耗时。

空间记录见 `output/optimization-build.json`：评分表约 4.74 MiB，人物投影约 51.47 MiB，分区副本约 4.64 MiB，无索引实验副本约 3.36 MiB（系统函数返回值，包含对应索引）。空间换查询时间应在报告中同时说明。

## 实验与核验

七组查询各版本先预热一次，随后交替正反执行顺序，各测五轮。计时覆盖客户端 execute+fetchall，结果哈希在计时结束后计算。每轮均与基准结果对齐；EXPLAIN ANALYZE 单独运行并保存。

结果见 [性能报告](../output/benchmark-report.md)、[图表](../output/benchmark.png)。本次评分筛选约17.40倍、类型组合评分约11.92倍；演员合作约1.98倍、导演演员约2.90倍、二人热门组合约2.83倍、三人组合约3.04倍；年度分区约0.79倍，即比已有索引模型慢。以上是当前样本、本次机器和热缓存条件的实测，不是跨引擎或全量性能结论。

- `output/benchmark-runs.csv`：75 次原始计时（六组各两个版本，一组三个版本，各五轮）。
- `output/benchmark.json`：参数、结果摘要、环境设置、五轮耗时及中位数。
- `output/plans/`：15 份 EXPLAIN ANALYZE/BUFFERS 计划。
- `output/advanced-verification.json`：从原始源表读取后，用 Python set、itertools.combinations、Counter 独立核对演员合作和热门组合的前100名；分区与原表所有原始列双向 EXCEPT 为零。
- `output/advanced-api-verification.json`：七组 baseline/optimized 实际 HTTP 结果一致；分类总数、八部候选、无效参数、图表和页面可用性检查通过。
- `output/unit-tests.xml`：11 项单元测试通过。原第二步的接口验收也已重跑通过。

## 哈利波特溯源边界

代码中显式配置的八个本地 IMDb ID 对应核心系列候选，尚待小组人工确认范围。另有同名纪录片等作品，没有因为标题包含 Harry Potter 就自动计入核心八部。

本包八部候选对应 ASIN 版本数依次为 4、10、7、6、4、9、3、4；第一部为 4 个 ASIN。它们的商品 source_record_id 未登记到 source_record，所以当前已登记 URL 和网页哈希数均为 0。这个 0 表示本包证据缺失，**不是没有爬过网页**，也不能宣称第一部“合并了4个网页”。真实网页去重和归并数量仍需接入完整抓取来源索引。示例保存于 `output/series-scope-example.json`。

## 使用和复现

打开 `http://127.0.0.1:8001/performance` 查看表格、性能图并执行查询；`/docs` 查看接口；`/benchmark` 获取实测 JSON。

```powershell
cd D:\learning\Database\relational
.venv\Scripts\python.exe -m warehouse.optimize
.venv\Scripts\python.exe -m warehouse.verify_advanced
.venv\Scripts\python.exe -m warehouse.benchmark
python -s -m warehouse.plot_benchmark
.venv\Scripts\python.exe -m warehouse.smoke_advanced
```

API 启动方式继续为 `.venv\Scripts\python.exe -m uvicorn warehouse.package_api:app --host 127.0.0.1 --port 8001`。运行中不必重复启动。图使用本机已有 Matplotlib 3.9.2，仅写输出文件。

接下来仍需与 B/C 对齐查询 ID、语义及结果类型，接入共同展示；确认核心系列及电影范围；补齐网页来源；整理最终设计报告和答辩材料。本次未把评分代理冒充文本情感，也未把样本实验冒充三系统性能比较。
