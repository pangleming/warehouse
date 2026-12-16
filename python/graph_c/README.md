# C 组 Neo4j 图数仓

输入为组内流水线生成的 `data/full/warehouse/*.parquet`。导入器复用 `warehouse/schema.py` 验证 13 张表的列，并逐批写入 Neo4j Community。示例地址为 `http://127.0.0.1:8003`。HTTP 契约可供后续统一应用层调用。

## 图模型

```mermaid
flowchart LR
  Reviewer -->|WROTE| Review -->|REVIEWS| Product -->|EDITION_OF| Movie
  Person -->|CREDIT| Movie -->|IN_GENRE| Genre
  Person -->|HAS_ALIAS| Alias
  Review -->|HAS_ORIGIN| ReviewOrigin
  Product -->|HAS_DECISION| Decision -->|TARGETS| Movie
  Product -->|FROM_SOURCE| SourceRecord
  Movie -->|HAS_ASSERTION| Assertion -->|FROM_SOURCE| SourceRecord
  Movie -->|HAS_SELECTION| Selection -->|CHOOSES| Assertion
```

产品保留 ASIN，电影保留 IMDb tconst，人物保留 IMDb nconst。演员、导演及其他署名共用 CREDIT，角色和署名顺序存在关系上。同一商品可关联多个作品。不存在商品页的评论使用 ASIN 占位节点，并置 `has_product_metadata=false`。导入报告列出未能匹配关系端点的行，例如空的页面来源或被拒绝的电影匹配。

各实体键使用唯一性约束。别名以人物 ID 和规范别名组成键。年份、电影标题、人物规范名建立范围索引。Genre 节点以名称建立唯一性约束，用于从类型定点遍历作品。导入保留原表属性，同时拆分影片类型列表。

## Windows 运行

在仓库根目录执行。准备一套独立的 Neo4j Community 实例，供该数仓使用。

```powershell
python -m pip install -r python/graph_c/requirements.txt
$env:NEO4J_URI = 'bolt://127.0.0.1:7687'
$env:NEO4J_USER = 'neo4j'
$env:NEO4J_PASSWORD = [System.Net.NetworkCredential]::new('',(Read-Host 'Neo4j 密码' -AsSecureString)).Password
python python/graph_c/load_graph.py --warehouse data/full/warehouse --report graph_import.json
python python/graph_c/benchmark.py --out graph_benchmark.json
python python/graph_c/api.py
```

在已启动 Neo4j 的环境中也可运行 `python python/graph_c/smoke.py` 验证 HTTP 接口。Windows 本机会话可用 `python/graph_c/start_api.ps1` 启动后台服务并检查 PID。该方式在受管沙箱中可能受会话进程回收限制。

同一输入可用 MERGE 重跑。换成新的全量或删减后的快照时，用新的专用实例重建，避免保留旧快照中已经不存在的节点及边。导入批次独立提交，失败后可修复输入并重跑。全量载入前按实际 Parquet 大小规划事务日志、数据文件及索引空间。

## HTTP 契约

所有路由使用 GET。 `/health` 检查 Neo4j 连通性。 `/queries` 返回查询名和参数列表。 `/query/<name>` 执行固定且参数化的 Cypher。所有查询可带 `limit`，默认 30，最大 500。成功响应包含 `engine`、`query`、`elapsed_ms`、`row_count`、`rows`。耗时包括 Bolt 请求及结果读取，单位毫秒。

| 查询名 | 参数 | 含义 |
|---|---|---|
| movies_by_year | year | 年份下的作品 |
| movie_count_by_year | year | 年份下的作品总数 |
| movie_editions | title | 同标题作品及其商品版本，按作品 ID 分辨同名电影 |
| series_editions | prefix | 按标题前缀查看系列候选、各作品版本数和可溯源页面数 |
| director_movies | name | 同名导演分别按 ID 返回 |
| actor_movies | name | IMDb actor/actress 署名作品 |
| director_actor_collaboration | name | 导演和演员合作作品数 |
| movies_by_genre | genre | 类型下的作品 |
| movie_count_by_genre | genre | 类型下的作品总数 |
| movies_by_review_score | min_score、可选 genre | 达到单条评分阈值的评论数与均分 |
| actor_pairs | genre | 类型内双人组合，按不同评论数排行 |
| actor_triples | genre | 类型内三人组合，按不同评论数排行 |
| movies_search | year_from、year_to、genre | 年份闭区间与类型组合 |
| unmatched_products | 无 | 未关联电影的采集商品与现有决策 |
| classification_counts | 无 | 按分类产物统计电影、非电影与待复核商品，未提供分类 CSV 时显示 unknown |
| field_lineage | movie_id、field | 最终值、选择理由、候选以及来源 |
| review_lineage | review_id | 评论对应 ASIN 和原始定位 |

同一作品内评论按 Review 节点去重。一条合集商品评论会参与其各关联作品的单片统计，跨作品汇总不得直接累加。演员组合在整个组合范围按不同评论去重。IMDb 年份只支持年粒度。主演区分、完整演员名单和情感标注需采用小组共同确认的数据和规则。`unmatched_products` 表示缺少电影映射，包含证据不足的商品。最终非电影统计应使用组内分类结果。

## 优化对比

基准脚本在相同数据上运行扫描版和优化版，预热后交替测量 15 次，比较中位数和 PROFILE 数据库访问次数，并断言两种写法返回相同的非空结果。年份用属性扫描与范围索引对比，类型用影片属性列表扫描与 Genre 定点遍历对比。本轮实测见 VERIFY.md。三引擎对比需在同一输入快照、查询参数和计数口径上重测。
