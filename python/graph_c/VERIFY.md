# C 组图数仓验收记录 · 2026-12-15

基于 pangleming/warehouse 提交 9ee52df，输入为组长发来的 warehouse.zip 中的 13 张 Parquet。解压后放入 data/full/warehouse/。合入时把压缩包的 python/graph_c 复制到仓库同名目录，按 README.md 运行。使用新的空库装载，每批 5000 条。复验命令均从仓库根目录运行，沿用 README 中的数据库环境变量。

```powershell
python python/graph_c/audit.py
python python/graph_c/smoke.py
python python/graph_c/benchmark.py --out graph_benchmark.json
Invoke-RestMethod 'http://127.0.0.1:8003/query/movie_count_by_year?year=2008'
```

## 装载核对

Neo4j Community 2025.10.1，1,494,270 个节点、2,400,975 条关系。12 项唯一约束、3 个业务范围索引、2 个系统查找索引，17 个索引全部上线。audit.py 按表比较 11 类节点及两类关系与输入行数，另核对评论、别名和字段关联。结果见 evidence/audit.json，逐批装载汇总见 evidence/graph_import.json。

- 45,517 部电影、173,120 个有元数据的商品、90,092 条已采纳的商品与电影关联。280,594 位人物产生 781,252 条署名关系。影片按 movie_id 去重，商品按 ASIN 计数，多商品可指向同一电影。
- 22,152 条评论均关联到商品、评论者和原始映射。另建 79 个缺元数据的商品节点。12,822 条不同评论可沿商品关联到 283 部电影。余下 9,330 条评论保留在商品层。评分和演员组合统计只反映这份快照的覆盖范围。
- 500 个商品有网页来源，172,620 个商品及 140,021 条字段候选的来源键为空。保留原记录，跳过缺失的来源边。系列查询以标题前缀检索，商品数和可追踪网页数单列。页面数为零表示缺少来源记录。
- 25,010 条拒绝决策没有目标，另有 6,673 条歧义决策的目标未进入电影表。保留决策节点，全部 90,092 条接受决策均关联成功。输入包缺少 classification.csv，分类接口返回 unknown。若组长提供同批文件，导入时加 --classification data/full/out/classification.csv。拒绝匹配的数量不能用于推算非电影数量。
- 17 个 GET 查询均返回非空结果，错误参数返回 400，未知路径返回 404。2008 年查询计数为 1,979。完整接口清单见 README，实测见 evidence/graph_http_smoke.json。

## 优化实验

同一数据库预热后交替执行，每种写法各 15 次。以 Bolt 调用至读取结果的中位耗时计，PROFILE 单独采集。两组均按标题与电影 ID 排序并限制 500 行，两种实现返回的 500 行逐项相同。

| 查询 | 基线中位耗时 | 优化中位耗时 | 基线 DB Hits | 优化 DB Hits |
|---|---:|---:|---:|---:|
| 2008 年电影，属性转换扫描改用年份范围索引等值查找 | 44.211 ms | 23.986 ms | 94,993 | 5,938 |
| Action 电影，逐片检查类型列表改从 Genre 节点沿 IN_GENRE 遍历 | 62.528 ms | 31.427 ms | 104,539 | 27,012 |

年份索引缩小候选集，类型遍历以额外存储 95,709 条关系为代价减少扫描。DB Hits 衡量执行计划逻辑访问次数。以上耗时仅反映本机本次测试，跨引擎对比还需统一参数、排序、限制和计时边界。计划树见 evidence/graph_benchmark.json。
