# 三端数据引擎查询落地清单（55 条实测）

本清单是 `queries.md` 里 55 条查询的**实际落地结果**：每条查询都写明了三端各自的
原生查询名与本次实测返回行数。表格里的行数是 2026-12-22 在本机对三端真实服务跑出来的，
不是设计稿。

## 一、三端服务

| 端 | 引擎 | 地址 | 查询接口 | 原生查询定义 |
|---|---|---|---|---|
| A | openGauss 协议（本机以 PostgreSQL 16 执行） | `http://127.0.0.1:8001` | `POST /query {query_id, params, variant}` | `python/relational/warehouse/package_queries.py`、`advanced_queries.py` |
| B | Apache Spark 4.0（local[2]） | `http://127.0.0.1:8002` | `POST /query {query_id, params, variant}` | `python/spark/queries.py`、`lineage.py` |
| C | Neo4j 5.26 | `http://127.0.0.1:8003` | `GET /query/<name>?params` | `python/graph_c/queries.py` |
| 应用 | 统一查询网关 | `http://127.0.0.1:8088` | `POST /api/query {query_id, params}` | `python/app/catalog.py`（映射表） |

> **A 端的引擎说明（如实标注）**：课程要求 A 端是 openGauss，但本机是 ARM Mac，openGauss 官方镜像只有
> x86_64，模拟层拉取两次均失败。因此 A 端**用 PostgreSQL 16 作为 openGauss 的协议兼容执行引擎**，
> 跑的是同一套 `dw_a_v2` 表结构和同一份 SQL（ILIKE / CTE / EXISTS / NULLS LAST 等全部是标准 PG 语法，
> openGauss 内核兼容），HTTP 契约、查询名、参数、返回结构都不变。真 openGauss 由组员在 x86 环境执行同一套
> `warehouse/` 代码即可，不需要改查询。这一点在演示时必须说明，不能把 PostgreSQL 说成 openGauss。

启动方式（本机已验证）：
```bash
# A 端数据库（PostgreSQL 16 容器，已装载 dw_a_v2 全量数据）
docker start mm-a-db
cd python/relational && /opt/miniconda3/bin/python3 -m uvicorn warehouse.package_api:app --port 8001

# B 端 Spark HTTP 壳（首次查询会拉起 SparkSession）
/opt/miniconda3/bin/python3 python/spark/server.py

# C 端 Neo4j + 图查询 API
docker start mm-c-neo4j   # NEO4J_AUTH=neo4j/mmC2026pass
NEO4J_PASSWORD=mmC2026pass /opt/miniconda3/bin/python3 python/graph_c/api.py

# 应用（前端 + 统一网关）
/opt/miniconda3/bin/python3 python/app/server.py   # 打开 http://localhost:8088
```

依赖（本机已装，Python 3.14）：A 端 `psycopg2-binary` + `fastapi`/`uvicorn`；B 端 `pyspark 4.0`；C 端 `neo4j` 驱动；应用层只用标准库。

## 二、覆盖率
| 端 | 覆盖 | 未覆盖 |
|---|---|---|
| A · 关系型 | 53 / 55 | V03（VADER 文本情感）、L01（ETL 漏斗） |
| B · Spark | 52 / 55 | M08（字段血缘）、L07（单电影字段溯源）、L08（评论溯源） |
| C · Neo4j | 53 / 55 | V03（VADER 文本情感）、L01（ETL 漏斗） |

**55 条中每一条都至少有一端原生支持**，未覆盖的 5 个格子都是「该端的数据层里根本没有这份信息」，
不是没写查询：VADER 情感分只在 B 端的 UDF 里算过；ETL 各阶段的原始留存只有 B 端分层数据有；
字段/评论血缘在 B 端的 Spark 视图里没有暴露（只有 A 的 warehouse 视图与 C 的图节点持有）。

## 三、逐条清单

| # | 查询 | A · openGauss | B · Spark | C · Neo4j | 口径说明 |
|---|---|---|---|---|---|

| T01 | 各年电影数量分布 | `movies_by_year`<br>30 行 / 33 ms | `movies_by_year_all`<br>30 行 / 175 ms | `movie_count_by_year_all`<br>30 行 / 43 ms | 年份取 IMDb start_year，三端口径一致；A 只计 title_type='movie'（34,714 部），B/C 计全部 45,517 部。 |
| T02 | 指定年份的电影数量 | `movie_year_count`<br>1 行 / 4 ms | `movies_by_year`<br>1 行 / 50 ms | `movie_count_by_year`<br>1 行 / 9 ms | 三端原生支持，参数名统一为 year。 |
| T03 | 指定年份的电影列表 | `movie_year_list`<br>30 行 / 6 ms | `movies_list_by_year`<br>30 行 / 55 ms | `movies_by_year`<br>30 行 / 11 ms | C 端 movies_by_year 原生就是「按年列片名」，A/B 端补了同义查询。 |
| T04 | 各年电影平均 IMDb 评分 | `rating_by_year`<br>30 行 / 5 ms | `rating_by_year`<br>30 行 / 104 ms | `rating_by_year`<br>30 行 / 13 ms | 只统计 imdb_rating 非空的电影，AVG 的分母是有效评分电影数。 |
| T05 | 各年评论数量趋势 | `review_window`<br>15 行 / 11 ms | `review_trend`<br>15 行 / 760 ms | `review_trend`<br>15 行 / 53 ms | A 走 review_window 的 year 粒度并带日期窗；B/C 直接按年聚合，无日期窗参数。 |
| M01 | 按标题搜索电影 | `movie_search`<br>11 行 / 30 ms | `versions_by_title`<br>11 行 / 281 ms | `movie_search_by_title`<br>11 行 / 58 ms | A/C 子串匹配返回电影行；B 端 versions_by_title 额外返回每部电影的版本数。 |
| M02 | 某电影有多少商品版本 | `movie_profile`<br>1 行 / 6 ms | `editions_by_movie`<br>4 行 / 188 ms | `movie_version_count`<br>1 行 / 30 ms | A 取 movie_profile 里的 version_count；B 返回版本明细列表，行数即版本数；C 直接返回计数。 |
| M03 | 某电影的版本明细 | `movie_versions`<br>4 行 / 6 ms | `editions_by_movie`<br>4 行 / 148 ms | `movie_editions`<br>4 行 / 11 ms | A/B 按 tconst，C 端 movie_editions 按片名精确匹配，因此同时暴露 movie_id 与 title。 |
| M04 | 某电影的评论数与平均分 | `movie_rating`<br>1 行 / 4 ms | `movie_rating`<br>1 行 / 1193 ms | `movie_rating`<br>1 行 / 64 ms | 逻辑评论按 (movie, reviewer, time) 去重：同一评论出现在合集内多个版本时只计一次。 |
| M05 | 某电影有几个演员和导演 | `movie_people_count`<br>1 行 / 14 ms | `movie_people_count`<br>1 行 / 220 ms | `movie_people_count`<br>1 行 / 17 ms | 演员口径为 role in (actor, actress)，导演口径为 role='director'。 |
| M06 | 某电影的演员与导演名单 | `movie_people`<br>11 行 / 6 ms | `movie_people`<br>11 行 / 500 ms | `movie_people`<br>11 行 / 13 ms | 导演排在前面，演员按 signing_order（IMDb 署名顺序）升序。 |
| M07 | 某电影的类别、片长与评分 | `movie_profile`<br>1 行 / 6 ms | `movie_profile`<br>1 行 / 278 ms | `movie_profile`<br>1 行 / 14 ms | 三端返回同一组字段；A 的 genres 由 string_agg 拼成逗号串，与 B/C 的原始串一致。 |
| M08 | 某电影的字段级血缘 | `movie_lineage`<br>4 行 / 5 ms | — | `field_lineage`<br>2 行 / 8 ms | lineage_status=missing_source_record 表示有候选值但未登记原始网页快照；B 端无字段血缘查询。 |
| D01 | 某导演的作品数量 | `person_movies`<br>50 行 / 6 ms | `movies_by_director`<br>1 行 / 378 ms | `director_movies`<br>49 行 / 12 ms | B 返回 person_id+name+movies 计数；A/C 返回作品列表。A 端 person_movies 含该人全部署名岗位。 |
| D02 | 某导演的电影列表 | `person_movies`<br>50 行 / 5 ms | `director_movie_list`<br>49 行 / 400 ms | `director_movies`<br>49 行 / 14 ms | 与 D01 参数相同，区别在于 B 端改用列表查询；A 端 person_movies 会附带 role 字段。 |
| D03 | 某导演作品的平均 IMDb 评分 | `person_avg_rating`<br>1 行 / 5 ms | `person_avg_rating`<br>1 行 / 499 ms | `person_avg_rating`<br>1 行 / 22 ms | 只统计 imdb_rating 非空的作品；A 端为任意岗位署名，B/C 端为任意 CREDIT 关系。 |
| D04 | 产出电影最多的导演 Top N | `top_directors`<br>20 行 / 192 ms | `top_directors`<br>20 行 / 693 ms | `top_directors`<br>20 行 / 1039 ms | A 只计 title_type='movie'，B/C 计全部作品，因此榜首数量会略高。 |
| D05 | 某导演常合作的演员 | `director_partners`<br>20 行 / 12 ms | `director_partners`<br>20 行 / 1674 ms | `director_actor_collaboration`<br>20 行 / 92 ms | 注意与 R02 区分：R02 是全库排行榜，这里是「指定导演」。 |
| A01 | 某演员参演的电影数量 | `person_movies`<br>50 行 / 14 ms | `movies_by_actor`<br>1 行 / 411 ms | `actor_movies`<br>41 行 / 19 ms | B 返回计数；A/C 返回列表（行数即数量），A 端列表包含该人全部岗位署名。 |
| A02 | 某演员的电影列表 | `person_movies`<br>50 行 / 10 ms | `actor_movie_list`<br>41 行 / 408 ms | `actor_movies`<br>41 行 / 12 ms | A 端 person_movies 同时返回 role，可直接看出该片是主演还是导演。 |
| A03 | 某演员参演电影的类型分布 | `person_genres`<br>17 行 / 6 ms | `person_genres`<br>17 行 / 470 ms | `person_genres`<br>17 行 / 14 ms | 一部电影可有多个类型，各类型计数之和大于作品数。 |
| A04 | 参演电影最多的演员 Top N | `top_actors`<br>20 行 / 326 ms | `top_actors`<br>20 行 / 1422 ms | `top_actors`<br>20 行 / 1653 ms | 只计 actor/actress 角色；A 端限定 title_type='movie'。 |
| A05 | 某演员合作过的导演 | `person_directors`<br>20 行 / 22 ms | `person_directors`<br>20 行 / 792 ms | `person_directors`<br>20 行 / 13 ms | D05 的反向查询：一个按导演查演员，一个按演员查导演。 |
| R01 | 全库合作最多的演员对 | `actor_collaborations`<br>20 行 / 3478 ms | `top_actor_pairs`<br>20 行 / 3994 ms | `actor_pairs_all`<br>20 行 / 4578 ms | B/C 端固定 top20，不吃 min_works；A 端用 min_works 过滤后排序。 |
| R02 | 合作最多的导演-演员组合 | `director_actor_collaborations`<br>20 行 / 729 ms | `top_director_actor`<br>20 行 / 2624 ms | `director_actor_pairs_all`<br>20 行 / 2394 ms | 「指定导演」的合作演员见 D05；A 端可另加 genre 过滤（此处不传）。 |
| R03 | 某类型下合作最多的演员对 | `actor_collaborations`<br>20 行 / 1163 ms | `genre_top_pair`<br>10 行 / 2432 ms | `actor_pairs`<br>20 行 / 3538 ms | 三端全支持，适合固定参数做性能对比。 |
| R04 | 某类型下最受关注的演员二人组 | `actor_combinations`<br>10 行 / 689 ms | `genre_top_pair`<br>10 行 / 2636 ms | `actor_pairs`<br>10 行 / 3415 ms | A 走 actor_combinations(combination_size=2)；B/C 的对应查询本身即按评论数排序。 |
| R05 | 某类型下最受关注的演员三人组 | `actor_combinations`<br>10 行 / 1111 ms | `genre_top_trio`<br>10 行 / 3460 ms | `actor_triples`<br>10 行 / 27490 ms | 三端全支持，是图查询最典型的组合爆炸场景。 |
| R06 | 指定两个演员合作过哪些电影 | `pair_movies`<br>3 行 / 26 ms | `pair_movies`<br>3 行 / 673 ms | `pair_movies`<br>3 行 / 24 ms | A 端要两个 nconst，B/C 端要两个姓名，因此同时暴露两套参数。 |
| R07 | 指定导演与演员合作过哪些电影 | `director_actor_movies`<br>4 行 / 7 ms | `director_actor_movies`<br>4 行 / 489 ms | `director_actor_movies`<br>4 行 / 43 ms | 默认参数为希区柯克 × 詹姆斯·斯图尔特，共 4 部合作作品。 |
| G01 | 各类型电影数量分布 | `genre_counts`<br>25 行 / 43 ms | `genre_distribution`<br>28 行 / 175 ms | `genre_counts`<br>25 行 / 54 ms | A 只计 title_type='movie'，所以各类型计数低于 B/C（B/C 计全部 45,517 部）；各类型之和均大于电影总数。 |
| G02 | 某类型的电影数量 | `genre_count`<br>1 行 / 13 ms | `movies_by_genre`<br>1 行 / 88 ms | `movie_count_by_genre`<br>1 行 / 8 ms | 三端都原生支持「类型 + 计数」，但 A 的基数是 movie 子集。 |
| G03 | 某类型的电影列表 | `movies_by_genre`<br>30 行 / 5 ms | `genre_movie_list`<br>30 行 / 134 ms | `movies_by_genre`<br>30 行 / 23 ms | A/C 原生返回列表；B 端 movies_by_genre 只返回计数，列表走 genre_movie_list。 |
| G04 | 各类型平均评分与平均片长 | `genre_stats`<br>25 行 / 208 ms | `genre_stats`<br>25 行 / 488 ms | `genre_stats`<br>25 行 / 156 ms | AVG 会忽略 NULL，因此平均片长/评分的分母是有效值数量。 |
| G05 | 某类型下评论最多的电影 Top N | `genre_top_movies`<br>20 行 / 18 ms | `genre_top_movies`<br>20 行 / 857 ms | `genre_top_movies`<br>20 行 / 130 ms | 评论数按 movie 去重（同一评论跨版本只计一次）。 |
| V01 | 评分达标的电影 | `movie_filters`<br>20 行 / 37 ms | `movies_rated_above`<br>1 行 / 793 ms | `movies_by_review_score`<br>20 行 / 80 ms | B 端返回电影计数；A/C 返回明细列表。A 端不再额外传 genre，避免类型过滤。 |
| V02 | 评论数最多的电影 Top N | `movie_filters`<br>20 行 / 54 ms | `top_movies_by_reviews`<br>20 行 / 961 ms | `top_movies_by_reviews`<br>20 行 / 51 ms | A 端 movie_filters 不带任何过滤条件时即按评论数倒序，正好是这张榜。 |
| V03 | 有正面评价的电影（VADER 文本情感） | — | `movies_positive_reviews`<br>1 行 / 3954 ms | — | 只有 B 端有文本情感分析（pandas UDF + VADER）；A/C 不提供，不用打分代理冒充。 |
| V04 | 有高分评价的电影（score ≥ 4） | `movie_filters`<br>20 行 / 49 ms | `movies_high_score`<br>1 行 / 292 ms | `movies_with_high_score`<br>1 行 / 84 ms | 这是「高分」代理指标，不是文本情感，不能与 V03 混用；B/C 返回计数，A 返回明细。 |
| V05 | 某电影的评分汇总 | `movie_rating`<br>1 行 / 11 ms | `movie_rating`<br>1 行 / 888 ms | `movie_rating`<br>1 行 / 12 ms | A 端额外返回 score_sum，便于与契约里的加权平均口径核对。 |
| V06 | 评论按年数量趋势 | `review_window`<br>15 行 / 14 ms | `review_trend`<br>15 行 / 641 ms | `review_trend`<br>15 行 / 59 ms | 与 T05 同源：T05 强调「时间维度」，V06 强调「评价语料分布」，三端实现完全相同。 |
| C01 | 类型 + 最低评分 + 最少评论数 | `movie_filters`<br>20 行 / 46 ms | `movie_filters`<br>20 行 / 724 ms | `movie_filters`<br>20 行 / 68 ms | 三端同名同参，是本清单里最容易横向对比的一条。 |
| C02 | 某类型下评论最多的演员二人组 | `actor_combinations`<br>10 行 / 746 ms | `genre_top_pair`<br>10 行 / 2901 ms | `actor_pairs`<br>10 行 / 3301 ms | 与 R04 同义（清单里同时列在「关系」和「组合」两类），引擎映射一致。 |
| C03 | 某类型下评论最多的演员三人组 | `actor_combinations`<br>10 行 / 1114 ms | `genre_top_trio`<br>10 行 / 3396 ms | `actor_triples`<br>10 行 / 24535 ms | 与 R05 同义，引擎映射一致。 |
| C04 | 某导演在某类型下的电影 | `director_genre_movies`<br>12 行 / 18 ms | `director_genre_movies`<br>12 行 / 571 ms | `director_genre_movies`<br>12 行 / 21 ms | 默认参数是「希区柯克的惊悚片」，正好命中他的代表作序列。 |
| C05 | 某类型 + 年份范围的电影 | `movie_filters`<br>30 行 / 62 ms | `genre_year_range`<br>30 行 / 93 ms | `movies_search`<br>30 行 / 8 ms | 年份区间为闭区间 [year_from, year_to]，三端口径一致。 |
| C06 | 某类型下 IMDb 评分最高的电影 Top N | `genre_top_rated`<br>20 行 / 10 ms | `genre_top_rated`<br>20 行 / 81 ms | `genre_top_rated`<br>20 行 / 16 ms | IMDb 评分来自 IMDb title.ratings，非 Amazon 用户评分。 |
| L01 | ETL 各阶段留存漏斗 | — | `review_funnel`<br>7 行 / 927 ms | — | 只有 B 端持有原始分层的漏斗查询；A/C 的数据仓库/图里已无该层级信息。 |
| L02 | 识别出多少非电影数据 | `classification_scope`<br>4 行 / 126 ms | `page_decisions`<br>3 行 / 156 ms | `classification_counts`<br>1 行 / 133 ms | reject 判定的页面即被识别为「非电影」，不进入电影维度。 |
| L03 | 评论属于非电影或未爬取商品的数量 | `reviews_without_movie`<br>2 行 / 8 ms | `non_movie_asins`<br>1 行 / 310 ms | `reviews_missing_product`<br>2 行 / 66 ms | 这是 review 外键匹配率不足 100% 的根因：评论语料覆盖面远大于爬取到的商品集。 |
| L04 | 哈利波特系列共几部电影 | `series_lineage`<br>8 行 / 6 ms | `franchise_summary`<br>1 行 / 285 ms | `series_editions`<br>9 行 / 12 ms | A 端写死 8 部核心候选（CORE_IDS），不吃 prefix；B/C 按前缀匹配。 |
| L05 | 哈利波特每部有多少版本（ASIN） | `series_lineage`<br>8 行 / 5 ms | `franchise_movies`<br>8 行 / 662 ms | `series_editions`<br>9 行 / 58 ms | C 端 traced_pages 依赖 Product 上登记的 source_record_id，未登记则为 0。 |
| L06 | 哈利波特第一部合并了多少个网页 | `series_lineage`<br>8 行 / 7 ms | `franchise_first_movie_pages`<br>4 行 / 461 ms | `franchise_pages`<br>9 行 / 8 ms | 当前快照 source_record 仅登记 500 条网页证据（source_html_limit=500），已登记数为 0 不代表没爬过网页。 |
| L07 | 某电影某字段取自哪个网页、为什么 | `movie_lineage`<br>4 行 / 8 ms | — | `field_lineage`<br>2 行 / 6 ms | B 端 field_provenance 是按系列前缀查的，参数语义不同，故不映射到这里的单电影查询。 |
| L08 | 一条评论的溯源 | `review_origin`<br>1 行 / 7 ms | — | `review_lineage`<br>1 行 / 6 ms | review_mapping 是唯一能把逻辑评论回溯到原始文本块的结构；B 端 Spark 视图未暴露该表。 |

## 四、必须知道的口径差异

横向对比时这些差异是**数据本身**的差异，不是查询写错：

1. **电影基数不同**：A 端所有查询都带 `title_type='movie'`（34,714 部），B/C 端覆盖全量 45,517 部
   （含 tvMovie 5,093、video 5,710）。所以 G01/G02/D04/A04 这类计数，A 会比 B/C 小。
2. **哈利波特系列条数**：A 用写死的 8 部正传候选；B 用 `LIKE 'harry potter and the%'`；
   C 用 `STARTS WITH 'Harry Potter'`，会多命中一部纪录片《Harry Potter: Witchcraft Repackaged》，
   所以 C 是 9 条。这正是「前缀匹配会带进纪录片」的实证。
3. **A/B/C 的计数 vs 列表**：D01、A01、M02 这类查询在 B 端返回计数、A/C 端返回明细列表，
   列表行数受 `limit` 影响，不要把 limit 截断后的行数当成总数。
4. **评论时间**：三端都用 SNAP 评论语料的 unix 时间戳，与 Amazon 商品发售日无关；
   按月/季/星期的发行分布只有 B 端 `releases_by_*` 能回答（那是 Amazon 发售日）。
5. **正面评价 vs 高分评价**：V03 是 VADER 文本情感（compound ≥ 0.05），V04 是 `score ≥ 4`，
   两者不可互换，报告里也不合并成一个指标。
6. **L06 的「已登记网页数」**：`source_record` 只登记了 500 条网页证据（`source_html_limit=500`），
   所以 B/C 里 `traced_pages=0` 表示「没登记快照」，不等于「没爬过网页」。

## 五、复现方式

```bash
# 逐条打三端，输出每条的 ok/行数/耗时，并写 artifacts/query-verify.json
cd python/app && /opt/miniconda3/bin/python3 verify_queries.py
```

本次实测结论：**55 / 55 至少一端可用；A 53、B 52、C 53；无一条查询是「三端都不可用」**。
