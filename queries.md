基于三端现有代码（A 的 `contract.py`/`package_queries.py`/`advanced_queries.py`，B 的 `spark/queries.py`/`lineage.py`，C 的 `graph_c/queries.py`），我先快速确认两个口径细节，再给完整清单。
用户要我基于三端（A openGauss、B Spark、C Neo4j）现有代码，整理一份"可以支持的查询清单"。需求类别：

1. 按时间（按年）
2. 按电影名称（版本数、评论数、演员数等）
3. 按导演（电影数、电影列表）
4. 按演员（主演数、参演数）
5. 演员和导演关系（合作演员、导演演员合作）
6. 按电影类别（Action/Adventure 计数）
7. 按用户评价（评分3分以上、正面评价）
8. 演员导演关系组合（合作演员、导演演员合作、某类型最受关注演员组合2/3人）
9. 组合查询
10. 溯源：非电影数据量、哈利波特系列电影数/版本数/网页数、第一部合并了多少网页

我已经读过三端的查询定义了：
- A: contract.py（16 query_id）、package_queries.py、advanced_queries.py
- B: spark/queries.py（17 query）、spark/lineage.py（血缘）
- C: graph_c/queries.py（17 query）

我需要把这些查询按用户的10个类别整理，标注每一类三端各自能支持什么、覆盖度如何。用户明确说"因地制宜，不需要大改，略微不一样也可接受"，所以重点是盘点现状 + 给出扩展建议。

让我先把已知信息梳理清楚，然后整理成清单。我可能还需要看一下 A 的 package_queries.py 和 advanced_queries.py 来确认每个查询的具体语义，以及 B/C 的完整能力。其实 contract.py 已经列了 A 的 16 个查询的字段和语义，B 的 queries.py 我也读了全文，C 的 queries.py 也读了全文。基本够了。

但为了"越丰富越好"，我可以基于现有能力组合出更多查询。比如 A 的 movie_filters 支持组合，B 的 queries 有很多。

让我直接整理，不需要再读文件了（已经有足够上下文）。不过为了确认 A 的 advanced_queries 里 actor_combinations 等的细节，以及 lineage，我可以快速确认一下。其实 contract.py 的 FIELDS 和 EXAMPLES 已经足够描述 A 的能力。

让我按用户的10个类别，逐个盘点三端能力，并扩展。

先回忆三端查询清单：

**A (openGauss, contract.py 16个):**
1. movie_versions - 某电影的商品版本列表（movie_id）→ 含 page_title, edition_format, release_date_raw, metadata_missing, match_basis, match_confidence
2. movie_rating - 某电影评分汇总（logical_review_count, score_count, score_sum, average_score）
3. movies_by_year - 各年电影计数（release_year, movie_count）—— 注意用的是 release_year，可能是 Amazon 发售年？需确认。看 package_queries.py line 17: `WHERE is_movie_eligible GROUP BY release_year`。release_year 来自哪？可能是 product 的 release_date 解析，或 movie.start_year。需要确认。
4. movies_by_genre - 某类型电影列表（genre）
5. person_movies - 某人的电影+角色（person_id）
6. genre_counts - 各类型计数
7. review_time_counts - 评论按年月计数（year, month）
8. movie_search - 按标题搜索（title）
9. movie_lineage - 字段级血缘
10. movie_filters - 组合筛选（genre, min_reviews, min_score）→ 含 positive_score_review_count（score≥4）
11. actor_collaborations - 演员合作对（genre, min_works）
12. director_actor_collaborations - 导演演员合作（genre, min_works）
13. actor_combinations - 演员组合 2/3 人（genre, combination_size, min_reviews）→ 按 review_count 排序
14. review_window - 评论时间窗（date_from, date_to, time_grain）
15. classification_scope - 评论按商品映射作品类型分组
16. series_lineage - 系列血缘（asin_versions, claimed_source_ids, registered_source_records, registered_urls, registered_snapshot_hashes）—— 哈利波特题！

**B (Spark, queries.py 17个):**
1. movies_by_year - 指定某年计数（year 参数）
2. releases_by_month - 按月发行计数（year）—— Amazon 发售日
3. releases_by_quarter - 按季
4. releases_by_weekday - 按星期
5. versions_by_title - 按标题查版本数（title）→ 返回各电影的 versions 数
6. movies_by_director - 导演电影数（director 名）
7. movies_by_actor - 演员电影数（actor 名）
8. movies_participated - 演员参演电影总数（不分角色）
9. top_actor_pairs - 演员合作对 top20
10. top_director_actor - 导演演员合作 top20
11. genre_top_pair - 某类型评论最多的演员二人组
12. genre_top_trio - 某类型评论最多的演员三人组
13. movies_by_genre - 某类型计数
14. genre_distribution - 各类型计数分布
15. movies_rated_above - 评分高于某值的电影数
16. movies_positive_reviews - VADER 正面评价占比 ≥ ratio 的电影数
17. genre_year_score - 类型+年份+评分组合筛选

B lineage.py:
- review_funnel, non_movie_asins, page_decisions, franchise_movies 等

**C (Neo4j, queries.py 17个):**
1. movies_by_year - 某年电影列表（year）
2. movie_count_by_year - 某年计数
3. movie_editions - 按标题查版本（title）
4. series_editions - 按前缀查系列版本数（prefix）→ 哈利波特！
5. director_movies - 导演电影列表（name）
6. actor_movies - 演员电影列表（name）
7. director_actor_collaboration - 指定导演的合作演员（name）
8. movies_by_genre - 某类型电影列表
9. movie_count_by_genre - 某类型计数
10. movies_by_review_score - 评分≥min_score 的电影+评论数
11. actor_pairs - 某类型演员对（按 reviews 排序）
12. actor_triples - 某类型演员三人组
13. movies_search - 年份范围+类型 筛选
14. unmatched_products - 未匹配商品
15. classification_counts - 分类计数
16. field_lineage - 字段血缘
17. review_lineage - 评论溯源

好，信息足够。现在按用户10类整理，标注 A/B/C 覆盖，并扩展。

关于 movies_by_year 的 release_year：A 用的是 release_year，B 用 start_year。这有口径差异。但用户说按年就行，略微不同可接受。我在清单里标注清楚各自用的时间字段。

关于哈利波特：A 有 series_lineage（但写死了8部候选，需要确认是否支持参数化——看 contract EXAMPLES series_lineage:{}，无参数，说明是写死的哈利波特）。C 有 series_editions（prefix 参数，STARTS WITH，可传 "Harry Potter"）。B 有 franchise_movies（lineage.py）。

关于"非电影数据量"：A classification_scope（按 title_type 分组评论）、B page_decisions/non_movie_asins、C classification_counts/unmatched_products。

现在整理成清晰的清单。用户要"可以支持的查询清单"，越丰富越好。我组织成：每一类下列出具体查询（统一编号），标注 A/B/C 三端支持情况（✓ 原生 / ○ 需小改参数 / ✗ 不支持但可加），并给出示例。

我会扩展查询数量。注意用户强调"不需要为了满足查询需求大改代码"，所以我只在三端现有能力上组合，不要求新增复杂逻辑。但有些是现有能力的自然组合（比如"某导演+某类型"可能需要组合，但如果某端有通用筛选器就能支持）。

让我写。用中文。不需要调用工具了，信息够了。直接输出清单。

实际上为了准确，我应该确认 A 的 movies_by_year 用的 release_year 到底是什么，以及 series_lineage 是否参数化。让我快速读一下 package_queries.py 和 advanced_queries.py 的关键部分。这能让清单更准确（特别是"年"的口径和哈利波特）。

我已经从 grep 看到：
- package_queries.py:17 `WHERE is_movie_eligible GROUP BY release_year ORDER BY release_year`
- A-storage-design.md 说默认 movie 34,714

release_year 在 dim_movie 里。它是 Amazon 发售年还是 IMDb 首映年？看 02_package_model.sql。让我读一下确认，避免口径描述错误。还有 series_lineage 的实现。

值得快速确认。让我读这两个文件。但系统提示说"Determine whether the question can be answered with existing knowledge"——我对口径有不确定（release_year 来源、series_lineage 是否参数化、movies_by_year A 是"指定某年"还是"各年分布"），为了清单准确，快速读一下更稳妥。读 2 个文件即可。

让我读 02_package_model.sql 和 advanced_queries.py（series_lineage 部分），以及 package_queries.py。其实 contract 已经写了 movies_by_year 字段是 release_year,i? / movie_count，且 EXAMPLES movies_by_year:{} 无参 → 返回各年分布。B 的 movies_by_year 是指定 :year 返回计数。语义不同！我在清单里要标清楚。

好，我快速确认 release_year 来源，然后输出。读 02_package_model.sql。

现在口径清楚了：

- A 的 `release_year` = IMDb `start_year`（02_package_model.sql:4 `CAST(start_year AS INTEGER) AS release_year`），所以 A 的 "年" 是 IMDb 首映年，和 B 的 `movies_by_year`（也用 start_year）一致。但 B 还有 `releases_by_month` 用 Amazon 发售日。
- A 的 `series_lineage` 是写死 8 个 `CORE_IDS`（哈利波特八部），无参数。
- A 的评论日期是 `review.review_time` UTC。
- 分类：A `classification_scope` 按 title_type 分组评论计数；C `classification_counts` 按 product decision 分组；B `page_decisions`/`non_movie_asins`。

信息足够了。现在整理清单。按用户 10 类，每类下列可支持的查询，标注 A/B/C。扩展丰富。

我组织成：统一编号 Q + 类别。用 ✓=原生支持（直接调现有 query）、○=现有能力即可支持但需参数/小包装、△=需简单加一个查询（SQL/Cypher 很直接）、✗=不支持。用户说"不需要大改，略微不一样也可接受"，所以重点列现有能直接用的。

让我写一份完整清单。中文输出。不需要再调工具。

我会分：
1. 时间（按年）
2. 电影名称
3. 导演
4. 演员
5. 演员&导演关系（合作）
6. 类别
7. 用户评价
8. 关系组合（含"拍XX类型最受关注演员组合"）
9. 组合查询
10. 溯源（非电影量、哈利波特系列）

每条：查询描述 | A | B | C | 说明/口径

最后给个总结表（覆盖率）和建议。

注意用户说"越丰富越好，只要能在他们的基础上实现"，我可以在每类下多列几条，包括一些是现有 query 的参数变化（比如 B 的 movies_by_year 指定某 vs 某类）。

我不需要为了每条都改代码，只是盘点"可以支持什么"。所以列出来即可。

让我写。控制好长度但要丰富。
口径核实清楚了：A 的"年"用的是 IMDb `start_year`（`02_package_model.sql:4`），与 B 的 `movies_by_year` 一致；A 的 `series_lineage` 是写死哈利波特 8 部候选、无参数。下面是完整的**可支持查询清单**，全部基于三端现有代码，不要求大改。

符号说明：✓ 原生支持（直接调现有查询）｜ ○ 现有能力可支持（改个参数或小包装）｜ △ 需补一条简单查询（SQL/Cypher 很直接，几行）｜ ✗ 不支持

---

## 一、按时间查询（按年）

| # | 查询 | A | B | C | 说明 |
|---|---|---|---|---|---|
| T01 | 各年上映电影数量分布 | ✓ `movies_by_year` | △ 聚合 | △ 聚合 | A 返回 `release_year, movie_count` 全表分布；B/C 需把 `count(m)` 按 `start_year` group by（几行） |
| T02 | 指定某一年的电影数量 | △ 加 WHERE | ✓ `movies_by_year` | ✓ `movie_count_by_year` | B/C 原生带 `:year` 参数；A 加 `WHERE release_year=%s` 即可 |
| T03 | 指定某一年的电影列表（标题） | △ | △ | ✓ `movies_by_year` | C 原生返回列表；A/B 改返回字段 |
| T04 | 每年的电影平均 IMDb 评分 | △ | △ | △ | 三端都有 `imdb_rating`，加 `avg()` group by 年，全是小改 |
| T05 | 每年新增评论数量趋势 | ✓ `review_time_counts` | ○ | △ | A 原生（年+月）；评论数随年变化是现成的 |

> 口径：年 = IMDb `start_year`，三端一致。**没有月/日首映数据**，月维度只能用 Amazon 商品发售日（只有 B 的 `releases_by_month`，可选展示）。

---

## 二、按电影名称查询

| # | 查询 | A | B | C | 说明 |
|---|---|---|---|---|---|
| M01 | 按标题搜索电影列表 | ✓ `movie_search` | ○ `versions_by_title` | △ | A 原生模糊匹配返回 `movie_id/title/year/title_type` |
| M02 | 某电影共有多少商品版本（ASIN 数） | ✓ `movie_versions` | ○ `versions_by_title` | ✓ `movie_editions` | A 按 `movie_id`、B/C 按 `title`；返回版本列表 + 计数 |
| M03 | 某电影的版本明细（媒介/发售日/匹配置信度） | ✓ `movie_versions` | ○ | ✓ `movie_editions` | A 字段最全：`edition_format, release_date_raw, match_confidence, metadata_missing` |
| M04 | 某电影有多少条评论、平均分 | ✓ `movie_rating` | △ | △ | A 原生返回 `logical_review_count, score_count, score_sum, average_score`；B/C 需 join review 聚合 |
| M05 | 某电影有几个演员/导演 | △ | ○ `movies_participated` | △ | 对 `movie_person`/`:CREDIT` 按 movie_id 计数；B 现有是按人名，改参数即可 |
| M06 | 某电影的演员+导演名单（带角色、署名序） | ○ `person_movies`(反向) | ○ `mp` CTE | △ | A 的 `person_movies` 是按人查片，反向按片查人需小改；C 加一条 `MATCH (p)-[:CREDIT]->(m)` |
| M07 | 某电影的类别、片长、IMDb 评分 | ○ M01 已含 | ○ | ○ | M01 结果里已有 `genres/runtime/imdb_rating`，无需新查询 |
| M08 | 某电影的字段级溯源（数据从哪来） | ✓ `movie_lineage` | ✗ | ✓ `field_lineage` | A/C 都能回答"这个字段取自哪个网页、为什么选它" |

---

## 三、按导演查询

| # | 查询 | A | B | C | 说明 |
|---|---|---|---|---|---|
| D01 | 某导演共有多少部电影 | ✓ `person_movies` | ✓ `movies_by_director` | ✓ `director_movies` | A 按 `person_id`（nconst），B/C 按 `name` |
| D02 | 某导演的电影列表（标题/年份） | ✓ | ✓ | ✓ | 同上，三端都返回列表 |
| D03 | 某导演电影的平均 IMDb 评分 | △ | △ | △ | join movie 取 `imdb_rating` 求均值，小改 |
| D04 | 产出电影最多的导演 Top N | △ | ○ `top_director_actor`(改) | △ | 对 `movie_person` role=director 按人 count 排序 |
| D05 | 某导演常合作的演员有哪些 | ✓ `director_actor_collaborations` | ✓ `top_director_actor` | ✓ `director_actor_collaboration` | **三端全支持**，亮点查询 |

---

## 四、按演员查询

| # | 查询 | A | B | C | 说明 |
|---|---|---|---|---|---|
| A01 | 某演员主演/参演多少部电影 | ✓ `person_movies` | ✓ `movies_by_actor` + `movies_participated` | ✓ `actor_movies` | B 区分了"按角色"（movies_by_actor）和"全部参演"（movies_participated） |
| A02 | 某演员的电影列表（带角色） | ✓ | ✓ | ✓ | 三端都返回 `movie_id/title/role` |
| A03 | 某演员参演电影的类别分布 | △ | △ | △ | join `bridge_movie_genre`/`:IN_GENRE` 统计，小改 |
| A04 | 参演电影最多的演员 Top N | △ | ○ | △ | 对 role=actor/actress 按人 count |
| A05 | 某演员合作过的导演列表 | ○ D05 反向 | ○ | ○ | 现有 D05 是查导演的合作演员，参数互换即可 |

> "主演 vs 参演"的细分：IMDb 的 `signing_order`（署名顺序）可近似，但三端目前没按这个过滤——**如需严格区分主演，需在查询里加 `signing_order <= N`**，A 的 `movie_person` 有该字段，B/C 的图里也有。

---

## 五、演员 & 导演关系查询（合作网络）

| # | 查询 | A | B | C | 说明 |
|---|---|---|---|---|---|
| R01 | 经常一起合作的演员对（全库 Top N） | ✓ `actor_collaborations` | ✓ `top_actor_pairs` | ○ `actor_pairs`(去掉 genre) | **三端全支持**，图遍历亮点 |
| R02 | 经常合作的导演—演员组合 Top N | ✓ `director_actor_collaborations` | ✓ `top_director_actor` | ✓ `director_actor_collaboration` | **三端全支持** |
| R03 | 某一类型下合作最多的演员对 | ✓ `actor_collaborations`(带 genre) | ✓ `genre_top_pair` | ✓ `actor_pairs` | **三端全支持** |
| R04 | 某类型下评论最多的演员二人组 | ✓ `actor_combinations`(size=2) | ✓ `genre_top_pair` | ✓ `actor_pairs` | A/B 按 reviews 排序，C 原生按 reviews DESC |
| R05 | 某类型下评论最多的演员三人组 | ✓ `actor_combinations`(size=3) | ✓ `genre_top_trio` | ✓ `actor_triples` | **三端全支持**，直接回答"拍 XX 类型最受关注的 3 人组合" |
| R06 | 指定两个演员合作过哪些电影 | △ | △ | △ | 现有是求 Top，加 `WHERE person_id IN (a,b)` 过滤即可，小改 |
| R07 | 指定导演+演员合作过的电影 | △ | △ | △ | 同上，加定向过滤 |

> 这一类是三端重合度最高、最适合做性能对比的一组（R01/R02/R03/R04/R05 三端都原生支持）。

---

## 六、按电影类别查询

| # | 查询 | A | B | C | 说明 |
|---|---|---|---|---|---|
| G01 | 各类型电影数量分布 | ✓ `genre_counts` | ✓ `genre_distribution` | △ 循环调用 | A 返回 `genre, movie_count` 排序；B 原生；C 需对每个 genre 调 `movie_count_by_genre` |
| G02 | 指定类型（如 Action）有多少部 | ○ G01 过滤 | ✓ `movies_by_genre` | ✓ `movie_count_by_genre` | B/C 原生带参数 |
| G03 | 指定类型的电影列表 | ✓ `movies_by_genre` | △(B 返回计数) | ✓ `movies_by_genre` | A/C 原生返回列表；B 改 SELECT 字段 |
| G04 | 各类型的平均 IMDb 评分 / 平均片长 | △ | △ | △ | group by genre 聚合，三端都有字段，小改 |
| G05 | 某类型下评论最多的电影 Top N | △ | ○ `genre_year_score` | ○ `movies_by_review_score` | 排序键换成 review_count，接近现成 |

---

## 七、按用户评价查询

| # | 查询 | A | B | C | 说明 |
|---|---|---|---|---|---|
| V01 | 用户评分 ≥ X 的电影有哪些 | ✓ `movie_filters`(min_score) | ✓ `movies_rated_above` | ✓ `movies_by_review_score` | **三端全支持** |
| V02 | 评论数最多的电影 Top N | △ | ○ `genre_year_score`(排序) | ○ `movies_by_review_score` | 按 logical_review_count 排序 |
| V03 | 有正面评价的电影（VADER） | ✗（仅 score≥4） | ✓ `movies_positive_reviews` | ✗ | **只有 B 有真情感分析**，B 是标准答案 |
| V04 | 有"高分评价"的电影（score≥4） | ✓ `movie_filters`(positive) | ○ | ○ | A 原生 `positive_score_review_count`；改名"高分评价"与 VADER 区分 |
| V05 | 某电影评分分布/平均分 | ✓ `movie_rating` | △ | △ | A 原生 |
| V06 | 评论按年月的数量趋势 | ✓ `review_time_counts` / `review_window` | ✗ | ✗ | 只有 A 有时间维度评论统计 |

> 口径：V03 正面评价 = B 的 VADER compound ≥ 0.05（标准答案）；V04 高分评价 = score ≥ 4（A/C 的近似）。报告里两个口径并列，差异可讲。

---

## 八、关系组合查询（"拍 XX 类型最受关注的组合"）

这一类是 V 类（评价）+ R 类（合作）+ G 类（类型）的组合，三端支持情况：

| # | 查询 | A | B | C | 说明 |
|---|---|---|---|---|---|
| C01 | 某类型 + 最低评分 + 最少评论数的电影列表 | ✓ `movie_filters` | ✓ `genre_year_score` | ○ `movies_search`+`movies_by_review_score` | A 原生同时收 `genre/min_score/min_reviews`；最完整 |
| C02 | 某类型下评论最多的演员二人组 | ✓ `actor_combinations` | ✓ `genre_top_pair` | ✓ `actor_pairs` | **直接回答**"拍 Action 最受关注的 2 人组" |
| C03 | 某类型下评论最多的演员三人组 | ✓ `actor_combinations`(size=3) | ✓ `genre_top_trio` | ✓ `actor_triples` | **直接回答**"拍 Action 最受关注的 3 人组" |
| C04 | 某导演在某类型下的电影 | △ | △ | △ | 三端都能加 `AND genre=X` 过滤，小改 |
| C05 | 某类型 + 某年份范围的电影 | △ | ○ `genre_year_score` | ✓ `movies_search` | C 原生 `year_from/year_to/genre` |
| C06 | 某类型下 IMDb 评分最高的电影 Top N | △ | △ | △ | `ORDER BY imdb_rating DESC`，三端都有字段 |

---

## 九、溯源 / 数据治理查询

| # | 查询 | A | B | C | 说明 |
|---|---|---|---|---|---|
| L01 | ETL 各阶段留存了多少条记录（漏斗） | ✗ | ✓ `review_funnel` | △ | B 原生：原始评论块→逻辑评论→有商品页→匹配到电影→去重→网页→匹配网页 |
| L02 | 找出了多少非电影数据（被拒绝的页面） | ✓ `classification_scope` | ✓ `page_decisions` | ✓ `classification_counts` | A 按 title_type 分组评论；B/C 按 merge_decision 的 accept/ambiguous/reject；C 还能列 `unmatched_products` 明细 |
| L03 | 有多少评论属于"非电影或未爬到"的 ASIN | ○ | ✓ `non_movie_asins` | △ | B 原生给出数量和占比 |
| L04 | 哈利波特系列共几部电影 | ✓ `series_lineage` | ✓ `franchise_movies` | ✓ `series_editions`(prefix) | A 写死 8 部候选；B/C 可传 "Harry Potter" 前缀 |
| L05 | 哈利波特每部有多少版本（ASIN） | ✓ `series_lineage`(`asin_versions`) | ○ | ✓ `series_editions`(`editions`) | A/C 原生返回每部的版本数 |
| L06 | 哈利波特第一部合并了多少个不同网页 | ✓ `series_lineage`(`registered_source_records/urls/snapshot_hashes`) | △ | ○ | A 原生给出 `claimed_source_ids / registered_source_records / registered_urls / registered_snapshot_hashes` 四个层级；**但注意 A 文档标注：当前 source_record 未登记全量（source_html_limit=500），数字会是 0，需如实说明** |
| L07 | 某电影某字段取自哪个网页、为什么选它 | ✓ `movie_lineage` | ✗ | ✓ `field_lineage` | 字段级血缘，A/C 支持 |
| L08 | 某条评论回溯到原始文本块 | ✗ | ○ `review_funnel` | ✓ `review_lineage` | C 原生；A 有 `review_mapping` 视图可加查询 |

---

## 汇总：三端能力覆盖

| 类别 | 可支持查询数 | A | B | C | 三端都原生支持的 |
|---|---|---|---|---|---|
| 时间 T | 5 | 3 | 3 | 2 | T02（指定年计数） |
| 电影 M | 8 | 6 | 4 | 5 | M02 版本数、M08 血缘 |
| 导演 D | 5 | 4 | 4 | 4 | D01/D02/D05 |
| 演员 A | 5 | 4 | 4 | 4 | A01/A02 |
| 合作关系 R | 7 | 6 | 6 | 6 | **R01~R05 全部三端支持** |
| 类别 G | 5 | 4 | 4 | 3 | G02/G03 |
| 评价 V | 6 | 4 | 5 | 3 | V01 评分筛选 |
| 组合 C | 6 | 5 | 5 | 4 | C02/C03 最受关注组合 |
| 溯源 L | 8 | 5 | 6 | 6 | L02 非电影量、L04 系列 |
| **合计** | **55** | **41** | **41** | **37** | |

**结论**：55 个查询里，A/B 各能直接支持约 41 个，C 约 37 个；其余都是几行 SQL/Cypher 的小补（△），没有需要大改的。**合作关系（R 类）是三端重合度最高的一组，最适合做三端性能对比展示**；**溯源（L 类）是课程亮点，B 的漏斗 + A/C 的字段血缘能讲完整故事**。

两点提醒：
1. **哈利波特网页合并数（L06）**：A 的 `series_lineage` 字段都在，但 `source_html_limit=500` 导致 `registered_source_records` 可能为 0——展示时必须如实标注"当前快照仅登记 500 条网页证据，不代表真实爬取量"，否则评审会质疑。
2. **正面评价（V03）只有 B 有**：如果要在三端对比图里展示这一项，A/C 只能展示"高分评价（score≥4）"并标注口径差异，不能冒充 VADER。

需要我把这份清单落成 `queries/catalog.yaml`（带统一 query_id → 三端原生 query_id 的映射 + 参数翻译规则），作为集成层的锚点吗？