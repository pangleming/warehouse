# A：关系型数据仓库存储设计说明

版本：A交接1.0.0，2026-12-19。平台：openGauss 6.0.0。当前输入：warehouse-20261215，指纹以`integration/dataset-lock.json`为准。

## 一、职责和整体协同

A负责关系型仓库、建模、装载、索引/分区/反范式、测试和8001 HTTP服务。B的Spark文件仓库与C的图数据库应从同一组13张Parquet表建立本系统模型，共用自然ID和统计口径，通过共同HTTP契约被界面调用。三种存储是独立的查询执行后端；目前B/C尚未完成，未进行三引擎性能排名。

输入含作品45,517、商品173,120、人物280,594、评论22,152、用户18,092及关系/治理数据，共2,365,507行。默认电影分析保留34,714部title_type=movie；tvMovie 5,093部、video 5,710部留在仓库但不进入默认电影聚合。评论源处理参数review_max_lines=200000、source_html_limit=500，不能标称为完整SNAP全量。

## 二、逻辑模型与粒度

采用带多值桥接的星座模型：[ER图](../package-model.md)。自然键保持IMDb tconst、nconst、Amazon ASIN及源匿名用户ID。作品与商品版本分离，一个作品可对应多个ASIN，合集/歧义关联不摊分到各作品评分。

| 结构 | 粒度/键 | 用途 |
|---|---|---|
| dim_movie | movie_id | 作品名、年份、片长、源类型、默认电影标记 |
| dim_product | product_id=ASIN | 商品标题、媒介格式、发行原文、缺失资料标记 |
| dim_person | person_id | 人物姓名及源人物资料 |
| dim_reviewer | reviewer_id | 评论用户及显示名 |
| dim_date | date_key=YYYYMMDD | UTC评论日期，年/月/季度/ISO星期 |
| dim_genre | genre | 去重的源类型标签 |
| bridge_movie_product | movie_id+product_id | 商品匹配证据、置信度、合集标记 |
| bridge_movie_person | movie_id+person_id+role | 演职员角色及署名顺序 |
| bridge_movie_genre | movie_id+genre | 电影多类型关联 |
| fact_review | logical_review_id | 一条源逻辑评论、评分、时间、原商品、可空作品 |
| review_text | logical_review_id | 完整summary和正文，避免聚合扫描长文本 |
| product_movie_resolution | product_id | 全局映射数量及唯一可纳入评分的作品 |

日期维度只用于评论时间，作品只有上映年份时保留year精度。商品release_date_raw不冒充作品首映日期。演员只采用actor/actress，导演独立；署名顺序未自动解释为主演。

来源、字段断言、最终选择、评论映射、人物别名和合并决策均在src_a_v2保留，通过dw_a_v2只读视图提供。缺失的source_record不会被虚构，也不会因内连接而丢弃字段选择。

## 三、物理模型与装载

完整DDL位于：

- `sql/02_package_source.sql`：13张源表，依据实际Parquet类型生成，原字符串来源置信度原样保存。
- `sql/02_package_model.sql`：维度、事实、桥接、主外键和基础索引。
- `sql/03_optimization.sql`：物化评分、人物角色投影、无索引实验副本。
- `sql/03_review_partitions.sql`：根据实际年份生成的分区副本DDL。

原文件只读；先校验manifest行数/列名、关键自然键唯一性和源文件SHA256，再分批导出COPY流。src_a_v2按表事务装载并保存指纹/行数检查点；失败整表回滚，已完成表可复用。不同快照拒绝沿用检查点。模型和数量/参考结果核验在单事务内完成，验证后登记dataset。

业务约束包含维度主键、桥接复合主键、事实到商品/用户/日期/电影外键及正文外键。2,819条评论涉及的79个ASIN缺少商品资料时，显式创建metadata_missing商品记录承接外键；不删除评论或推断电影身份。商品维度总数因此为173,199。

同快照重跑不追加记录。独立的dw_a_pilot保留最早3部电影试验，当前所有业务查询使用dw_a_v2。数据更新采用新快照/命名空间，不跨不同ID规则混装。

## 四、存储优化和反范式

基础索引覆盖电影年份、评论作品/日期、人物角色作品、类型作品、字段选择和源ID。参数绑定且不开放任意SQL，API使用SELECT账号、连接池和15秒语句超时。

评论事实冗余movie_id：只从全局唯一、非合集且指向默认电影的商品映射派生，减少每次评分查询重复解释关系。人物投影对(作品,人物,actor/director)去重，避免演员兼任多个角色放大合作计数。

movie_rating物化每部作品评论数、有效评分数、评分总和、均分和≥4分评论数。聚合不能对各商品平均分再次取平均；必须总分/有效评分数。文本与数值事实垂直拆分，作品评分不JOIN全部人物和类型而产生扇出。

评论分区副本按UTC评论年份分区（1998～2012），另有未知、早期、未来分区。原nullable date_key不变，额外partition_date_key=-1承接未知日期，保留一条缺失日期评论。本地日期索引用于窗口裁剪。该副本属于固定快照的查询优化结构，原事实主外键约束仍在dw_a_v2。

优化空间代价约：评分表4.74MiB、人物投影51.47MiB、分区副本4.64MiB；实验用无索引副本3.36MiB。数值含对应索引，详见optimization-build.json。源快照改变后必须重建物化结构。

## 五、测试与交付

| 用例 | 期望与证据 |
|---|---|
| 清单行数/字段/源键核对 | 13表一致，package-lock.json |
| 重跑装载 | 检查点复用，数量不增加，package-load-verification.json |
| 文本和评论守恒 | 正文双向EXCEPT为0，全部22,152评论及原评分保留 |
| 缺失商品 | 79条显式标记，不虚构信息 |
| 唯一作品归属 | 非电影或歧义关系不进入作品评分 |
| UTC日期 | Unix时间与日期维度一致，缺失日期保留 |
| 演员合作与组合 | 从源表用Python集合/组合独立计算，前100名一致 |
| 分区副本 | 原列双向EXCEPT为0，数量和评分总和一致 |
| API错误和参数 | 未知查询/非法参数422，未知电影404，超时504，忙/不可用503 |
| 权限与绑定 | reader更新被拒绝；参数按值绑定 |
| 通用接口 | 23个成功样例、6个错误样例，16类目录和动态行结构 |

验收日志位于output，接口样例和B/C独立检查器位于integration。此文档与[A项目报告](A-project-report.md)、[运行交接](A-runbook.md)、[答辩提纲](A-defense-notes.md)一起构成A的最终材料。B/C联调仍需其服务就绪后执行。
