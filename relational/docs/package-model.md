# warehouse-20261215 关系模型

```mermaid
erDiagram
    dim_movie ||--o{ bridge_movie_product : versions
    dim_product ||--o{ bridge_movie_product : matches
    dim_movie ||--o{ bridge_movie_person : credits
    dim_person ||--o{ bridge_movie_person : role
    dim_movie ||--o{ bridge_movie_genre : types
    dim_genre ||--o{ bridge_movie_genre : labels
    dim_product ||--o{ fact_review : reviews
    dim_reviewer ||--o{ fact_review : writes
    dim_date o|--o{ fact_review : utc_date
    dim_movie o|--o{ fact_review : eligible_unique_mapping
    fact_review ||--|| review_text : full_content
```

`src_a_v2` 保存全部 13 张源表，DDL 由 Parquet 字段类型生成，见 `sql/02_package_source.sql`。`dw_a_v2` 的维度、事实、桥接表及主外键见 `sql/02_package_model.sql`；类型桥接由 Python 去重分解 genres 后 COPY 装载。来源字段和历史决策以源表为准，不重新解释为数值 confidence。

这是带多对多桥接的星座模型。评论事实包含原始商品和可空的作品 ID；人物和类型只经作品桥接关联。平均分计算独立聚合事实表，避免人物/类型多值关系导致评论乘倍。

反范式部分仅包含由唯一商品映射派生的评论 movie_id，用于避免每次评分查询重新检查匹配关系；作品评分汇总表、分区和性能实验尚未实现。

电影标题检索允许显示所有源类型供核查。统计查询默认筛选 `is_movie_eligible=true`，该值由 `title_type='movie'` 派生。商品发行原文与作品上映年份分别保存；日期维度只对应评论时间。

商品缺失资料时以 `metadata_missing` 显式标记。来源登记缺失时保留原 ID，并由血缘接口返回缺失状态。不要对未登记的来源 ID 强行添加外键或制造来源记录；已知核心业务关联则以数据库外键强制验证。
