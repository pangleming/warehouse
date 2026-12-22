# 最小模型

```mermaid
erDiagram
    dim_movie ||--o{ bridge_movie_product : editions
    dim_product ||--o{ bridge_movie_product : maps
    dim_movie ||--o{ fact_review : receives
    dim_product ||--o{ fact_review : reviewed_product
    dim_reviewer ||--o{ fact_review : writes
    dim_date o|--o{ fact_review : utc_review_date
    fact_review ||--|| review_text : content
    fact_review ||--|{ review_source_map : provenance
```

`fact_review` 粒度为去重后的逻辑评论，不是一部电影或一个 ASIN。作品和商品关系保留在桥接表；事实表中的 movie_id 是在全局确认唯一 single 映射后派生的冗余列，便于作品评分聚合。合集不能用同样方式派生。

版本查询枚举桥接表中的商品关系，并显示 relation_type；评分查询只从事实表聚合，不将版本、人物、类型同时连接造成扇出。

日期维度按 UTC Unix 时间生成；ISO 星期为 1=周一、7=周日。作品上映日期保持其原始精度，只有年份时保留 `release_value=YYYY`，不生成不存在的完整日期。

本阶段血缘保留源文件 SHA256、记录序号、原始行范围、canonical/duplicate 映射。尚未迁移原工程全部字段断言和处理边，不能声称已经完成字段级血缘迁移。
