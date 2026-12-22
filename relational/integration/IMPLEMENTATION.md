# B/C后端适配顺序

## 建议顺序

1. 对齐数据版本、主键和电影筛选规则，再导入本引擎的维度/文件/节点关系。
2. 完成health、metadata、contract、queries和结构化错误。
3. 先实现movie_search、movie_versions、movie_rating、movies_by_year，并用fixtures对应case核对。
4. 实现类型、人物、评论时间、字段来源查询。movie_lineage缺失来源时保留最终选择，返回missing_source_record，不能内连接掉整行。
5. 实现组合筛选和合作关系；先聚合评论或按作品去重，再连接演员/类型，避免扇出。
6. 最后实现actor_combinations（二人、三人）、分类范围和series_lineage。
7. baseline全部通过后再加入本引擎优化，更新能力表，并与baseline逐请求核对。

## 参数与输出

完整机器定义在contract-v1.json：每个查询的required_parameters、parameters、defaults、row_schema和ordering共同构成契约。查询参数超出允许集合时返回422，而不是静默忽略。

actor_combinations的行字段随combination_size变化：二人为actor_1/actor_2，三人增加actor_3；两者均有movie_count和review_count。review_window按time_grain返回year、year/month、year/quarter或iso_weekday。不要把分组键统一填NULL增加额外字段。

movie_search和movie_filters的title采用A当前的SQL ILIKE包含模式，A会在用户输入两侧加入`%`，输入中的`%`和`_`仍是模式通配符。如果组内希望改为纯字面包含搜索，应统一升级接口版本，不能单独修改某一后端。

电影不存在的单电影查询（movie_versions、movie_rating、movie_lineage）返回404。合法筛选没有匹配行返回200和空数组。没有评论的已存在作品返回一行计数0、平均分null。API的possibly_truncated在返回行数等于limit时为true，只是保守提示，不保证一定还有下一页。

## JSON数值

ID用字符串，计数用JSON integer（不接受boolean），评分和耗时用number，缺失值用null。不可返回NaN/Infinity。评分和耗时不强制统一小数位数；结果比较容差相对1e-9、绝对1e-6。浮点比较与排序相互独立：最终排序中的并列ID顺序仍需严格一致。

业务结果对比忽略engine、request_id和timing，但不忽略业务行顺序、字段集合、limit、截断标记或快照。不同引擎执行时间不应相等，不应从fixtures复制耗时作为真实执行时间。

## 尚未共同确认的内容

- B/C尚未实现，契约目前是A的参考v1；实现后再共同签收。
- 当前仅22,152条评论，完整SNAP评论扩展属于新数据版本工作。
- title_type=movie的范围、主演定义、真正的文本情感分类、八部核心系列范围需要组内确认。当前均明确保留语义边界。
- 网页源登记缺失不是数据库实现能补齐的字段，不应伪造URL、日期或快照。
