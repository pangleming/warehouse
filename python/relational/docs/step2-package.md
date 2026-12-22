# 第二步：用户提供的 warehouse Parquet 包

输入位于 `D:\learning\Database\warehouse`（2026-12-17整理时已去掉重复嵌套层）。与 Python 代码目录 `relational/warehouse` 是两个不同目录。导出程序也兼容原先解压产生的 `warehouse/warehouse` 布局。

## 已完成

13 张 Parquet 表全部导入 `src_a_v2`，每文件行数、列名和唯一键已检查，并记录输入文件 SHA256、COPY 文件 SHA256 和整个快照 fingerprint。加载按表提交检查点；表加载失败会整表回滚。相同快照重跑会核验数量、复用已有表，不重复追加；不同快照会拒绝复用。模型构建和核验在单个事务中完成。

| 数据 | 数量 |
|---|---:|
| 输入作品 | 45,517 |
| 默认纳入分析的 movie | 34,714 |
| tvMovie（默认排除，保留） | 5,093 |
| video（默认排除，保留） | 5,710 |
| 输入商品 | 173,120 |
| 人物 | 280,594 |
| 作品—人物关系 | 781,252 |
| 商品—作品关系 | 90,092 |
| 逻辑评论 | 22,152 |

`dw_a_v2` 模型包括作品、商品、人物、用户、UTC 评论日期和类型维度，以及三个作品桥接表、评论事实和正文表。源自然 ID 原样保留：作品为 IMDb tconst，商品为 ASIN，人物为 nconst。源别名、评论映射、字段断言、选择、合并决策和来源登记通过只读视图提供。

评论事实粒度为源包的一条逻辑评论。商品对应唯一作品、`supports_bundle=false` 且作品类型为 `movie` 时才派生 movie_id；其余评论仍保留，但 movie_id 为 NULL。评分只聚合有效的 1～5 分。当前默认电影范围内有 12,130 条评论，其中 12,129 条有效评分，总分 49,836。无评论作品返回评论数 0、平均分 NULL。

类型桥接按源 `genres` 的逗号分隔生成，以 (movie_id, genre) 唯一；人物角色原样保留，尚未把演员署名顺序推断为“主演”。只有上映年份，不能提供真实上映月份/星期统计。月度评论统计使用 UTC 评论日期。

## 数据质量边界

- 清单参数为 `review_max_lines=200000`、`source_html_limit=500`。本次装载覆盖提供包的全部记录，评论不是完整 SNAP 全量。
- 2,819 条评论涉及的 79 个 ASIN 在商品表缺失。数仓新增 79 条 `metadata_missing=true` 商品记录承接外键，未虚构标题或作品映射。商品维度总数因此为 173,199。
- 172,620 条商品的来源 ID 未出现在 `source_record`；140,021 条字段断言的来源登记缺失。缺失字段按原样保留；血缘接口显式返回 `missing_source_record`。全部 chosen_assertion_id 都存在。
- 默认电影范围暂取 IMDb `title_type=movie`。`tvMovie` 与 `video` 并非已经判定“没有价值”，本包保留其实体；若小组确定更宽的电影范围，需要三引擎同步修改筛选口径。
- 包中 `supports_bundle` 全为 false，这仅是源包标记，不能当作独立证明没有合集。多个作品映射仍保守排除在电影评分外。
- 新旧包 ID 规则不同，不自动与 baseline-v1 的合成 mov_ ID 混装。原始网页解析结果不在此处另行追加，避免重复导入组员已经整合的数据。

## 运行与接口

数据库仍是独立容器 `amazon-movie-a-db`，保留旧 `dw_a_pilot`。原 15432 端口被其他项目占用，本次 A 改为 `127.0.0.1:15433`，`.env` 已同步；API 为 `127.0.0.1:8001`。

```powershell
cd D:\learning\Database\relational
# 当前机器已有 Anaconda pyarrow；-s 禁用用户级 NumPy，避免遮蔽 base 环境。
python -s -u -m warehouse.prepare_package
.venv\Scripts\python.exe -u -m warehouse.load_package
.venv\Scripts\python.exe -m warehouse.verify_package
.venv\Scripts\python.exe -m uvicorn warehouse.package_api:app --host 127.0.0.1 --port 8001
```

另一个终端运行 `.venv\Scripts\python.exe -m warehouse.smoke_package`。重启数据库用 `docker compose start database`。已启动的 API 不需要重复启动。

Parquet 导出依赖现有 Anaconda 的 pyarrow，精确版本记录在 `output/package-lock.json`。API/装载使用本项目独立 `.venv` 和原 requirements-lock。无需安装或改动 base 包。

| query_id | 参数 | 行为 |
|---|---|---|
| movie_search | title | 标题检索，显示源类型和是否纳入电影分析 |
| movie_versions | movie_id | 枚举 ASIN 商品版本和匹配证据 |
| movie_rating | movie_id | 默认电影范围内的逻辑评论评分 |
| movies_by_year | 无 | 按上映年份统计 movie |
| movies_by_genre | genre | 按类型列出电影 |
| genre_counts | 无 | 各类型电影数量（多类型电影各计一次） |
| person_movies | person_id | 人物作品和原始角色 |
| review_time_counts | 无 | 按评论年、月统计已映射 movie 评论 |
| movie_lineage | movie_id | 最终字段、候选断言及来源定位/缺失状态 |

所有查询支持 `limit`（1～1000），返回 `returned_rows`；达到上限时 `possibly_truncated=true`。这是有上限的初期查询接口，尚无分页，也未与 B/C 完成协议对齐。无关参数拒绝处理，不静默忽略。

```json
{"query_id":"movie_rating","params":{"movie_id":"tt0438488"}}
```

## 验收与后续

- `output/package-lock.json`：文件哈希、包范围、质量统计、独立参考结果。
- `output/package-load-verification.json`：13 表数量、模型守恒、6 部电影参考结果及重跑状态。
- `output/package-api-verification.json`：9 类实际 HTTP 查询，年份数量与参考评分核对，非法参数验证。
- `output/package-database-verification.json`：正文完整保留、评论守恒、UTC 日期、唯一作品归属、只读权限。
- `output/unit-tests.xml`：7 项测试。

本次只增加基本索引并更新统计信息；分区、演员合作组合、综合过滤、正面评论、哈利波特审核归并和优化前后性能实验仍待后续完成。当前标题搜索结果不能充当哈利波特系列最终溯源计数。已有字段来源缺失也不能由数仓凭空补齐。
