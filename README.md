# Amazon Movies & TV 数据仓库流水线

从 Amazon 商品页原始 HTML 与 IMDb 原始数据集出发，经过解析、电影分类、IMDb 匹配、人员投影，
最终生成一组可直接用于图数据库 / 应用层计算的 **parquet 数仓表**，并接入 **A（关系型）/ B（Spark）/ C（Neo4j）**
三个查询子系统与统一 Web 应用。

整条链路一条命令跑通，各阶段也可单独执行。

---

## 当前验收版本（2026-12-27）

本分支包含完整数据集上的三端查询修复、统计优化、统一网页和实测证据。原有 `doc/` 文档由组员继续维护，本次未修改。

- 实测环境：Windows、Docker Desktop；openGauss 6.0.0、Spark 4.0.0、Neo4j 5.26。
- 54 项查询，158 次受支持调用通过，0 次报错；A/C 的文本情感和原始 ETL 漏斗共 4 次调用明确不支持。
- 公共输入：207,720 个商品页面、50,129 个 IMDb 影视条目、303,146 个人物、7,880,399 条原始评论。A/C 保留 6,534,434 条评论，B 按影片跨版本去重为 1,233,347 条。影视条目包含 movie、tvMovie、video；严格电影统计限定 movie。
- 四组电影类型统计已核对一致。其余查询的范围或评论去重规则有差异，不能直接用耗时作跨引擎排名。
- A 七组、Spark 五组、Neo4j 三组优化前后成对实验均通过同结果验证。原始轮次、参数、资源配置和执行计划保存在下方证据目录；Spark 有两项优化后稍慢，也如实保留。

完整原始数据、Parquet、数据库卷及凭据不上传 Git。仅克隆代码不会自动获得已装载的数据库。浏览器可以从 Mac 访问已部署的 Web；Mac 本地部署三端尚未验证，Windows 的 `.bat` 和 `Scripts/python.exe` 路径不能直接在 Mac 使用。

| 位置 | 用途 |
| --- | --- |
| [运行说明](deployment/README.md) | 启动网页、连接已有三端及环境变量 |
| [验收证据](artifacts/validation-20261227/README.md) | 数量、同结果与边界核对 |
| [性能实测](artifacts/performance-20261227/paired-report.md) | Spark / Neo4j 成对实验 |
| [A 性能实测](python/relational/output/benchmark-report.md) | openGauss 成对实验 |
| [本机整合脚本](tools/local-integration/README.md) | 已执行装载、刷新和复测流程，需原目录布局 |

## 1. 目录结构

```
.
├── requirements.txt
├── queries.md                  # 54 条查询规格（A/B/C 三端落地清单）
├── data/
│   ├── raw/                     # 输入：IMDb 原始数据集 + 原始评论
│   │   ├── title.basics.tsv.gz
│   │   ├── title.crew.tsv.gz
│   │   ├── title.principals.tsv.gz
│   │   ├── name.basics.tsv.gz
│   │   └── movies.txt.gz        # Amazon Movies&TV 原始评论块
│   ├── raw_htmls/               # 输入：爬取的商品页快照
│   │   └── <2位前缀>/<ASIN>.html.gz
│   └── full/
│       ├── out/                 # 中间产物（csv/jsonl/pkl）
│       └── warehouse/           # 输出：parquet 数仓表（A/B/C 三端共享输入）
├── artifacts/
│   ├── query-coverage.md       # 54 条查询的三端落地实测清单
│   └── query-verify.json        # 验收原始证据（行数/耗时）
└── python/
    ├── run_pipeline.py          # 端到端编排入口
    ├── pipeline/config.py       # 集中路径配置
    ├── asin_parse_match/
    │   └── scripts/
    │       ├── parse_pages.py   # 1. 解析网页
    │       ├── classify.py      # 2. 电影分类
    │       ├── imdb_index.py   # 3. IMDb 标题索引
    │       ├── match_imdb.py   # 4. IMDb 匹配
    │       ├── link_people.py   # 5. 人员投影
    │       └── common.py        # 公共文本/标题/人名工具
    ├── warehouse/
    │   ├── schema.py            # 13 张表的列定义（单一事实来源）
    │   └── build_warehouse.py   # 6. 生成 parquet
    │
    ├── relational/             # A 端：关系型（本次使用 openGauss 6.0.0）
    │   └── warehouse/
    │       ├── package_api.py    # FastAPI 查询服务（端口 8001）
    │       ├── package_queries.py
    │       ├── advanced_queries.py
    │       ├── load_package.py # 把 warehouse parquet 装进关系型数仓
    │       └── prepare_package.py
    │
    ├── spark/                   # B 端：Apache Spark 4.0
    │   ├── common.py            # SparkSession 与表注册
    │   ├── queries.py            # 应用查询（baseline / optimized）
    │   ├── lineage.py           # 血缘与质量查询
    │   ├── optimize.py           # 构建优化表
    │   ├── benchmark.py         # 基准
    │   └── server.py            # HTTP 外壳（端口 8002）
    │
    ├── graph_c/                 # C 端：Neo4j 5.26
    │   ├── load_graph.py        # parquet -> Neo4j
    │   ├── queries.py           # Cypher 查询
    │   └── api.py               # HTTP 查询服务（端口 8003）
    │
    └── app/                     # 统一 Web 应用（端口 8088）
        ├── catalog.py           # 54 条查询的三端映射表
        ├── engine_remote.py    # A/B/C 远端适配器（只走 HTTP）
        ├── server.py            # 后端网关 + 静态前端
        ├── verify_queries.py    # 逐条验收脚本
        └── web/                 # 前端（index.html / app.js / style.css）
```

> 原始数据与派生产物体积较大，默认被 `.gitignore` 排除，需自行准备。

---

## 2. 环境准备

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

依赖：`beautifulsoup4`、`lxml`、`pandas`、`pyarrow`。Python 3.10+。

---

## 3. 数据准备

1. **IMDb 数据集**（TSV，`\N` 表示空）：放入 `data/raw/`
   - `title.basics.tsv.gz`、`title.crew.tsv.gz`、`title.principals.tsv.gz`、`name.basics.tsv.gz`
2. **原始评论**：`data/raw/movies.txt.gz`（Amazon Movies&TV 键值对文本，以空行分块）
3. **商品页快照**：`data/raw_htmls/<2位前缀>/<ASIN>.html.gz`

> 网页目录支持多层子目录，解析阶段会递归匹配 `**/*.html.gz`。

---

## 4. 一键运行

```bash
# 全流程：原始网页 + IMDb -> out -> warehouse parquet
python3 python/run_pipeline.py

# 只解析前 500 个网页，快速验证链路
python3 python/run_pipeline.py --sample 500

# 只打印将执行的命令，不真正运行
python3 python/run_pipeline.py --dry-run

# 查看阶段列表
python3 python/run_pipeline.py --list

# 已有解析结果，直接从分类（第 2 阶段）开始
python3 python/run_pipeline.py --stage 2

# 已有 classification/movies/review.csv，直接从匹配（第 3 阶段）开始
python3 python/run_pipeline.py --stage 3
```

阶段编号（`imdb_index` 为自动前置，不占编号）：

| 编号 | 阶段 | 需要的输入 |
|---|---|---|
| 1 | `parse_pages` | `data/raw_htmls/**/*.html.gz` |
| 2 | `classify` | `out/pages.jsonl` |
| 3 | `match_imdb` | `out/movies.csv` + IMDb 原始数据 |
| 4 | `link_people` | `out/matched.csv` + 过滤后的 `_*.tsv` |
| 5 | `warehouse` | `out/*.csv`、`persons.csv`、`person_roles.csv`、`data/raw/movies.txt.gz` |

每个阶段开跑前会检查输入，缺失时直接报错并列出缺少的文件，不会跑到一半才失败。

常用参数：

| 参数 | 说明 |
|---|---|
| `--stage N` | 从第 N 个业务阶段开始（1~5） |
| `--from / --to` | 按阶段名指定区间，如 `--from classify --to match_imdb` |
| `--skip-existing` | 产物已存在则跳过该阶段 |
| `--sample N` | 仅解析前 N 个网页（快速验证） |
| `--review-max-lines N` | warehouse 阶段评论读取行数上限，`0` 全量 |
| `--source-html-limit N` | warehouse 阶段计算哈希的网页数上限，`0` 全量 |
| `--data / --raw-html / --out / --warehouse` | 覆盖默认路径 |

---

## 5. 阶段说明

| # | 阶段 | 输入 | 主要输出 |
|---|---|---|---|
| 1 | `imdb_index` | `data/raw/title.basics.tsv.gz` | `out/imdb_title_index.pkl`、`imdb_title_key_types.pkl` |
| 2 | `parse_pages` | `data/raw_htmls/**/*.html.gz` | `out/pages.jsonl` |
| 3 | `classify` | `out/pages.jsonl` + IMDb 标题键 | `out/classification.csv`、`movies.csv`、`review.csv` |
| 4 | `match_imdb` | `out/movies.csv` + IMDb 数据集 | `out/matched.csv`、`ambiguous.csv`、`unmatched.csv`（及过滤用 `_*.tsv`） |
| 5 | `link_people` | `out/matched.csv` + 过滤后的 IMDb 人员表 | `out/persons.csv`、`person_roles.csv` |
| 6 | `warehouse` | `out/*` + `data/raw/movies.txt.gz` | `warehouse/*.parquet`、`_manifest.json` |

每个阶段也可单独执行，例如：

```bash
python3 python/asin_parse_match/scripts/parse_pages.py
python3 python/warehouse/build_warehouse.py --review-max-lines 200000
```

> `imdb_index` 检测到 `out/imdb_title_index.pkl` 与 `imdb_title_key_types.pkl` 已存在时会直接跳过
> （约省 80 秒）；需要重建时加 `--force`。

---

## 6. 数仓表（warehouse，parquet）

| 表 | 主键 | 内容 |
|---|---|---|
| `movie` | `movie_id`(tconst) | 名称、年份、时长、类型、评分 |
| `product` | `product_id`(ASIN) | 版本、格式、发售、Amazon 星级 |
| `product_movie` | `(product_id, movie_id)` | 商品↔电影关系、匹配依据、合集标志 |
| `person` | `person_id`(nconst) | 规范名、生卒、职业、作品统计 |
| `person_alias` | `(person_id, alias_norm)` | 别名写法及来源（IMDb / Amazon 页面） |
| `movie_person` | `(movie_id, person_id, role)` | 角色、署名顺序、角色名、来源 |
| `reviewer` | `reviewer_id` | 匿名用户 ID、显示名、评论数 |
| `review` | `review_id` | 商品、评论人、标题、正文、评分、时间 |
| `review_mapping` | `logical_review_id` | 逻辑评论↔原始评论块及回溯证据 |
| `source_record` | `source_record_id` | 来源地址、快照哈希、原始定位、获取时间 |
| `field_assertion` | `assertion_id` | 字段候选值、来源、抽取规则、置信度、质量状态 |
| `field_selection` | `selection_id` | 最终取值、采用的候选、选择理由 |
| `merge_decision` | `decision_id` | 商品-电影匹配的接受/歧义/拒绝证据 |

列定义见 [python/warehouse/schema.py](python/warehouse/schema.py)；每次运行会生成
`warehouse/_manifest.json`（含行数、列清单、运行参数、生成时间）。

### 6.1 字段说明（逐表）

通用约定：

- 每张表一个 parquet 文件，列顺序以 `schema.py` 为准；
- 数值列缺失为 `NaN`，字符串列缺失为空串 `""`（IMDb 的 `\N` 已统一转为空）；
- 时间统一为 UTC ISO 8601 字符串；
- 溯源链：`source_record` → `field_assertion` → `field_selection`。

#### movie（电影主表，主键 `movie_id`）

| 字段 | 类型 | 含义 |
|---|---|---|
| `movie_id` | string | IMDb `tconst`，如 `tt0054215`，全表唯一 |
| `primary_title` | string | IMDb 主标题 |
| `original_title` | string | IMDb 原始语言标题，与主标题不同时才有值 |
| `start_year` | int | IMDb 首映/首播年份 |
| `runtime_minutes` | int | 片长（分钟） |
| `genres` | string | IMDb 类型，逗号分隔，如 `Horror,Mystery,Thriller` |
| `title_type` | string | IMDb `titleType`，本库实际取值：`movie` / `tvMovie` / `video` |
| `imdb_rating` | float | IMDb 评分 0~10。取自 Amazon 页面（Prime Video hydration 或商品页 IMDb 标识），同一部片有多个 ASIN 时取最大值；为空表示页面未提供 |
| `n_product_editions` | int | 关联到该片的商品数（去重 ASIN 数），合集/多版本时大于 1 |

#### product（商品表，主键 `product_id`）

| 字段 | 类型 | 含义 |
|---|---|---|
| `product_id` | string | Amazon ASIN，如 `B00008L3M8` |
| `title` | string | 商品页标题原文 |
| `media_format` | string | 从页面推断的载体：`DVD` / `VHS` / `Blu-ray` / `Prime Video` 等 |
| `format_values` | string | 页面上出现的全部格式写法，用竖线拼接（保留原始差异） |
| `studio` | string | 制片/发行/厂牌 |
| `release_date_raw` | string | 页面原始发售日期文本，未做归一化 |
| `amazon_rating` | float | Amazon 星级 0~5，来自 `#acrPopover`；为空表示页面未展示 |
| `breadcrumb` | string | 面包屑类目，如 `Movies & TV > Featured Categories` |
| `source_record_id` | string | 对应 HTML 快照的源记录 ID；为空表示该 ASIN 未计算快照哈希（受 `--source-html-limit` 截断） |
| `source` | string | 固定 `amazon_page` |

#### product_movie（商品↔电影关系，联合主键 `product_id + movie_id`）

| 字段 | 类型 | 含义 |
|---|---|---|
| `product_id` | string | ASIN |
| `movie_id` | string | IMDb `tconst` |
| `match_basis` | string | 匹配证据，如命中的标题键、导演/演员佐证 |
| `match_confidence` | string | 匹配置信度：`high` / `medium` / `low` |
| `title_similarity` | float | 标题相似度 0~1 |
| `director_matches` | int | 导演姓名匹配个数 |
| `actor_matches` | int | 演员交集个数 |
| `supports_bundle` | bool | 该 ASIN 是否匹配到多部电影（合集/套装） |
| `source` | string | 固定 `imdb_match` |

#### person（人员主表，主键 `person_id`）

| 字段 | 类型 | 含义 |
|---|---|---|
| `person_id` | string | IMDb `nconst`，如 `nm0000033` |
| `canonical_name` | string | IMDb 规范名 |
| `birth_year` / `death_year` | int | 出生/去世年份 |
| `professions` | string | IMDb 职业标签，逗号分隔 |
| `external_id` | string | 外部 ID，与 `person_id` 相同（保留通用字段名） |
| `external_id_source` | string | 固定 `imdb` |
| `n_titles` | int | 在**本库 matched 范围**内参与的不同电影数（所有角色合并去重） |
| `n_director` | int | 在 `title.crew` 中署名 director 的片数 |
| `n_writer` | int | 在 `title.crew` 中署名 writer 的片数 |
| `n_cast` | int | 在 `title.principals` 中 category 为 `actor`/`actress` 的片数 |
| `n_other` | int | 其他岗位（制片/摄影/配乐/选角/剪辑等非导演编剧演员）署名的片数 |

> 注意：`n_director + n_writer + n_cast + n_other` 不一定等于 `n_titles`。
> 一人在同一部片身兼多职会被分项重复计数（如希区柯克在 *Saboteur* 既是导演又是编剧），
> 而 `n_titles` 按片去重；此外 `n_titles` 覆盖全部角色类别。

#### person_alias（人员别名，联合主键 `person_id + alias_norm`）

| 字段 | 类型 | 含义 |
|---|---|---|
| `person_id` | string | 所属人员 `nconst` |
| `alias` | string | 别名原文 |
| `alias_norm` | string | 归一化后的别名（小写、去标点、压缩空白） |
| `alias_type` | string | `primary`（IMDb 规范名）或 `page_name`（Amazon 页面写法） |
| `source` | string | `imdb_name_basics` 或 `amazon_page` |
| `observed_count` | int | 该写法在页面中出现的次数；`primary` 固定为 1 |

#### movie_person（电影↔人员边表，联合主键 `movie_id + person_id + role`）

| 字段 | 类型 | 含义 |
|---|---|---|
| `movie_id` | string | IMDb `tconst` |
| `person_id` | string | IMDb `nconst` |
| `role` | string | IMDb category：`director` / `writer` / `actor` / `actress` / `producer` / `composer` / `cinematographer` / `casting_director` / `editor` / `self` / `archive_footage` 等 |
| `signing_order` | int | IMDb `ordering`，越小越靠前；来自 `title.crew` 的导演/编剧边为空 |
| `character_name` | string | 饰演角色名，来自 `title.principals.characters` |
| `source` | string | `imdb_crew`（导演/编剧）或 `imdb_principals`（其余署名） |

#### reviewer（评论用户，主键 `reviewer_id`）

| 字段 | 类型 | 含义 |
|---|---|---|
| `reviewer_id` | string | `sha1(userId)[:16]` 匿名哈希，与原始用户 ID 一一对应 |
| `display_name` | string | 评论者显示名（取该用户最新出现的一条） |
| `review_count` | int | 该用户在本库内的评论条数 |

#### review（评论事实表，主键 `review_id`）

| 字段 | 类型 | 含义 |
|---|---|---|
| `review_id` | string | 逻辑评论 ID = `sha1(asin|userId|time)[:16]` |
| `product_id` | string | 评论所属 ASIN。**可能不在 `product` 表中**：评论语料覆盖全品类，商品表只有爬取过的 ASIN |
| `reviewer_id` | string | 外键 → `reviewer.reviewer_id` |
| `summary` | string | 评论标题 |
| `review_text` | string | 评论正文 |
| `score` | float | 评分 1~5 |
| `review_time` | int | Unix 时间戳（秒） |
| `review_datetime` | string | 上述时间的 UTC ISO 表示 |
| `helpfulness` | string | 有用性原始值，格式 `有帮助数/总投票数` |

#### review_mapping（逻辑评论↔原始评论块，主键 `logical_review_id`）

| 字段 | 类型 | 含义 |
|---|---|---|
| `logical_review_id` | string | 外键 → `review.review_id` |
| `raw_review_id` | string | 原始评论块全文的 `sha1`，用于识别重复块 |
| `product_id` | string | 该评论的 ASIN |
| `reviewer_id` | string | 该评论的用户哈希 |
| `match_evidence` | string | 定位证据，格式 `asin+user+time;line:N`（N 为原始文件行号） |

> 当前数据中逻辑评论与原始块是 1:1；同一 `(asin, 用户, 时间)` 的重复块只保留第一条。
> 这张表的作用是保留"评论 → 原始文本块"的回溯能力。

#### source_record（源记录登记，主键 `source_record_id`）

| 字段 | 类型 | 含义 |
|---|---|---|
| `source_record_id` | string | 源记录 ID，前缀 `sr_` |
| `source_type` | string | `imdb_tsv` / `amazon_review_file` / `amazon_html` / `amazon_review` |
| `source_uri` | string | 相对项目根目录的文件路径 |
| `snapshot_hash` | string | 内容哈希：HTML 为整文件 `sha1`，单条评论为块文本 `sha1`；IMDb TSV 与 3.3GB 评论文件为空（跳过计算） |
| `raw_locator` | string | 文件内定位：`asin:B000...` 或 `line:12345` |
| `fetched_at` | string | 抓取时间（优先取爬虫日志），缺失时用文件 mtime |
| `entity_hint` | string | 关联提示，网页/评论为 ASIN，IMDb 文件为空 |

#### field_assertion（字段候选值，主键 `assertion_id`）

| 字段 | 类型 | 含义 |
|---|---|---|
| `assertion_id` | string | 候选 ID，前缀 `fa_` |
| `entity_type` | string | 固定 `movie` |
| `entity_id` | string | `movie_id`（tconst） |
| `field_name` | string | 被断言的字段：`title` / `start_year` / `runtime_minutes` / `genres` |
| `candidate_value` | string | 该来源给出的候选值 |
| `source_type` | string | `imdb_tsv` 或 `amazon_page` |
| `source_record_id` | string | 外键 → `source_record.source_record_id` |
| `extract_rule` | string | 抽取规则：`direct_column`（IMDb 直接列）、`title_selector`、`release_year_pattern`、`runtime_pattern`、`genre_breadcrumb` |
| `confidence` | string | `high`（IMDb）/ `medium`（Amazon） |
| `quality_status` | string | `accepted`（IMDb 权威值）/ `candidate`（待选候选） |

#### field_selection（字段最终取值，主键 `selection_id`）

| 字段 | 类型 | 含义 |
|---|---|---|
| `selection_id` | string | 选择记录 ID，前缀 `fs_` |
| `entity_type` | string | 固定 `movie` |
| `entity_id` | string | `movie_id`（tconst） |
| `field_name` | string | 被选择的字段 |
| `chosen_value` | string | 最终采用的值 |
| `chosen_assertion_id` | string | 外键 → `field_assertion.assertion_id` |
| `candidate_count` | int | 参与竞争的候选数量 |
| `selection_rule` | string | `imdb_authoritative`（IMDb 优先）或 `only_candidate`（仅 Amazon 有值） |
| `reason` | string | 选择理由的自然语言说明 |
| `confidence` | string | `high` / `medium` |

#### merge_decision（匹配决策，主键 `decision_id`）

| 字段 | 类型 | 含义 |
|---|---|---|
| `decision_id` | string | 决策 ID，前缀 `md_` |
| `entity_type` | string | 固定 `product_movie` |
| `target_entity_id` | string | 匹配到的 `movie_id`（tconst）；`reject` 时为空 |
| `source_entity_id` | string | 发起匹配的 ASIN |
| `decision` | string | `accept`（已匹配）/ `ambiguous`（多候选歧义）/ `reject`（未匹配） |
| `rule` | string | 命中的匹配规则或拒绝原因 |
| `evidence` | string | 证据详情；`ambiguous` 记录次优候选，`reject` 记录最佳尝试证据 |
| `confidence` | string | `high` / `medium` / `low` |


### 人工核查

```bash
python3 python/warehouse/export_review.py
# 产物：data/full/review/quality_report.html + 每表一个 CSV（UTF-8 BOM）
```

报告包含：各表行数、主键重复、逐列空值率、类别分布、外键完整性、样例行。
常用参数：`--csv-rows 0`（CSV 全量）、`--tables movie,person`（只导部分）、
`--sample 50`（报告中样例行数）、`--no-csv`（只出报告）。

字段级溯源关系：

```
field_assertion.source_record_id -> source_record.source_record_id
field_selection.chosen_assertion_id -> field_assertion.assertion_id
product_movie -> movie.movie_id / product.product_id
movie_person -> movie.movie_id / person.person_id
```

---

## 7. 路径与接口约定

所有路径集中定义在 `python/pipeline/config.py`，可用环境变量覆盖：

| 环境变量 | 默认值 |
|---|---|
| `DATA_DIR` | `<项目根>/data` |
| `RAW_HTML_DIR` | `<DATA_DIR>/raw_htmls` |
| `OUT_DIR` | `<DATA_DIR>/full/out` |
| `WAREHOUSE_DIR` | `<DATA_DIR>/full/warehouse` |

`run_pipeline.py` 会把这些变量注入子进程，因此各阶段脚本无需改动即可换目录运行。
`--sample N` 通过 `PARSE_LIMIT` 环境变量传递给 `parse_pages.py`。

---

## 8. 部署与启动服务

整套系统由 **4 个进程**组成，全部监听本机回环地址。任何一个查询都先经应用层网关，再由网关
转发给 A/B/C 三端之一；应用层不直读 parquet。

### 8.1 端口一览

| 进程 | 端口 | 角色 |
|---|---|---|
| A 端数据库容器 `mm-a-db` | 15433（PG 协议） | openGauss 协议兼容执行引擎（本机用 PostgreSQL 16） |
| A 端查询服务（FastAPI） | 8001 | `POST /query` |
| B 端 Spark 查询服务 | 8002 | `POST /query`（首次请求才拉起 SparkSession） |
| C 端 Neo4j 容器 `mm-c-neo4j` | 7474（HTTP）/ 7687（Bolt） | 图数据库 |
| C 端查询服务 | 8003 | `GET /query/<name>` |
| 统一 Web 应用 | 8088 | 前端 + 网关，浏览器入口 |

### 8.2 前置条件

```bash
# 1. Python 依赖（流水线 + 三端查询服务）
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
pip install psycopg2-binary fastapi uvicorn pyspark==4.0.0 neo4j vaderSentiment pandas bs4 lxml

# 2. Docker（本机需能拉镜像；若默认源损坏改用 docker.m.daocloud.io）
docker --version
```

> **A 端引擎如实说明**：课程要求 A 端为 openGauss，但 openGauss 官方镜像只有 x86_64，ARM Mac 无法
> 直接运行。本机以 **PostgreSQL 16 作为 openGauss 的协议兼容执行引擎**，表结构、SQL 语法、HTTP
> 契约、查询名与参数全部一致。x86 环境部署真 openGauss 时跑同一套 `python/relational/warehouse/`
> 代码即可，不需要改查询。

### 8.3 一次性数据装载（已装过可跳过）

```bash
# ① A 端：起 PostgreSQL 容器并装载 dw_a_v2
docker run -d --name mm-a-db -e POSTGRES_PASSWORD=postgres -e POSTGRES_INITDB_ARGS=-E UTF8 \
  -p 15433:5432 postgres:16
cd python/relational
python3 -m warehouse.prepare_package          # 生成装载清单（默认读 data/full/warehouse）
python3 -m warehouse.load_package             # 建 src_a_v2 / dw_a_v2 并 COPY 装载

# ② C 端：起 Neo4j 容器并装载图数据
docker run -d --name mm-c-neo4j -e NEO4J_AUTH=neo4j/mmC2026pass \
  -p 7474:7474 -p 7687:7687 docker.m.daocloud.io/library/neo4j:5.26-community
cd python/graph_c
NEO4J_PASSWORD=mmC2026pass python3 load_graph.py \
  --warehouse ../../data/full/warehouse --report /tmp/c_load_report.json

# ③ B 端无需装载：Spark 直接读 data/full/warehouse 的 parquet。
#    若要跑 optimized 变体，先构建优化表（约 18s）：
cd python/spark && python3 optimize.py
```

### 8.4 日常启动（四个终端）

```bash
# 终端 1 —— A 端查询服务
docker start mm-a-db
cd python/relational && python3 -m uvicorn warehouse.package_api:app --port 8001

# 终端 2 —— B 端 Spark 查询服务
python3 python/spark/server.py

# 终端 3 —— C 端查询服务
docker start mm-c-neo4j
NEO4J_PASSWORD=mmC2026pass python3 python/graph_c/api.py

# 终端 4 —— 统一 Web 应用
python3 python/app/server.py            # 默认 http://127.0.0.1:8088
```

### 8.5 启动后自检

```bash
# 三端健康检查（应全部返回 ok）
curl -s http://127.0.0.1:8001/health
curl -s http://127.0.0.1:8002/health
curl -s http://127.0.0.1:8003/health

# 应用层网关（queries 应返回 55，engines 三端 online 均为 true）
curl -s http://127.0.0.1:8088/api/meta
curl -s http://127.0.0.1:8088/api/engines

# 逐条验收 54 条查询（结果写入 artifacts/query-verify.json）
cd python/app && python3 verify_queries.py
```

> **常见坑**：B 端 `server.py` 是懒启动，`/health` 不触发 Spark 构建，只有第一次 `POST /query`
> 才会拉起 SparkSession（约 1~2s），属正常现象。改完 B 端代码必须 `lsof -ti tcp:8002 | xargs kill`
> 后再重启，否则跑的还是旧进程。

---

## 9. 常见问题

- **`SyntaxError: Non-ASCII character ... no encoding declared`**
  说明 `python` 指向了 Python 2。本流水线需要 Python 3，请改用 `python3`（或 `python3.10+`）。
- **`ModuleNotFoundError: No module named 'bs4'` / `'lxml'`**
  安装依赖：`pip install -r requirements.txt`。
- **`pyarrow` 缺失导致写 parquet 失败**
  安装：`pip install pyarrow`。
- **`raw_htmls` 为空**
  解析阶段会产出空 `pages.jsonl`，后续分类/匹配为空。请先放入 `*.html.gz`。
- **想重跑某个阶段**
  用 `--from <阶段>`；已有产物想复用加 `--skip-existing`。
- **评论太大**
  先用 `--review-max-lines 200000` 验证，正式运行设为 `0`。
- **IMDb 索引构建慢**
  `imdb_index` 需扫描 `title.basics`（千万级行），耗时约 1~2 分钟，属正常。
- **某一端 `/health` 连不上 / 8088 返回旧目录**
  先 `docker ps` 看两个容器是否在跑；再 `lsof -ti tcp:8001,8002,8003,8088` 找旧进程并 kill 后重启。
- **A 端 54 条查询里 V03 / L01 报不支持**
  这是预期：V03（VADER 情绪打分）与 L01（ETL 漏斗）只在 B/C 端数据层实现，A 端按契约返回
  `NOT_IMPLEMENTED`，应用层会自动挑有该查询的端执行。详见 `artifacts/query-coverage.md`。
- **B 端 optimized 变体报表不存在**
  先跑 `python3 python/spark/optimize.py` 生成 `python/spark/optimized/`（产物可再生成，已入 .gitignore）。
- **B 端查询报 `HTTP 503 ConnectionRefusedError [Errno 61]`，但 `/health` 还是 200**
  典型的 Spark Executor 心跳断开僵尸状态。`tail /tmp/b_server.log | grep -i heartbeat` 看到
  `unable to send heartbeats to driver more than 60 times` 即可确诊。直接重启 B 端：
  `lsof -ti tcp:8002 | xargs kill -9 && python3 python/spark/server.py`，约 1 分钟恢复。

---

## 10. 设计要点

- **电影判定可解释**：分类阶段按类目、导演/演员/时长/IMDb 评分等特征加权打分，输出
  分数、结论与理由；三无商品直接淘汰。
- **匹配保守**：标题规范化 + 导演/演员交叉验证；多解进入 `ambiguous`，不强行合并。
- **人员主键权威**：`person_id = IMDb nconst`，把 IMDb 人员投影到已匹配电影，不做姓名猜测。
- **关系与商品解耦**：`movie_person` 只到 `movie_id`(tconst)，`asin` 留在 `product_movie`。
- **全程可溯源**：原始快照哈希、字段候选与最终选择分离，支持审计与复现。
