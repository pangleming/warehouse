"""统一查询目录：queries.md 里 54 条查询，逐条映射到 A/B/C 三端的原生查询。

约束
----
查询结果只能来自三端服务器（A openGauss / B Spark / C Neo4j），应用层不做任何本地计算，
不直读 parquet。因此：

1. 每条查询至少一端原生支持；某端没有对应实现时映射为 None，前端如实显示「该端不支持」。
2. 参数按业务语义统一命名；各端需要的原生参数名由 engines.params 翻译。
   A 端多数查询只接受 IMDb 主键（tconst / nconst），B/C 端按姓名或 tconst 查，
   所以同一条查询会同时暴露 title / movie_id、name / person_id 两套参数，填了哪套就在哪端生效。
3. 参数类型：int / float / str / choice
   engines：{"A"|"B"|"C": {"query": 原生查询名, "params": {原生参数名: 统一参数名}}}
   params 里值为 True/False/数字/字符串等字面量时，表示固定传该值。
"""

CATEGORIES = [
    ("time", "按时间查询", "各年电影数量、平均评分、评论趋势"),
    ("title", "按电影名称", "标题搜索、版本数、评论数、演职员、字段血缘"),
    ("director", "按导演", "作品数量与列表、平均评分、常合作演员"),
    ("actor", "按演员", "参演数量与列表、类型分布、合作导演"),
    ("relation", "演员与导演关系", "合作网络、最受关注组合、定向合作"),
    ("genre", "按电影类别", "类型分布、类型片列表与计数、类型榜"),
    ("review", "按用户评价", "评分筛选、正面评价、高分评价、评论趋势"),
    ("combo", "组合查询", "类型 + 年份 + 评分 + 评论数多维过滤"),
    ("lineage", "溯源查询", "非电影识别、哈利波特系列、字段与评论血缘"),
]

SCOPE_ALL = "本次数据包全部影视条目（含 movie / tvMovie / video；数量以数据清单为准）"

DEFAULT_TITLE = "Harry Potter and the Sorcerer's Stone"
DEFAULT_MOVIE_ID = "tt0241527"
DEFAULT_DIRECTOR = "Alfred Hitchcock"
DEFAULT_DIRECTOR_ID = "nm0000033"
DEFAULT_ACTOR = "Tom Hanks"
DEFAULT_ACTOR_ID = "nm0000158"
DEFAULT_ACTOR2 = "Meg Ryan"
DEFAULT_ACTOR2_ID = "nm0000212"
DEFAULT_PREFIX = "Harry Potter"
DEFAULT_REVIEW_ID = "rev_23f555ff3c9e1c29"
GENRES = ["Action", "Drama", "Comedy", "Horror", "Romance", "Thriller",
          "Documentary", "Family", "Animation", "Crime", "Adventure", "Sci-Fi"]


def _limit(default=20):
    return {"name": "limit", "label": "返回行数", "type": "int", "default": default}


def _genre(default="Action"):
    return {"name": "genre", "label": "类型", "type": "choice", "default": default, "options": GENRES}


def _year(default=2001):
    return {"name": "year", "label": "年份", "type": "int", "default": default, "required": True}


def _movie_id(label="IMDb tconst（A/B/C 端精确匹配）"):
    return {"name": "movie_id", "label": label, "type": "str", "default": DEFAULT_MOVIE_ID}


def _title(default=DEFAULT_TITLE):
    return {"name": "title", "label": "片名（B/C 端按名称查）", "type": "str", "default": default}


def _director():
    return {"name": "director", "label": "导演姓名（B/C 端）", "type": "str", "default": DEFAULT_DIRECTOR}


def _director_id():
    return {"name": "director_id", "label": "导演 nconst（A 端）", "type": "str", "default": DEFAULT_DIRECTOR_ID}


def _actor_id():
    return {"name": "actor_id", "label": "演员 nconst（A 端）", "type": "str", "default": DEFAULT_ACTOR_ID}


def _person_id():
    return {"name": "person_id", "label": "人员 nconst（A 端）", "type": "str", "default": DEFAULT_DIRECTOR_ID}


def _prefix():
    return {"name": "prefix", "label": "系列前缀", "type": "str", "default": DEFAULT_PREFIX}


QUERIES = [
    # ======================= 一、按时间（T01-T05）=======================
    {
        "id": "T01", "category": "time", "title": "各年电影数量分布",
        "desc": "按上映年份分组统计电影数量，观察产量随年代的变化。",
        "params": [_limit(30)],
        "engines": {
            "A": {"query": "movies_by_year"},
            "B": {"query": "movies_by_year_all"},
            "C": {"query": "movie_count_by_year_all"},
        },
        "note": "年份取 IMDb start_year；A 默认仅计 movie，B/C 当前包含全部影视条目，比较时需核对统计范围。",
    },
    {
        "id": "T02", "category": "time", "title": "指定年份的电影数量",
        "desc": "给定年份，返回该年的电影总数。",
        "params": [_year()],
        "engines": {
            "A": {"query": "movie_year_count", "params": {"year": "year"}},
            "B": {"query": "movies_by_year", "params": {"year": "year"}},
            "C": {"query": "movie_count_by_year", "params": {"year": "year"}},
        },
        "note": "三端原生支持，参数名统一为 year。",
    },
    {
        "id": "T03", "category": "time", "title": "指定年份的电影列表",
        "desc": "列出某一年上映的电影片名与编号。",
        "params": [_year(), _limit(30)],
        "engines": {
            "A": {"query": "movie_year_list", "params": {"year": "year"}},
            "B": {"query": "movies_list_by_year", "params": {"year": "year"}},
            "C": {"query": "movies_by_year", "params": {"year": "year"}},
        },
        "note": "C 端 movies_by_year 原生就是「按年列片名」，A/B 端补了同义查询。",
    },
    {
        "id": "T04", "category": "time", "title": "各年电影平均 IMDb 评分",
        "desc": "按年份统计电影数量与平均 IMDb 评分。",
        "params": [_limit(30)],
        "engines": {
            "A": {"query": "rating_by_year"},
            "B": {"query": "rating_by_year"},
            "C": {"query": "rating_by_year"},
        },
        "note": "只统计 imdb_rating 非空的电影，AVG 的分母是有效评分电影数。",
    },
    {
        "id": "T05", "category": "time", "title": "各年评论数量趋势",
        "desc": "按评论时间（UTC）的年份统计逻辑评论数。",
        "params": [
            {"name": "date_from", "label": "起始日期", "type": "str", "default": "1990-01-01", "required": True},
            {"name": "date_to", "label": "结束日期（不含）", "type": "str", "default": "2030-01-01", "required": True},
            _limit(40),
        ],
        "engines": {
            "A": {"query": "review_window",
                  "params": {"date_from": "date_from", "date_to": "date_to", "time_grain": "year"}},
            "B": {"query": "review_trend"},
            "C": {"query": "review_trend"},
        },
        "note": "A 走 review_window 的 year 粒度并带日期窗；B/C 直接按年聚合，无日期窗参数。",
    },

    # ======================= 二、按电影名称（M01-M08）=======================
    {
        "id": "M01", "category": "title", "title": "按标题搜索电影",
        "desc": "输入片名关键词，返回匹配的电影及其年份。",
        "params": [
            {"name": "title", "label": "片名关键词", "type": "str", "default": "Harry Potter", "required": True},
            _limit(20),
        ],
        "engines": {
            "A": {"query": "movie_search", "params": {"title": "title"}},
            "B": {"query": "versions_by_title", "params": {"title": "title"}},
            "C": {"query": "movie_search_by_title", "params": {"title": "title"}},
        },
        "note": "A/C 子串匹配返回电影行；B 端 versions_by_title 额外返回每部电影的版本数。",
    },
    {
        "id": "M02", "category": "title", "title": "某电影有多少商品版本",
        "desc": "统计某部电影名下的 Amazon 商品（ASIN）数量。",
        "params": [_movie_id(), _title(), _limit(20)],
        "engines": {
            "A": {"query": "movie_profile", "params": {"movie_id": "movie_id"}},
            "B": {"query": "editions_by_movie", "params": {"movie_id": "movie_id"}},
            "C": {"query": "movie_version_count", "params": {"movie_id": "movie_id"}},
        },
        "note": "A 取 movie_profile 里的 version_count；B 返回版本明细列表，行数即版本数；C 直接返回计数。",
    },
    {
        "id": "M03", "category": "title", "title": "某电影的版本明细",
        "desc": "返回该电影名下所有 ASIN 的媒介、发售日与匹配置信度。",
        "params": [_movie_id(), _title(), _limit(20)],
        "engines": {
            "A": {"query": "movie_versions", "params": {"movie_id": "movie_id"}},
            "B": {"query": "editions_by_movie", "params": {"movie_id": "movie_id"}},
            "C": {"query": "movie_editions", "params": {"title": "title"}},
        },
        "note": "A/B 按 tconst，C 端 movie_editions 按片名精确匹配，因此同时暴露 movie_id 与 title。",
    },
    {
        "id": "M04", "category": "title", "title": "某电影的评论数与平均分",
        "desc": "逻辑评论数、有效评分数与平均分。",
        "params": [_movie_id()],
        "engines": {
            "A": {"query": "movie_rating", "params": {"movie_id": "movie_id"}},
            "B": {"query": "movie_rating", "params": {"movie_id": "movie_id"}},
            "C": {"query": "movie_rating", "params": {"movie_id": "movie_id"}},
        },
        "note": "逻辑评论按 (movie, reviewer, time) 去重：同一评论出现在合集内多个版本时只计一次。",
    },
    {
        "id": "M05", "category": "title", "title": "某电影有几个演员和导演",
        "desc": "按角色统计该电影的演员数与导演数。",
        "params": [_movie_id()],
        "engines": {
            "A": {"query": "movie_people_count", "params": {"movie_id": "movie_id"}},
            "B": {"query": "movie_people_count", "params": {"movie_id": "movie_id"}},
            "C": {"query": "movie_people_count", "params": {"movie_id": "movie_id"}},
        },
        "note": "演员口径为 role in (actor, actress)，导演口径为 role='director'。",
    },
    {
        "id": "M06", "category": "title", "title": "某电影的演员与导演名单",
        "desc": "列出该电影的演职员及角色、署名顺序。",
        "params": [_movie_id(), _limit(50)],
        "engines": {
            "A": {"query": "movie_people", "params": {"movie_id": "movie_id"}},
            "B": {"query": "movie_people", "params": {"movie_id": "movie_id"}},
            "C": {"query": "movie_people", "params": {"movie_id": "movie_id"}},
        },
        "note": "导演排在前面，演员按 signing_order（IMDb 署名顺序）升序。",
    },
    {
        "id": "M07", "category": "title", "title": "某电影的类别、片长与评分",
        "desc": "返回片名、原始片名、年份、片长、类型、IMDb 评分与版本数。",
        "params": [_movie_id()],
        "engines": {
            "A": {"query": "movie_profile", "params": {"movie_id": "movie_id"}},
            "B": {"query": "movie_profile", "params": {"movie_id": "movie_id"}},
            "C": {"query": "movie_profile", "params": {"movie_id": "movie_id"}},
        },
        "note": "三端返回同一组字段；A 的 genres 由 string_agg 拼成逗号串，与 B/C 的原始串一致。",
    },
    {
        "id": "M08", "category": "title", "title": "某电影的字段级血缘",
        "desc": "每个字段的最终取值、选择理由、候选来源记录与网页快照哈希。",
        "params": [
            _movie_id(),
            {"name": "field", "label": "字段名（C 端必填）", "type": "str", "default": "genres"},
            _limit(50),
        ],
        "engines": {
            "A": {"query": "movie_lineage", "params": {"movie_id": "movie_id"}},
            "B": {"query":"field_lineage","params":{"movie_id":"movie_id","field":"field"}},
            "C": {"query": "field_lineage", "params": {"movie_id": "movie_id", "field": "field"}},
        },
        "note": "lineage_status=missing_source_record 表示有候选值但未登记原始网页快照；B 端返回该字段候选值及来源。",
    },

    # ======================= 三、按导演（D01-D05）=======================
    {
        "id": "D01", "category": "director", "title": "某导演的作品数量",
        "desc": "给定导演，返回其作品数量（B 端为计数，A/C 为列表，行数即数量）。",
        "params": [
            {"name": "director", "label": "导演姓名（B 端）", "type": "str", "default": DEFAULT_DIRECTOR, "required": True},
            {"name": "name", "label": "导演姓名（C 端）", "type": "str", "default": DEFAULT_DIRECTOR},
            _person_id(),
            _limit(50),
        ],
        "engines": {
            "A": {"query": "person_movies", "params": {"person_id": "person_id"}},
            "B": {"query": "movies_by_director", "params": {"director": "director"}},
            "C": {"query": "director_movies", "params": {"name": "name"}},
        },
        "note": "B 返回 person_id+name+movies 计数；A/C 返回作品列表。A 端 person_movies 含该人全部署名岗位。",
    },
    {
        "id": "D02", "category": "director", "title": "某导演的电影列表",
        "desc": "给定导演，逐部列出片名与年份。",
        "params": [
            {"name": "director", "label": "导演姓名（B 端）", "type": "str", "default": DEFAULT_DIRECTOR, "required": True},
            {"name": "name", "label": "导演姓名（C 端）", "type": "str", "default": DEFAULT_DIRECTOR},
            _person_id(),
            _limit(50),
        ],
        "engines": {
            "A": {"query": "person_movies", "params": {"person_id": "person_id"}},
            "B": {"query": "director_movie_list", "params": {"director": "director"}},
            "C": {"query": "director_movies", "params": {"name": "name"}},
        },
        "note": "与 D01 参数相同，区别在于 B 端改用列表查询；A 端 person_movies 会附带 role 字段。",
    },
    {
        "id": "D03", "category": "director", "title": "某导演作品的平均 IMDb 评分",
        "desc": "给定人员，统计其作品数与平均 IMDb 评分。",
        "params": [
            {"name": "name", "label": "人员姓名（B/C 端）", "type": "str", "default": DEFAULT_DIRECTOR, "required": True},
            _person_id(),
        ],
        "engines": {
            "A": {"query": "person_avg_rating", "params": {"person_id": "person_id"}},
            "B": {"query": "person_avg_rating", "params": {"name": "name"}},
            "C": {"query": "person_avg_rating", "params": {"name": "name"}},
        },
        "note": "只统计 imdb_rating 非空的作品；A 端为任意岗位署名，B/C 端为任意 CREDIT 关系。",
    },
    {
        "id": "D04", "category": "director", "title": "产出电影最多的导演 Top N",
        "desc": "按执导作品数排序的导演榜。",
        "params": [_limit(20)],
        "engines": {
            "A": {"query": "top_directors"},
            "B": {"query": "top_directors"},
            "C": {"query": "top_directors"},
        },
        "note": "A 只计 title_type='movie'，B/C 计全部作品，因此榜首数量会略高。",
    },
    {
        "id": "D05", "category": "director", "title": "某导演常合作的演员",
        "desc": "给定导演，列出与其合作次数最多的演员。",
        "params": [
            {"name": "director", "label": "导演姓名（B 端）", "type": "str", "default": DEFAULT_DIRECTOR, "required": True},
            {"name": "name", "label": "导演姓名（C 端）", "type": "str", "default": DEFAULT_DIRECTOR},
            _director_id(),
            _limit(20),
        ],
        "engines": {
            "A": {"query": "director_partners", "params": {"person_id": "director_id"}},
            "B": {"query": "director_partners", "params": {"director": "director"}},
            "C": {"query": "director_actor_collaboration", "params": {"name": "name"}},
        },
        "note": "注意与 R02 区分：R02 是全库排行榜，这里是「指定导演」。",
    },

    # ======================= 四、按演员（A01-A05）=======================
    {
        "id": "A01", "category": "actor", "title": "某演员参演的电影数量",
        "desc": "给定演员，统计其参演（actor/actress）的电影数。",
        "params": [
            {"name": "actor", "label": "演员姓名（B 端）", "type": "str", "default": DEFAULT_ACTOR, "required": True},
            {"name": "name", "label": "演员姓名（C 端）", "type": "str", "default": DEFAULT_ACTOR},
            {"name": "person_id", "label": "演员 nconst（A 端）", "type": "str", "default": DEFAULT_ACTOR_ID},
            _limit(50),
        ],
        "engines": {
            "A": {"query": "person_movies", "params": {"person_id": "person_id"}},
            "B": {"query": "movies_by_actor", "params": {"actor": "actor"}},
            "C": {"query": "actor_movies", "params": {"name": "name"}},
        },
        "note": "B 返回计数；A/C 返回列表（行数即数量），A 端列表包含该人全部岗位署名。",
    },
    {
        "id": "A02", "category": "actor", "title": "某演员的电影列表",
        "desc": "列出该演员参演的电影及年份。",
        "params": [
            {"name": "actor", "label": "演员姓名（B 端）", "type": "str", "default": DEFAULT_ACTOR, "required": True},
            {"name": "name", "label": "演员姓名（C 端）", "type": "str", "default": DEFAULT_ACTOR},
            {"name": "person_id", "label": "演员 nconst（A 端）", "type": "str", "default": DEFAULT_ACTOR_ID},
            _limit(50),
        ],
        "engines": {
            "A": {"query": "person_movies", "params": {"person_id": "person_id"}},
            "B": {"query": "actor_movie_list", "params": {"actor": "actor"}},
            "C": {"query": "actor_movies", "params": {"name": "name"}},
        },
        "note": "A 端 person_movies 同时返回 role，可直接看出该片是主演还是导演。",
    },
    {
        "id": "A03", "category": "actor", "title": "某演员参演电影的类型分布",
        "desc": "统计该人员作品在各类型上的分布。",
        "params": [
            {"name": "actor", "label": "人员姓名（B 端）", "type": "str", "default": DEFAULT_ACTOR, "required": True},
            {"name": "name", "label": "人员姓名（C 端）", "type": "str", "default": DEFAULT_ACTOR},
            {"name": "person_id", "label": "人员 nconst（A 端）", "type": "str", "default": DEFAULT_ACTOR_ID},
            _limit(20),
        ],
        "engines": {
            "A": {"query": "person_genres", "params": {"person_id": "person_id"}},
            "B": {"query": "person_genres", "params": {"actor": "actor"}},
            "C": {"query": "person_genres", "params": {"name": "name"}},
        },
        "note": "一部电影可有多个类型，各类型计数之和大于作品数。",
    },
    {
        "id": "A04", "category": "actor", "title": "参演电影最多的演员 Top N",
        "desc": "按参演作品数排序的演员榜。",
        "params": [_limit(20)],
        "engines": {
            "A": {"query": "top_actors"},
            "B": {"query": "top_actors"},
            "C": {"query": "top_actors"},
        },
        "note": "只计 actor/actress 角色；A 端限定 title_type='movie'。",
    },
    {
        "id": "A05", "category": "actor", "title": "某演员合作过的导演",
        "desc": "给定演员，列出与其合作过的导演及合作片数。",
        "params": [
            {"name": "actor", "label": "演员姓名（B/C 端）", "type": "str", "default": DEFAULT_ACTOR, "required": True},
            {"name": "person_id", "label": "演员 nconst（A 端）", "type": "str", "default": DEFAULT_ACTOR_ID},
            _limit(20),
        ],
        "engines": {
            "A": {"query": "person_directors", "params": {"person_id": "person_id"}},
            "B": {"query": "person_directors", "params": {"actor": "actor"}},
            "C": {"query": "person_directors", "params": {"name": "actor"}},
        },
        "note": "D05 的反向查询：一个按导演查演员，一个按演员查导演。",
    },

    # ======================= 五、演员与导演关系（R01-R07）=======================
    {
        "id": "R01", "category": "relation", "title": "全库合作最多的演员对",
        "desc": "统计共同出演次数最多的演员二人组。",
        "params": [
            {"name": "min_works", "label": "最少合作片数", "type": "int", "default": 2},
            _limit(20),
        ],
        "engines": {
            "A": {"query": "actor_collaborations", "params": {"min_works": "min_works"}},
            "B": {"query": "top_actor_pairs"},
            "C": {"query": "actor_pairs_all"},
        },
        "note": "B/C 端固定 top20，不吃 min_works；A 端用 min_works 过滤后排序。",
    },
    {
        "id": "R02", "category": "relation", "title": "合作最多的导演-演员组合",
        "desc": "全库范围内导演与其常用演员的合作次数排行。",
        "params": [
            {"name": "min_works", "label": "最少合作片数", "type": "int", "default": 2},
            _limit(20),
        ],
        "engines": {
            "A": {"query": "director_actor_collaborations", "params": {"min_works": "min_works"}},
            "B": {"query": "top_director_actor"},
            "C": {"query": "director_actor_pairs_all"},
        },
        "note": "「指定导演」的合作演员见 D05；A 端可另加 genre 过滤（此处不传）。",
    },
    {
        "id": "R03", "category": "relation", "title": "某类型下合作最多的演员对",
        "desc": "限定题材后统计合作次数最多的演员二人组。",
        "params": [_genre(), {"name": "min_works", "label": "最少合作片数", "type": "int", "default": 2}, _limit(20)],
        "engines": {
            "A": {"query": "actor_collaborations", "params": {"genre": "genre", "min_works": "min_works"}},
            "B": {"query": "genre_top_pair", "params": {"genre": "genre"}},
            "C": {"query": "actor_pairs", "params": {"genre": "genre"}},
        },
        "note": "三端全支持，适合固定参数做性能对比。",
    },
    {
        "id": "R04", "category": "relation", "title": "某类型下最受关注的演员二人组",
        "desc": "按共同作品累计评论数排序，回答「拍某类型最受关注的 2 人组合」。",
        "params": [
            _genre(),
            {"name": "min_reviews", "label": "最少累计评论", "type": "int", "default": 1},
            _limit(10),
        ],
        "engines": {
            "A": {"query": "actor_combinations",
                  "params": {"genre": "genre", "combination_size": 2, "min_reviews": "min_reviews"}},
            "B": {"query": "genre_top_pair", "params": {"genre": "genre"}},
            "C": {"query": "actor_pairs", "params": {"genre": "genre"}},
        },
        "note": "A 走 actor_combinations(combination_size=2)；B/C 的对应查询本身即按评论数排序。",
    },
    {
        "id": "R05", "category": "relation", "title": "某类型下最受关注的演员三人组",
        "desc": "按共同作品累计评论数排序，回答「拍某类型最受关注的 3 人组合」。",
        "params": [
            _genre(),
            {"name": "min_reviews", "label": "最少累计评论", "type": "int", "default": 1},
            _limit(10),
        ],
        "engines": {
            "A": {"query": "actor_combinations",
                  "params": {"genre": "genre", "combination_size": 3, "min_reviews": "min_reviews"}},
            "B": {"query": "genre_top_trio", "params": {"genre": "genre"}},
            "C": {"query": "actor_triples", "params": {"genre": "genre"}},
        },
        "note": "三端全支持，是图查询最典型的组合爆炸场景。",
    },
    {
        "id": "R06", "category": "relation", "title": "指定两个演员合作过哪些电影",
        "desc": "给定两位演员，列出二人共同出演的电影。",
        "params": [
            {"name": "name", "label": "演员 1 姓名（B/C 端）", "type": "str", "default": DEFAULT_ACTOR, "required": True},
            {"name": "name2", "label": "演员 2 姓名（B/C 端）", "type": "str", "default": DEFAULT_ACTOR2},
            _actor_id(),
            {"name": "actor_2_id", "label": "演员 2 nconst（A 端）", "type": "str", "default": DEFAULT_ACTOR2_ID},
            _limit(30),
        ],
        "engines": {
            "A": {"query": "pair_movies", "params": {"actor_id": "actor_id", "actor_2_id": "actor_2_id"}},
            "B": {"query": "pair_movies", "params": {"actor": "name", "actor2": "name2"}},
            "C": {"query": "pair_movies", "params": {"name": "name", "name2": "name2"}},
        },
        "note": "A 端要两个 nconst，B/C 端要两个姓名，因此同时暴露两套参数。",
    },
    {
        "id": "R07", "category": "relation", "title": "指定导演与演员合作过哪些电影",
        "desc": "给定一位导演和一位演员，列出二人的合作作品。",
        "params": [
            {"name": "director", "label": "导演姓名（B/C 端）", "type": "str", "default": DEFAULT_DIRECTOR, "required": True},
            {"name": "actor", "label": "演员姓名（B/C 端）", "type": "str", "default": "James Stewart"},
            _director_id(),
            {"name": "actor_id", "label": "演员 nconst（A 端）", "type": "str", "default": "nm0000071"},
            _limit(30),
        ],
        "engines": {
            "A": {"query": "director_actor_movies",
                  "params": {"director_id": "director_id", "actor_id": "actor_id"}},
            "B": {"query": "director_actor_movies", "params": {"director": "director", "actor": "actor"}},
            "C": {"query": "director_actor_movies", "params": {"director": "director", "actor": "actor"}},
        },
        "note": "默认参数为希区柯克 × 詹姆斯·斯图尔特，共 4 部合作作品。",
    },

    # ======================= 六、按电影类别（G01-G05）=======================
    {
        "id": "G01", "category": "genre", "title": "各类型电影数量分布",
        "desc": "按题材拆分统计电影数量（一部电影可属多个类型）。",
        "params": [_limit(25)],
        "engines": {
            "A": {"query": "genre_counts"},
            "B": {"query": "genre_distribution"},
            "C": {"query": "genre_counts"},
        },
        "note": "A 默认仅计 movie，B/C 当前包含全部影视条目；比较时需统一范围，且一部作品可属于多个类型。",
    },
    {
        "id": "G02", "category": "genre", "title": "某类型的电影数量",
        "desc": "给定类型，返回该类型的电影总数。",
        "params": [_genre()],
        "engines": {
            "A": {"query": "genre_count", "params": {"genre": "genre"}},
            "B": {"query": "movies_by_genre", "params": {"genre": "genre"}},
            "C": {"query": "movie_count_by_genre", "params": {"genre": "genre"}},
        },
        "note": "三端都原生支持「类型 + 计数」，但 A 的基数是 movie 子集。",
    },
    {
        "id": "G03", "category": "genre", "title": "某类型的电影列表",
        "desc": "给定类型，逐部返回电影片名与年份。",
        "params": [_genre(), _limit(30)],
        "engines": {
            "A": {"query": "movies_by_genre", "params": {"genre": "genre"}},
            "B": {"query": "genre_movie_list", "params": {"genre": "genre"}},
            "C": {"query": "movies_by_genre", "params": {"genre": "genre"}},
        },
        "note": "A/C 原生返回列表；B 端 movies_by_genre 只返回计数，列表走 genre_movie_list。",
    },
    {
        "id": "G04", "category": "genre", "title": "各类型平均评分与平均片长",
        "desc": "按类型统计电影数、平均 IMDb 评分与平均片长。",
        "params": [_limit(25)],
        "engines": {
            "A": {"query": "genre_stats"},
            "B": {"query": "genre_stats"},
            "C": {"query": "genre_stats"},
        },
        "note": "AVG 会忽略 NULL，因此平均片长/评分的分母是有效值数量。",
    },
    {
        "id": "G05", "category": "genre", "title": "某类型下评论最多的电影 Top N",
        "desc": "在指定类型内按逻辑评论数排序列出电影。",
        "params": [_genre(), _limit(20)],
        "engines": {
            "A": {"query": "genre_top_movies", "params": {"genre": "genre"}},
            "B": {"query": "genre_top_movies", "params": {"genre": "genre"}},
            "C": {"query": "genre_top_movies", "params": {"genre": "genre"}},
        },
        "note": "评论数按 movie 去重（同一评论跨版本只计一次）。",
    },

    # ======================= 七、按用户评价（V01-V06）=======================
    {
        "id": "V01", "category": "review", "title": "评分达标的电影",
        "desc": "筛选平均分不低于 X、评论数不少于 N 的电影。",
        "params": [
            {"name": "min_score", "label": "最低平均分", "type": "float", "default": 3.0},
            {"name": "min_reviews", "label": "最少评论数", "type": "int", "default": 1},
            _limit(20),
        ],
        "engines": {
            "A": {"query": "movie_filters", "params": {"min_score": "min_score", "min_reviews": "min_reviews"}},
            "B": {"query": "movies_rated_above", "params": {"score": "min_score"}},
            "C": {"query": "movies_by_review_score", "params": {"min_score": "min_score", "genre": ""}},
        },
        "note": "B 端返回电影计数；A/C 返回明细列表。A 端不再额外传 genre，避免类型过滤。",
    },
    {
        "id": "V02", "category": "review", "title": "评论数最多的电影 Top N",
        "desc": "按逻辑评论数排序的电影榜。",
        "params": [_limit(20)],
        "engines": {
            "A": {"query": "movie_filters"},
            "B": {"query": "top_movies_by_reviews"},
            "C": {"query": "top_movies_by_reviews"},
        },
        "note": "A 端 movie_filters 不带任何过滤条件时即按评论数倒序，正好是这张榜。",
    },
    {
        "id": "V03", "category": "review", "title": "有正面评价的电影（VADER 文本情感）",
        "desc": "对评论摘要+正文做 VADER 情感分析，compound ≥ 0.05 判为正面，统计正面占比达标的电影数。",
        "params": [{"name": "ratio", "label": "最少正面占比", "type": "float", "default": 0.5}],
        "engines": {"A": None, "B": {"query": "movies_positive_reviews", "params": {"ratio": "ratio"}}, "C": None},
        "note": "只有 B 端有文本情感分析（pandas UDF + VADER）；A/C 不提供，不用打分代理冒充。",
    },
    {
        "id": "V04", "category": "review", "title": "有高分评价的电影（score ≥ 4）",
        "desc": "至少存在一条 4 分及以上评分的电影。",
        "params": [_limit(20)],
        "engines": {
            "A": {"query": "movie_filters", "params": {"has_positive_score": True}},
            "B": {"query": "movies_high_score"},
            "C": {"query": "movies_with_high_score"},
        },
        "note": "这是「高分」代理指标，不是文本情感，不能与 V03 混用；B/C 返回计数，A 返回明细。",
    },
    {
        "id": "V05", "category": "review", "title": "某电影的评分汇总",
        "desc": "逻辑评论数、有效评分数、评分总和与平均分（与 M04 同一份数据，单独编号便于对照清单）。",
        "params": [_movie_id()],
        "engines": {
            "A": {"query": "movie_rating", "params": {"movie_id": "movie_id"}},
            "B": {"query": "movie_rating", "params": {"movie_id": "movie_id"}},
            "C": {"query": "movie_rating", "params": {"movie_id": "movie_id"}},
        },
        "note": "A 端额外返回 score_sum，便于与契约里的加权平均口径核对。",
    },
    {
        "id": "V06", "category": "review", "title": "评论按年数量趋势",
        "desc": "按评论年份统计评论量，观察语料的时间分布。",
        "params": [
            {"name": "date_from", "label": "起始日期", "type": "str", "default": "1990-01-01", "required": True},
            {"name": "date_to", "label": "结束日期（不含）", "type": "str", "default": "2030-01-01", "required": True},
            _limit(40),
        ],
        "engines": {
            "A": {"query": "review_window",
                  "params": {"date_from": "date_from", "date_to": "date_to", "time_grain": "year"}},
            "B": {"query": "review_trend"},
            "C": {"query": "review_trend"},
        },
        "note": "与 T05 同源：T05 强调「时间维度」，V06 强调「评价语料分布」，三端实现完全相同。",
    },

    # ======================= 八、组合查询（C01-C06）=======================
    {
        "id": "C01", "category": "combo", "title": "类型 + 最低评分 + 最少评论数",
        "desc": "三个条件同时生效，返回符合条件的电影。",
        "params": [
            _genre(),
            {"name": "min_score", "label": "最低平均分", "type": "float", "default": 3.0},
            {"name": "min_reviews", "label": "最少评论数", "type": "int", "default": 1},
            _limit(20),
        ],
        "engines": {
            "A": {"query": "movie_filters",
                  "params": {"genre": "genre", "min_score": "min_score", "min_reviews": "min_reviews"}},
            "B": {"query": "movie_filters",
                  "params": {"genre": "genre", "min_score": "min_score", "min_reviews": "min_reviews"}},
            "C": {"query": "movie_filters",
                  "params": {"genre": "genre", "min_score": "min_score", "min_reviews": "min_reviews"}},
        },
        "note": "三端同名同参，是本清单里最容易横向对比的一条。",
    },
    {
        "id": "C02", "category": "combo", "title": "某类型下评论最多的演员二人组",
        "desc": "类型 + 组合人数 2，按累计评论数排序。",
        "params": [
            _genre(),
            {"name": "min_reviews", "label": "最少累计评论", "type": "int", "default": 1},
            _limit(10),
        ],
        "engines": {
            "A": {"query": "actor_combinations",
                  "params": {"genre": "genre", "combination_size": 2, "min_reviews": "min_reviews"}},
            "B": {"query": "genre_top_pair", "params": {"genre": "genre"}},
            "C": {"query": "actor_pairs", "params": {"genre": "genre"}},
        },
        "note": "与 R04 同义（清单里同时列在「关系」和「组合」两类），引擎映射一致。",
    },
    {
        "id": "C03", "category": "combo", "title": "某类型下评论最多的演员三人组",
        "desc": "类型 + 组合人数 3，按累计评论数排序。",
        "params": [
            _genre(),
            {"name": "min_reviews", "label": "最少累计评论", "type": "int", "default": 1},
            _limit(10),
        ],
        "engines": {
            "A": {"query": "actor_combinations",
                  "params": {"genre": "genre", "combination_size": 3, "min_reviews": "min_reviews"}},
            "B": {"query": "genre_top_trio", "params": {"genre": "genre"}},
            "C": {"query": "actor_triples", "params": {"genre": "genre"}},
        },
        "note": "与 R05 同义，引擎映射一致。",
    },
    {
        "id": "C04", "category": "combo", "title": "某导演在某类型下的电影",
        "desc": "导演 + 类型双条件过滤。",
        "params": [_genre("Thriller"), _director(), _director_id(), _limit(20)],
        "engines": {
            "A": {"query": "director_genre_movies", "params": {"director_id": "director_id", "genre": "genre"}},
            "B": {"query": "director_genre_movies", "params": {"director": "director", "genre": "genre"}},
            "C": {"query": "director_genre_movies", "params": {"name": "director", "genre": "genre"}},
        },
        "note": "默认参数是「希区柯克的惊悚片」，正好命中他的代表作序列。",
    },
    {
        "id": "C05", "category": "combo", "title": "某类型 + 年份范围的电影",
        "desc": "类型 + 年份闭区间过滤。",
        "params": [
            _genre("Drama"),
            {"name": "year_from", "label": "起始年份", "type": "int", "default": 1950},
            {"name": "year_to", "label": "结束年份", "type": "int", "default": 1960},
            _limit(30),
        ],
        "engines": {
            "A": {"query": "movie_filters",
                  "params": {"genre": "genre", "year_from": "year_from", "year_to": "year_to"}},
            "B": {"query": "genre_year_range", "params": {"genre": "genre", "year_from": "year_from", "year_to": "year_to"}},
            "C": {"query": "movies_search", "params": {"genre": "genre", "year_from": "year_from", "year_to": "year_to"}},
        },
        "note": "年份区间为闭区间 [year_from, year_to]，三端口径一致。",
    },
    {
        "id": "C06", "category": "combo", "title": "某类型下 IMDb 评分最高的电影 Top N",
        "desc": "类型 + IMDb 评分倒序。",
        "params": [_genre(), _limit(20)],
        "engines": {
            "A": {"query": "genre_top_rated", "params": {"genre": "genre"}},
            "B": {"query": "genre_top_rated", "params": {"genre": "genre"}},
            "C": {"query": "genre_top_rated", "params": {"genre": "genre"}},
        },
        "note": "IMDb 评分来自 IMDb title.ratings，非 Amazon 用户评分。",
    },

    # ======================= 九、溯源查询（L01-L08）=======================
    {
        "id": "L01", "category": "lineage", "title": "ETL 各阶段留存漏斗",
        "desc": "从原始评论块到最终入库，每一阶段还剩多少记录，回答「数据是怎么变少的」。",
        "params": [],
        "engines": {"A": None, "B": {"query": "review_funnel"}, "C": None},
        "note": "只有 B 端持有原始分层的漏斗查询；A/C 的数据仓库/图里已无该层级信息。",
    },
    {
        "id": "L02", "category": "lineage", "title": "识别出多少非电影数据",
        "desc": "Amazon 页面按 accept / ambiguous / reject 分布，以及评论按作品类型的分组。",
        "params": [],
        "engines": {
            "A": {"query": "classification_counts"},
            "B": {"query": "non_movie_classified"},
            "C": {"query": "classification_counts"},
        },
        "note": "三端均使用同一份页面分类事实：movie / non_movie / review；匹配失败不等于非电影。",
    },
    {
        "id": "L03", "category": "lineage", "title": "评论属于非电影或未爬取商品的数量",
        "desc": "统计评论所挂商品未连到电影的数量，解释跨源评论的覆盖边界。",
        "params": [],
        "engines": {
            "A": {"query": "reviews_without_movie"},
            "B": {"query": "non_movie_asins"},
            "C": {"query": "reviews_missing_product"},
        },
        "note": "这是 review 外键匹配率不足 100% 的根因：评论语料覆盖面远大于爬取到的商品集。",
    },
    {
        "id": "L04", "category": "lineage", "title": "某系列每部电影合并了多少版本与网页",
        "desc": "按作品名前缀圈定一个系列（不限哈利波特），逐部列出被合并的 ASIN 版本数与已登记网页数。",
        "params": [_prefix(), _limit(20)],
        "engines": {
            "A": {"query": "series_versions", "params": {"prefix": "prefix"}},
            "B": {"query": "franchise_movies", "params": {"franchise": "prefix"}},
            "C": {"query": "series_editions", "params": {"prefix": "prefix"}},
        },
        "note": "前缀可换成任意作品名（Star Wars、The Lord of the Rings 等）；"
                "C 端 traced_pages 依赖 Product 上登记的 source_record_id，未登记则为 0。",
    },
    {
        "id": "L05", "category": "lineage", "title": "某部电影合并了哪些网页快照",
        "desc": "给定 movie_id，列出被并入该片的每个 ASIN 及其原始网页快照（URI、快照哈希、抓取时间）。",
        "params": [_movie_id(), _limit(30)],
        "engines": {
            "A": {"query": "movie_pages", "params": {"movie_id": "movie_id"}},
            "B": {"query": "movie_pages", "params": {"movie_id": "movie_id"}},
            "C": {"query": "movie_pages", "params": {"movie_id": "movie_id"}},
        },
        "note": "页面级溯源：一部电影 ← 多个 ASIN ← 各自网页快照；字段级明细见 L06。",
    },
    {
        "id": "L06", "category": "lineage", "title": "某电影某字段取自哪个网页、为什么",
        "desc": "字段级血缘：候选值、抽取规则、来源网页与最终选择理由。",
        "params": [
            _movie_id(),
            {"name": "field", "label": "字段名（C 端必填）", "type": "str", "default": "genres"},
            _limit(50),
        ],
        "engines": {
            "A": {"query": "movie_lineage", "params": {"movie_id": "movie_id"}},
            "B": {"query":"field_lineage","params":{"movie_id":"movie_id","field":"field"}},
            "C": {"query": "field_lineage", "params": {"movie_id": "movie_id", "field": "field"}},
        },
        "note": "三端均支持单电影字段血缘；A 返回全部字段，B/C 按 field 过滤。",
    },
    {
        "id": "L07", "category": "lineage", "title": "一条评论的溯源",
        "desc": "给定 review_id，回溯其所在原始评论块与所属商品。",
        "params": [{"name": "review_id", "label": "评论 ID", "type": "str", "default": DEFAULT_REVIEW_ID, "required": True}],
        "engines": {
            "A": {"query": "review_origin", "params": {"review_id": "review_id"}},
            "B": {"query":"review_origin","params":{"review_id":"review_id"}},
            "C": {"query": "review_lineage", "params": {"review_id": "review_id"}},
        },
        "note": "review_mapping 是唯一能把逻辑评论回溯到原始文本块的结构；B 端从 review_mapping 回溯原始记录。",
    },
]


# COMMON_COMPARISON_V1

for _q in QUERIES:
    _common={'T01':('compare_years',{}),'T02':('compare_year_count',{'year':'year'}),
             'G01':('compare_genres',{}),'G02':('compare_genre_count',{'genre':'genre'})}.get(_q['id'])
    _q['comparable']=bool(_common)
    if _common:
        _q['engines']={e:{'query':_common[0],'params':_common[1]} for e in ('A','B','C')}
        _q['note']='三端统一口径：仅 IMDb title_type=movie；同一电影主键；相同筛选、分组、排序与返回列。可在结果一致时比较执行时间。'
    else:
        _q['note']='三端仍有范围、去重或返回结构差异；本项耗时仅供各端观察，不作公平排名。'+_q.get('note','')


for _item in QUERIES:
    if _item['id'] in ('T05','V06'):
        for _engine in ('B','C'):
            _item['engines'][_engine]['params']={'date_from':'date_from','date_to':'date_to'}
        _item['note']='三端均使用 UTC 的 [date_from,date_to) 区间；评论范围和去重规则仍有差异，不作公平排名。'
    if _item['id']=='V01':
        _item['engines']['B']={'query':'rating_filters','params':{'min_score':'min_score','min_reviews':'min_reviews'}}
        _item['engines']['C']={'query':'movie_filters','params':{'min_score':'min_score','min_reviews':'min_reviews'}}
        _item['note']='三端均按电影平均分与最少评论数筛选并返回明细；范围与去重规则仍有差异，不作公平排名。'

def by_id() -> dict:
    """query_id -> 查询定义。"""
    return {q["id"]: q for q in QUERIES}


def public_catalog() -> dict:
    """给前端的目录（不含内部实现细节）。"""
    return {
        "version": "1.0.0",
        "scope": SCOPE_ALL,
        "categories": [{"key": k, "name": n, "hint": h} for k, n, h in CATEGORIES],
        "queries": [
            {
                "id": q["id"],
                "category": q["category"],
                "title": q["title"],
                "desc": q["desc"],
                "params": q["params"],
                "note": q.get("note", ""),
                "comparable": q.get("comparable",False),
                "engines": {k: (v["query"] if v else None) for k, v in q["engines"].items()},
            }
            for q in QUERIES
        ],
    }
