"""数据仓库表结构定义（单一事实来源）。

每张表对应一个 parquet 文件，列顺序以此处定义为准，便于组员对照装载。
表名 -> {描述, 列清单}；build_warehouse.py 会按列清单重排 DataFrame 后落盘。
"""

from __future__ import annotations

# 表名 -> (中文说明, 列顺序)
TABLES: dict[str, tuple[str, list[str]]] = {
    # ---------------- 实体 ----------------
    "movie": (
        "电影主表，movie_id = IMDb tconst。只收录已确定性匹配（matched）的作品。",
        [
            "movie_id", "primary_title", "original_title", "start_year",
            "runtime_minutes", "genres", "title_type", "imdb_rating",
            "n_product_editions",
        ],
    ),
    "product": (
        "商品表，product_id = Amazon ASIN。一行一个商品页面。",
        [
            "product_id", "title", "media_format", "format_values", "studio",
            "release_date_raw", "amazon_rating", "breadcrumb",
            "source_record_id", "source",
        ],
    ),
    "person": (
        "人员主表，person_id = IMDb nconst。来自将 IMDb 投影到已匹配电影。",
        [
            "person_id", "canonical_name", "birth_year", "death_year",
            "professions", "external_id", "external_id_source",
            "n_titles", "n_director", "n_writer", "n_cast", "n_other",
        ],
    ),
    "reviewer": (
        "评论用户表，reviewer_id 为原始 userId 的匿名哈希。",
        ["reviewer_id", "display_name", "review_count"],
    ),
    "source_record": (
        "源记录登记表：每个原始抓取/文件快照的物理定位与哈希，供字段级溯源。",
        [
            "source_record_id", "source_type", "source_uri", "snapshot_hash",
            "raw_locator", "fetched_at", "entity_hint",
        ],
    ),
    # ---------------- 事实 / 关系 ----------------
    "product_movie": (
        "商品-电影关系表（product_id, movie_id），记录匹配类型与依据，支持合集多对多。",
        [
            "product_id", "movie_id", "match_basis",
            "match_confidence", "title_similarity", "director_matches",
            "actor_matches", "supports_bundle", "source",
        ],
    ),
    "movie_person": (
        "电影-人员关系表（movie_id, person_id），带角色、署名顺序与来源。",
        [
            "movie_id", "person_id", "role", "signing_order",
            "character_name", "source",
        ],
    ),
    "person_alias": (
        "人员别名表：同一 person_id 的不同写法及来源。",
        ["person_id", "alias", "alias_norm", "alias_type", "source", "observed_count"],
    ),
    "review": (
        "评论事实表：逻辑评论 ID、商品、评论人、文本、评分与时间。",
        [
            "review_id", "product_id", "reviewer_id", "summary", "review_text",
            "score", "review_time", "review_datetime", "helpfulness",
        ],
    ),
    "review_mapping": (
        "逻辑评论与原始评论块映射，附回溯证据（同一评论多次抓取时可多对一合并）。",
        [
            "logical_review_id", "raw_review_id", "product_id", "reviewer_id",
            "match_evidence",
        ],
    ),
    # ---------------- 溯源 / 决策 ----------------
    "field_assertion": (
        "字段候选值表：某实体某字段的各来源候选、抽取规则、置信度与质量状态。",
        [
            "assertion_id", "entity_type", "entity_id", "field_name",
            "candidate_value", "source_type", "source_record_id",
            "extract_rule", "confidence", "quality_status",
        ],
    ),
    "merge_decision": (
        "实体合并/匹配决策：商品与电影匹配的接受、歧义或拒绝证据。",
        [
            "decision_id", "entity_type", "target_entity_id", "source_entity_id",
            "decision", "rule", "evidence", "confidence",
        ],
    ),
    "field_selection": (
        "字段最终取值：从候选断言中选择的最终值、候选集合与选择理由。",
        [
            "selection_id", "entity_type", "entity_id", "field_name",
            "chosen_value", "chosen_assertion_id", "candidate_count",
            "selection_rule", "reason", "confidence",
        ],
    ),
}


def columns(table: str) -> list[str]:
    """返回指定表的列顺序。"""
    return TABLES[table][1]
