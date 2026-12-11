"""第 2 步：基于页面证据的电影分类器（可解释规则打分）。

产物：
- out/classification.csv  全部 ASIN 的分数、结论、理由
- out/movies.csv          仅 is_movie=1（进入下一步 IMDb 匹配）
- out/review.csv          证据不足但疑似电影，供人工复核（不进入匹配）

原则：
- 只有“充分理由”才 is_movie=1；
- 三无 ASIN（无导演、无演员、无任何佐证）直接淘汰；
- 剧集/教材/健身/演唱会/体育赛事/书籍/音乐 CD 判为非电影；
- 普通页的 Release date 只作为商品发行信息，绝不当作电影首映年。
"""

from __future__ import annotations

import csv
import json
import os
import pickle
import re
import sys
from typing import Any

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import MOVIE_MEDIA, NON_MOVIE_MEDIA, basic_clean  # noqa: E402

_HERE = os.path.dirname(os.path.abspath(__file__))            # .../scripts
_PYTHON_DIR = os.path.dirname(os.path.dirname(_HERE))         # python/
if _PYTHON_DIR not in sys.path:
    sys.path.insert(0, _PYTHON_DIR)
from pipeline.config import OUT  # noqa: E402

OUT_DIR = OUT
PAGES = os.path.join(OUT_DIR, "pages.jsonl")

# IMDb 标题存在性（轻量校验）：movie/tvMovie 与 video 分开，前者权重更高
_KEY_TYPES_PATH = os.path.join(OUT_DIR, "imdb_title_key_types.pkl")
MOVIE_KEYS: set[str] = set()
VIDEO_KEYS: set[str] = set()
if os.path.exists(_KEY_TYPES_PATH):
    with open(_KEY_TYPES_PATH, "rb") as _f:
        _kt = pickle.load(_f)
    MOVIE_KEYS = _kt.get("movie", set())
    VIDEO_KEYS = _kt.get("video", set()) - MOVIE_KEYS

# 影视类型（统一用 basic_clean 规范化，避免 "&" 与 "and" 不一致）
MOVIE_GENRES = {basic_clean(x) for x in {
    "action", "action & adventure", "adventure", "animation", "anime & manga",
    "art house & international", "classics", "comedy", "crime", "cult movies",
    "documentary", "drama", "family", "fantasy", "feature", "horror",
    "kids & family", "mystery & thrillers", "romance", "sci-fi", "science fiction",
    "science fiction & fantasy", "thriller", "war", "western", "musicals",
    "blu-ray movie", "dvd movie", "sports", "military & war", "special interests",
}}

# 明显不是电影的类型
NON_MOVIE_GENRES = {basic_clean(x) for x in {
    "music videos & concerts", "performing arts", "fitness & exercise",
    "exercise & fitness", "health and fitness", "health & fitness",
    "instructional", "educational", "music video & concerts, jazz-music",
    "classical", "children's music",
}}

SERIES_TITLE_RE = re.compile(
    r"\b(season|seasons|the complete|complete series|complete season|episodes?|"
    r"tv series|the original series|pilot episode|vol\.?\s*\d+|volume\s*\d+|"
    r"series\s+\d+|part\s+\d+\s*&\s*\d+|set\s+\d+|round\s+\d+|mini-?series)\b",
    re.I,
)
COLLECTION_TITLE_RE = re.compile(
    r"\b(\d+\s*films?|\d+\s*movies?|double feature|triple feature|quadruple feature|"
    r"film collection|movie collection|films? collection|movies? collection|"
    r"collector'?s set|anthology)\b",
    re.I,
)
# 多片合集：无法对应单一 IMDb 影片，直接排除
MULTI_FILM_RE = re.compile(
    r"(\s+/\s+|\b\d+\s*&\s*\d+\b|\b\d+\s*pack\b|"
    r"\b\d+\s*(films?|movies?)\b|\b(double|triple|quadruple)[\s-]+feature\b|"
    r"\bultimate\b.*\bcollection\b|\bcartoon\s+collection\b|"
    r"\bcartoon\s+festival\b|\bcartoon\s+christmas\b|"
    r"\bcollection\s*\d+\b|\b\d+\s*(disc|disk)\s+set\b|"
    r"\b\d+\s+classic\s+films?\b|\bclassic\s+films?\b|\bclassics\b)",
    re.I,
)
# 明确的现场演出/音乐录影信号
PERFORMANCE_RE = re.compile(
    r"([:\-–—]\s*live\b|\blive\s+(at|from|in)\b|\blive\s*$|\bsongbook\b|"
    r"\bdoo\s*wop\b|\bgreatest\s+hits\b|\bthe\s+singles\b|\bkaraoke\b|"
    r"\bunplugged\b|\bin\s+concert\b|\bconcert\b)",
    re.I,
)
FITNESS_RE = re.compile(
    r"\b(yoga|pilates|workout|work out|fitness|exercise|aerobics|zumba|tae bo|"
    r"tai chi|taiji|qigong|stretching|weight loss|diet plan|body sculpt|abs of|"
    r"step aerobics|dance workout|instructional|tutorial|how to|learn to|"
    r"lesson|lessons|course|masterclass|training program|certification|"
    r"massage|acupressure|chakra|meditation|relaxation|ballet|"
    r"pole dance|belly[ -]?danc\w*|paraglider|compass reading|self help|self-help|"
    r"self defense|self-defense|self protection|self-protection|"
    r"motivational|life coaching|educational|parents guide|square[ -]?danc\w*|"
    r"live your dreams|karen voight|pure (and|&) simple|lean legs|energy sprint|"
    r"video guide|beginners guide|modern drummer|audubon|bird guide)\b",
    re.I,
)
CONCERT_RE = re.compile(
    r"\b(live in concert|in concert|live at|live from|concert|world tour|tour live|"
    r"the singles|greatest hits|live performance|on stage|unplugged|"
    r"music video|karaoke|live by request)\b",
    re.I,
)
SPORTS_EVENT_RE = re.compile(
    r"\b(ncaa|super ?bowls?|championship|playoffs?|world series|"
    r"wrestlemania|king of the ring|wwe|wwf|pwg|czw|ufc|nba|nfl|nhl|mlb|"
    r"nba finals|stanley cup|olympic games|grand prix|boxing match|fight night)\b",
    re.I,
)
NON_MOVIE_TITLE_RE = re.compile(
    r"\b(potty power|baby einstein|phonics|alphabet|multiplication|"
    r"home workout|fishing|knife fighting|photography|real estate|"
    r"medical|anatomy|chemistry|autoharp|fiddle|flute|piano|guitar|"
    r"three stooges|our past|growing pains|knitting|fireplace|symphony|"
    r"kung fu|martial arts?|flamenco from|watercolor|reenactment|reenactors|"
    r"play with me sesame|sesame street|barney|teletubbies|backyardigans|"
    r"jay jay the jet plane|power rangers|gundam|nova[:\s]|cartoon network|"
    r"the lucy show|mr\.? lucky|simpsons|tenchi muyo|cowboy bebop|"
    r"gilgamesh|claymore|dangard|mutant x|"
    r"nat.?l geo|national geographic)\b",
    re.I,
)
# 面包屑/亚马逊分类里的非电影区（健身、音乐录影、教学、CD/书）
NON_MOVIE_CATEGORY_RE = re.compile(
    r"(exercise|fitness|music videos?|concerts?|instructional|educational|"
    r"cds? & vinyl|books|video games|special interests|sports)",
    re.I,
)
NON_MOVIE_CATEGORY_HARD_RE = re.compile(
    r"(exercise|fitness|music videos?|concerts?|instructional|educational|"
    r"cds? & vinyl|books|video games)",
    re.I,
)

MOVIE_DESC_RE = re.compile(
    r"\b(film|movie|starring|stars|directed by|director|screenplay|"
    r"cinema|feature|documentary|cast)\b",
    re.I,
)

KNOWN_FILM_STUDIOS = {basic_clean(x) for x in {
    "warner", "warner bros", "warner home video", "universal", "paramount",
    "sony", "columbia", "tristar", "20th century fox", "fox", "mgm",
    "walt disney", "disney", "buena vista", "lionsgate", "anchor bay",
    "criterion", "new line", "dreamworks", "miramax", "a24", "ifc",
    "focus features", "screen gems", "triStar", "orion", "artisan",
    "vestron", "kino", "criterion collection", "shout factory", "eagle rock",
}}


def s(v: Any) -> str:
    return "" if v is None else str(v)


def txt_list(values: list[str]) -> str:
    return " | ".join(v for v in values if v)


def is_movie_media(fmt: str) -> bool:
    return basic_clean(fmt) in {basic_clean(x) for x in MOVIE_MEDIA}


def classify(rec: dict[str, Any]) -> dict[str, Any]:
    score = 0
    reasons: list[str] = []
    negatives: list[str] = []
    fatal = False

    source = rec.get("source", "")
    title = s(rec.get("title"))
    genres = [g for g in rec.get("genres") or [] if g]
    genres_low = {basic_clean(g) for g in genres}
    directors = rec.get("directors") or []
    actors = rec.get("actors") or []
    writers = rec.get("writers") or []
    producers = rec.get("producers") or []
    contributors = rec.get("contributors_unlabeled") or []
    runtime = rec.get("runtime_minutes")
    mpaa = s(rec.get("mpaa_rating"))
    studio = s(rec.get("studio"))
    breadcrumb = s(rec.get("breadcrumb"))
    bsr = s(rec.get("best_sellers_rank"))
    media = s(rec.get("media_format"))
    description = s(rec.get("description"))

    has_director = bool(directors)
    has_actors = bool(actors)
    has_imdb_rating = rec.get("imdb_rating") is not None
    movie_genre = bool(genres_low & MOVIE_GENRES)
    non_movie_genre = bool(genres_low & NON_MOVIE_GENRES)
    tv_genre = "television" in genres_low
    movies_category = ("movies" in breadcrumb.lower()) or ("movies" in bsr.lower())
    seriesish = bool(SERIES_TITLE_RE.search(title))
    collectionish = bool(COLLECTION_TITLE_RE.search(title))
    multi_filmish = bool(MULTI_FILM_RE.search(title))
    if not multi_filmish and "/" in title:
        segs = [x.strip() for x in title.split("/") if x.strip()]
        if len(segs) >= 2 and all(len(x.split()) >= 2 for x in segs):
            multi_filmish = True
    fitnessish = bool(FITNESS_RE.search(title))
    concertish = bool(CONCERT_RE.search(title)) or bool(PERFORMANCE_RE.search(title))
    sportsish = bool(SPORTS_EVENT_RE.search(title))
    nonmovie_title = bool(NON_MOVIE_TITLE_RE.search(title))
    nonmovie_cat_hard = bool(NON_MOVIE_CATEGORY_HARD_RE.search(breadcrumb))
    nonmovie_cat_soft = bool(NON_MOVIE_CATEGORY_RE.search(breadcrumb)) and not nonmovie_cat_hard

    # IMDb 标题存在性轻量校验（不依赖导演/演员）
    variants = [v for v in (rec.get("title_variants") or []) if v]
    imdb_movie_hit = any(v in MOVIE_KEYS for v in variants)
    imdb_video_hit = (not imdb_movie_hit) and any(v in VIDEO_KEYS for v in variants)

    # ---------------- 无数据 / 致命项 ----------------
    if source in {"unavailable", "error"}:
        return {
            "is_movie_score": 0, "is_movie": 0, "decision": "non_movie",
            "confidence": "high", "reasons": "no product data", "negative_flags": "no_data",
            "match_ready": 0,
        }

    if source == "prime_video":
        entity = basic_clean(s(rec.get("entity_type")))
        ttype = basic_clean(s(rec.get("title_type")))
        if ttype in {"season", "series", "episode", "tvseries", "tvminiseries"} or entity in {"tv show", "tv series"}:
            return {
                "is_movie_score": 0, "is_movie": 0, "decision": "non_movie",
                "confidence": "high", "reasons": "prime tv series/season",
                "negative_flags": "tv_series", "match_ready": 0,
            }
        score += 45
        reasons.append("prime_movie:+45")
        if ttype == "movie" or entity == "movie":
            score += 10
            reasons.append("prime_type_movie:+10")
        if rec.get("imdb_rating") is not None:
            score += 10
            reasons.append("imdb_rating_present:+10")
        if has_director:
            score += 8
            reasons.append("director:+8")
        if len(actors) >= 3:
            score += 8
            reasons.append("cast>=3:+8")
        elif actors:
            score += 4
            reasons.append("cast:+4")
        if runtime and 40 <= runtime <= 300:
            score += 5
            reasons.append("runtime_ok:+5")
        if movie_genre:
            score += 3
            reasons.append("movie_genre:+3")
        if non_movie_genre and not has_imdb_rating:
            score -= 20
            negatives.append("non_movie_genre:-20")
        # Prime 也有剧集/合集内容，需要排除；但有 IMDb 评分时内容关键词负向豁免
        if seriesish:
            score -= 50
            negatives.append("series_title:-50")
        if multi_filmish:
            score -= 60
            negatives.append("multi_film_collection:-60")
        if nonmovie_cat_hard:
            score -= 60
            negatives.append("non_movie_category:-60")
        elif nonmovie_cat_soft:
            score -= 30
            negatives.append("non_movie_category_soft:-30")
        if not has_imdb_rating:
            if fitnessish:
                score -= 60
                negatives.append("fitness_keyword:-60")
            if concertish:
                score -= 55
                negatives.append("concert_keyword:-55")
            if sportsish:
                score -= 50
                negatives.append("sports_event:-50")
            if nonmovie_title:
                score -= 45
                negatives.append("nonmovie_title:-45")
        return _finalize(score, reasons, negatives, fatal, source, has_director, has_actors,
                         movie_genre, runtime, mpaa, studio, media, movies_category, rec,
                         has_imdb_rating=has_imdb_rating)

    # ---------------- 普通商品页 ----------------
    if media in NON_MOVIE_MEDIA or basic_clean(media) in {"book", "audio cd"}:
        fatal = True
        negatives.append("non_movie_media")
        return {
            "is_movie_score": 0, "is_movie": 0, "decision": "non_movie",
            "confidence": "high", "reasons": "non-movie media: " + media,
            "negative_flags": "non_movie_media", "match_ready": 0,
        }

    if is_movie_media(media):
        score += 45
        reasons.append("movie_media:+45")
    elif media:
        score += 5
        reasons.append("unknown_media:+5")

    if movies_category:
        score += 12
        reasons.append("movies_category:+12")

    if imdb_movie_hit:
        score += 18
        reasons.append("imdb_movie_title_hit:+18")
    elif imdb_video_hit:
        score += 8
        reasons.append("imdb_video_title_hit:+8")

    # IMDb 评分是强信号：有评分的几乎都是电影/纪录片/电视节目
    if has_imdb_rating:
        score += 20
        reasons.append("imdb_rating_present:+20")

    if has_director:
        score += 15
        reasons.append("director:+15")
    if len(actors) >= 3:
        score += 12
        reasons.append("actors>=3:+12")
    elif actors:
        score += 8
        reasons.append("actors:+8")
    if len(contributors) >= 2:
        score += 5
        reasons.append("contributors>=2:+5")

    if runtime:
        if 40 <= runtime <= 240:
            score += 6
            reasons.append("runtime_ok:+6")
        elif 240 < runtime <= 400:
            score += 2
            reasons.append("long_runtime:+2")
        elif runtime > 400:
            score -= 15
            negatives.append("very_long_runtime:-15")

    if mpaa and basic_clean(mpaa) not in {"", "n a", "na"}:
        score += 5
        reasons.append("mpaa:+5")

    if movie_genre:
        score += 5
        reasons.append("movie_genre:+5")

    studio_low = basic_clean(studio)
    if studio_low and any(k in studio_low for k in KNOWN_FILM_STUDIOS):
        score += 4
        reasons.append("known_film_studio:+4")
    elif studio_low:
        score += 2
        reasons.append("studio:+2")

    if MOVIE_DESC_RE.search(description[:800]):
        score += 3
        reasons.append("movie_desc:+3")

    if writers:
        score += 2
        reasons.append("writers:+2")
    if producers:
        score += 1
        reasons.append("producers:+1")

    # ---------------- 负向证据 ----------------
    if seriesish:
        score -= 50
        negatives.append("series_title:-50")
    if multi_filmish:
        score -= 60
        negatives.append("multi_film_collection:-60")
    elif collectionish:
        score -= 20
        negatives.append("collection_title:-20")
    if nonmovie_cat_hard:
        score -= 60
        negatives.append("non_movie_category:-60")
    elif nonmovie_cat_soft:
        score -= 30
        negatives.append("non_movie_category_soft:-30")
    # 以下是内容关键词负向：有 IMDb 评分时豁免（评分本身证明是影视内容）
    if not has_imdb_rating:
        if fitnessish:
            score -= 60
            negatives.append("fitness_keyword:-60")
        if concertish:
            score -= 55
            negatives.append("concert_keyword:-55")
        if sportsish:
            score -= 50
            negatives.append("sports_event:-50")
        if nonmovie_title:
            score -= 45
            negatives.append("nonmovie_title:-45")
        if non_movie_genre:
            score -= 45
            negatives.append("non_movie_genre:-45")
        if tv_genre:
            score -= 45
            negatives.append("tv_genre:-45")

    # 多片合集 + 超长片长（如 2 部电影合辑）
    if runtime and runtime >= 220 and re.search(r"\bcollection\b", title, re.I) and not has_imdb_rating:
        score -= 40
        negatives.append("long_collection_runtime:-40")

    # 类型页但只有品牌、没有任何影视内容证据：保守降权
    if not (has_director or has_actors) and re.search(r"\b(brand|store)\b", s(rec.get("byline_text")).lower()):
        score -= 15
        negatives.append("brand_byline:-15")

    return _finalize(score, reasons, negatives, fatal, source, has_director, has_actors,
                     movie_genre, runtime, mpaa, studio, media, movies_category, rec,
                     imdb_movie_hit, imdb_video_hit, has_imdb_rating)


def _finalize(score, reasons, negatives, fatal, source, has_director, has_actors,
              movie_genre, runtime, mpaa, studio, media, movies_category, rec,
              imdb_movie_hit: bool = False, imdb_video_hit: bool = False,
              has_imdb_rating: bool = False) -> dict[str, Any]:
    score = max(0, min(100, int(round(score))))
    title = s(rec.get("title"))
    description = s(rec.get("description"))

    # 三无：无导演、无演员、无任何佐证信息
    corroboration = bool(
        movie_genre or runtime or mpaa or studio or movies_category
        or rec.get("contributors_unlabeled") or rec.get("description")
        or rec.get("prime_release_year")
    )
    three_no = (not has_director and not has_actors and not corroboration)

    # 内容证据：避免仅凭“DVD + 影视分类”把教学/周边误判为电影
    strong_content = bool(
        has_director or has_actors or movie_genre or runtime or mpaa
        or (studio and any(k in basic_clean(studio) for k in KNOWN_FILM_STUDIOS))
        or (source == "prime_video")
    )
    content_evidence = bool(strong_content or imdb_movie_hit or imdb_video_hit or has_imdb_rating)
    has_negative_fatal = any(x in ("non_movie_media", "no_data", "tv_series") for x in negatives)
    # 有 IMDb 评分是强信号：除致命负向外，弱负向（健身/音乐会/系列等）不直接挡死
    blocked_by_negative = any(
        x in negatives for x in (
            "series_title:-50", "fitness_keyword:-60", "concert_keyword:-55",
            "sports_event:-50", "nonmovie_title:-45", "multi_film_collection:-60",
            "long_collection_runtime:-40", "tv_genre:-45",
            "non_movie_category:-60",
        )
    ) and not has_imdb_rating
    # 音乐/表演类类型但没有任何导演证据、也没有 IMDb 电影命中时，视为非电影
    if not has_director and not imdb_movie_hit and "non_movie_genre:-45" in negatives:
        blocked_by_negative = True
    # 无任何页面内容证据时，只有 IMDb 明确命中 movie/tvMovie 才放行
    title_only_ok = strong_content or imdb_movie_hit or (source == "prime_video") or has_imdb_rating

    if three_no or fatal or has_negative_fatal:
        decision = "non_movie"
    elif score >= 60 and content_evidence and not blocked_by_negative and title_only_ok:
        decision = "movie"
    elif score >= 45 and not blocked_by_negative:
        decision = "review"
    else:
        decision = "non_movie"

    is_movie = 1 if decision == "movie" else 0
    if score >= 80:
        confidence = "high"
    elif score >= 60:
        confidence = "medium"
    else:
        confidence = "low"

    match_ready = 1 if (is_movie and (has_director or has_actors or rec.get("contributors_unlabeled"))) else 0

    return {
        "is_movie_score": score,
        "is_movie": is_movie,
        "decision": decision,
        "confidence": confidence,
        "reasons": "; ".join(reasons),
        "negative_flags": "; ".join(negatives),
        "match_ready": match_ready,
        "three_no": int(three_no),
        "content_evidence": int(content_evidence),
    }


def main() -> None:
    os.makedirs(OUT_DIR, exist_ok=True)
    rows = [json.loads(line) for line in open(PAGES, encoding="utf-8")]

    records = []
    for rec in rows:
        cls = classify(rec)
        merged = {**rec, **cls}
        records.append(merged)

    # 分类表
    csv_path = os.path.join(OUT_DIR, "classification.csv")
    cols = [
        "asin", "source", "title", "media_format", "is_movie_score", "is_movie",
        "decision", "confidence", "match_ready", "three_no", "content_evidence",
        "n_directors", "n_actors", "n_writers", "n_contributors",
        "runtime_minutes", "genres", "mpaa_rating", "studio", "breadcrumb",
        "negative_flags", "reasons",
    ]
    with open(csv_path, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for r in sorted(records, key=lambda x: (-x["is_movie_score"], x["asin"])):
            w.writerow({
                "asin": r["asin"], "source": r["source"], "title": r["title"],
                "media_format": r["media_format"],
                "is_movie_score": r["is_movie_score"], "is_movie": r["is_movie"],
                "decision": r["decision"], "confidence": r["confidence"],
                "match_ready": r["match_ready"], "three_no": r.get("three_no", 0),
                "content_evidence": r.get("content_evidence", 0),
                "n_directors": len(r.get("directors") or []),
                "n_actors": len(r.get("actors") or []),
                "n_writers": len(r.get("writers") or []),
                "n_contributors": len(r.get("contributors_unlabeled") or []),
                "runtime_minutes": r.get("runtime_minutes") or "",
                "genres": txt_list(r.get("genres") or []),
                "mpaa_rating": r.get("mpaa_rating", ""),
                "studio": r.get("studio", ""),
                "breadcrumb": r.get("breadcrumb", ""),
                "negative_flags": r.get("negative_flags", ""),
                "reasons": r.get("reasons", ""),
            })

    # 电影表
    movies = [r for r in records if r["is_movie"] == 1]
    movie_cols = [
        "asin", "source", "title", "title_raw", "title_variants", "media_format",
        "directors", "actors", "writers", "producers", "contributors_unlabeled",
        "genres", "runtime_minutes", "product_year", "prime_release_year", "studio", "mpaa_rating",
        "language", "imdb_rating", "description", "is_movie_score", "confidence",
    ]
    movie_path = os.path.join(OUT_DIR, "movies.csv")
    with open(movie_path, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=movie_cols)
        w.writeheader()
        for r in sorted(movies, key=lambda x: (-x["is_movie_score"], x["asin"])):
            w.writerow({
                "asin": r["asin"], "source": r["source"], "title": r["title"],
                "title_raw": r.get("title_raw", ""),
                "title_variants": txt_list(r.get("title_variants") or []),
                "media_format": r["media_format"],
                "directors": txt_list(r.get("directors") or []),
                "actors": txt_list(r.get("actors") or []),
                "writers": txt_list(r.get("writers") or []),
                "producers": txt_list(r.get("producers") or []),
                "contributors_unlabeled": txt_list(r.get("contributors_unlabeled") or []),
                "genres": txt_list(r.get("genres") or []),
                "runtime_minutes": r.get("runtime_minutes") or "",
                "product_year": r.get("product_year") or "",
                "prime_release_year": r.get("prime_release_year") or "",
                "studio": r.get("studio", ""),
                "mpaa_rating": r.get("mpaa_rating", ""),
                "language": r.get("language", ""),
                "imdb_rating": r.get("imdb_rating") if r.get("imdb_rating") is not None else "",
                "description": (r.get("description") or "")[:500],
                "is_movie_score": r["is_movie_score"],
                "confidence": r["confidence"],
            })

    # 复核表
    review = [r for r in records if r["decision"] == "review"]
    review_path = os.path.join(OUT_DIR, "review.csv")
    with open(review_path, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for r in sorted(review, key=lambda x: -x["is_movie_score"]):
            w.writerow({
                "asin": r["asin"], "source": r["source"], "title": r["title"],
                "media_format": r["media_format"],
                "is_movie_score": r["is_movie_score"], "is_movie": r["is_movie"],
                "decision": r["decision"], "confidence": r["confidence"],
                "match_ready": r["match_ready"], "three_no": r.get("three_no", 0),
                "content_evidence": r.get("content_evidence", 0),
                "n_directors": len(r.get("directors") or []),
                "n_actors": len(r.get("actors") or []),
                "n_writers": len(r.get("writers") or []),
                "n_contributors": len(r.get("contributors_unlabeled") or []),
                "runtime_minutes": r.get("runtime_minutes") or "",
                "genres": txt_list(r.get("genres") or []),
                "mpaa_rating": r.get("mpaa_rating", ""),
                "studio": r.get("studio", ""),
                "breadcrumb": r.get("breadcrumb", ""),
                "negative_flags": r.get("negative_flags", ""),
                "reasons": r.get("reasons", ""),
            })

    from collections import Counter
    print("classification:", Counter(r["decision"] for r in records))
    print("sources:", Counter(r["source"] for r in records))
    print("movies:", len(movies), "match_ready:", sum(r["match_ready"] for r in movies))
    print("review:", len(review), "non_movie:", sum(1 for r in records if r["decision"] == "non_movie"))
    print("outputs:", csv_path, movie_path, review_path)


if __name__ == "__main__":
    main()
