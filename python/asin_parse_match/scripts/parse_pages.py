"""第 1 步：解析 Amazon ASIN 页面为统一结构化 JSONL。

支持三类页面：
- prime_video: Prime Video 详情页（hydration JSON + DOM 元数据）
- product:      普通实体/数字商品页（productTitle + byline + detail bullets + overview）
- unavailable:  继续购物/拦截等无商品信息页面

输出 out/pages.jsonl，每行一个 ASIN。
"""

from __future__ import annotations

import glob
import gzip
import json
import os
import re
import sys
from typing import Any

from bs4 import BeautifulSoup

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import (  # noqa: E402
    MOVIE_MEDIA,
    basic_clean,
    decode_html_bytes,
    detect_media_format,
    is_person_like_name,
    parse_runtime_minutes,
    split_people,
    title_variants,
)

_HERE = os.path.dirname(os.path.abspath(__file__))            # .../scripts
_PYTHON_DIR = os.path.dirname(os.path.dirname(_HERE))         # python/
if _PYTHON_DIR not in sys.path:
    sys.path.insert(0, _PYTHON_DIR)
from pipeline.config import OUT, RAW_HTML  # noqa: E402

RAW_DIR = RAW_HTML                                            # 原始网页目录
OUT_DIR = OUT                                                 # 中间产物目录


# ---------------------------------------------------------------------------
# 小工具
# ---------------------------------------------------------------------------

def clean_key(k: str) -> str:
    """清洗 detail bullet 的键名（去掉 ‎/‏/‎ 与冒号）。"""
    k = re.sub(r"[\u200e\u200f\u200b\u00a0]", " ", k)
    k = re.sub(r"\s+", " ", k)
    return k.strip(" :\t\n").lower()


def clean_value(v: str) -> str:
    v = re.sub(r"[\u200e\u200f\u200b\u00a0]", " ", v or "")
    return re.sub(r"\s+", " ", v).strip()


def add_detail(details: dict[str, list[str]], key: str, value: str) -> None:
    key = clean_key(key)
    value = clean_value(value)
    if not key or not value:
        return
    details.setdefault(key, [])
    if value not in details[key]:
        details[key].append(value)


def first_detail(details: dict[str, list[str]], *keys: str) -> str:
    for k in keys:
        vals = details.get(k)
        if vals:
            return vals[0]
    return ""


def all_detail_people(details: dict[str, list[str]], *keys: str) -> list[str]:
    out: list[str] = []
    for k in keys:
        for val in details.get(k, []):
            out.extend(split_people(val))
    return out


def dedupe(seq: list[str]) -> list[str]:
    seen = set()
    out = []
    for x in seq:
        x = clean_value(x)
        if not x:
            continue
        k = basic_clean(x)
        if k in seen:
            continue
        seen.add(k)
        out.append(x)
    return out


def parse_byline(soup: BeautifulSoup) -> tuple[dict[str, list[str]], str, str, str]:
    """解析普通页 byline，返回角色人名、Format、Rated、原始文本。"""
    roles: dict[str, list[str]] = {"actor": [], "director": [], "producer": [], "writer": []}
    fmt = rated = ""
    el = soup.select_one("#bylineInfo")
    if not el:
        return roles, fmt, rated, ""

    for sp in el.select("span.author"):
        a = sp.select_one("a")
        if not a:
            continue
        name = clean_value(a.get_text(" ", strip=True))
        role_text = clean_value(sp.get_text(" ", strip=True))
        role_text_low = role_text.lower()
        if "actor" in role_text_low or "actress" in role_text_low:
            roles["actor"].append(name)
        if "director" in role_text_low:
            roles["director"].append(name)
        if "producer" in role_text_low:
            roles["producer"].append(name)
        if "writer" in role_text_low or "screenwriter" in role_text_low:
            roles["writer"].append(name)

    txt = clean_value(el.get_text(" | ", strip=True))
    m = re.search(r"Format:\s*\|?\s*([^|]+)", txt, re.I)
    if m:
        fmt = clean_value(m.group(1))
    m = re.search(r"Rated:\s*\|?\s*([A-Za-z0-9+\-]+)", txt, re.I)
    if m:
        rated = clean_value(m.group(1))
    return roles, fmt, rated, txt


def parse_tables(soup: BeautifulSoup, details: dict[str, list[str]]) -> None:
    """解析 productDetails / techSpec 表格。"""
    selectors = [
        "#productDetails_detailBullets_sections1 tr",
        "#productDetails_techSpec_section_1 tr",
        "#productDetails_detailBullets_sections2 tr",
        "table.prodDetTable tr",
    ]
    for sel in selectors:
        for tr in soup.select(sel):
            th = tr.find("th")
            tds = tr.find_all("td")
            if th and tds:
                add_detail(details, th.get_text(" ", strip=True), tds[-1].get_text(" ", strip=True))
            elif len(tds) >= 2:
                add_detail(details, tds[0].get_text(" ", strip=True), tds[1].get_text(" ", strip=True))


def parse_overview(soup: BeautifulSoup) -> dict[str, str]:
    """解析 productOverview 表格（Genre/Format/Contributor/Language/Runtime...）。"""
    ov: dict[str, str] = {}
    for tr in soup.select("#productOverview_feature_div tr"):
        bold = tr.select_one("td.a-span3 span.a-text-bold")
        tds = tr.find_all("td")
        if bold and tds:
            key = clean_key(bold.get_text(" ", strip=True))
            val = clean_value(tds[-1].get_text(" ", strip=True))
            if key and val:
                ov.setdefault(key, val)
    return ov


def get_description(soup: BeautifulSoup) -> str:
    """抽取商品描述/剧情简介（截断，避免过大）。"""
    chunks: list[str] = []
    for sel in [
        "#productDescription",
        "#bookDescription_feature_div",
        "#editorialReviews_feature_div",
        "#aplus",
        "#feature-bullets",
    ]:
        el = soup.select_one(sel)
        if el:
            txt = clean_value(el.get_text(" ", strip=True))
            if txt and txt not in chunks:
                chunks.append(txt)
    return " ".join(chunks)[:3000]


def get_breadcrumb(soup: BeautifulSoup) -> str:
    el = soup.select_one("#wayfinding-breadcrumbs_feature_div")
    if not el:
        return ""
    return clean_value(re.sub(r"\s*›\s*", " > ", el.get_text(" ", strip=True)))


def get_best_sellers_rank(details: dict[str, list[str]]) -> str:
    return first_detail(details, "best sellers rank")


def page_title_from_html(soup: BeautifulSoup) -> str:
    if not soup.title:
        return ""
    t = clean_value(soup.title.get_text(" ", strip=True))
    t = re.sub(r"^Amazon\.com\s*:\s*", "", t)
    t = re.sub(r"\s*:\s*Movies\s*&\s*TV\s*$", "", t, flags=re.I)
    return t


# ---------------------------------------------------------------------------
# Prime Video 页面
# ---------------------------------------------------------------------------

def parse_prime(soup: BeautifulSoup, asin: str) -> dict[str, Any] | None:
    script = soup.select_one("script#dv-web-page-hydration-data")
    if not script or not script.string:
        return None
    try:
        data = json.loads(script.string)
    except Exception:
        return None

    body = data.get("init", {}).get("preparations", {}).get("body", {})
    atf = body.get("atf", {}).get("state", {})
    btf = body.get("btf", {}).get("state", {})

    hd = atf.get("detail", {}).get("headerDetail", {}).get(asin) or {}
    if not hd:
        hd = btf.get("detail", {}).get("btfMoreDetails", {}).get(asin) or {}
    if not hd:
        return None

    contributors = hd.get("contributors", {}) or {}
    cast = [c.get("name", "") for c in contributors.get("cast", []) or []]
    directors = [c.get("name", "") for c in contributors.get("directors", []) or []]
    producers = [c.get("name", "") for c in contributors.get("producers", []) or []]
    writers = [c.get("name", "") for c in contributors.get("writers", []) or []]

    genres = [g.get("text", "") for g in hd.get("genres", []) or [] if g.get("text")]

    runtime_min = None
    duration = hd.get("duration")
    if isinstance(duration, (int, float)) and duration > 0:
        runtime_min = int(round(duration / 60))
    elif hd.get("runtime"):
        runtime_min = parse_runtime_minutes(hd["runtime"])

    imdb = atf.get("imdb", {}).get(asin, {}) or {}
    imdb_score = imdb.get("score")

    rating_badge = hd.get("ratingBadge", {}) or {}
    mpaa = rating_badge.get("displayText") or rating_badge.get("description") or ""

    subtitles = []
    for key in ("subtitles", "enhancedSubtitles"):
        for s in hd.get(key, []) or []:
            if isinstance(s, dict):
                subtitles.append(s.get("text", ""))
            elif isinstance(s, str):
                subtitles.append(s)

    # DOM 元数据作为 Studio 等补充
    dom_meta: dict[str, str] = {}
    for dl in soup.select('dl[data-testid="metadata-row"]'):
        dt = dl.find("dt")
        dd = dl.find("dd")
        if dt and dd:
            dom_meta[clean_key(dt.get_text(" ", strip=True))] = clean_value(dd.get_text(" ", strip=True))

    studio = dom_meta.get("studio", "")
    if not studio:
        for dl in soup.select('dl[data-testid="metadata-row"]'):
            dt = dl.find("dt")
            dd = dl.find("dd")
            if dt and dd and clean_key(dt.get_text(" ", strip=True)) == "studio":
                studio = clean_value(dd.get_text(" ", strip=True))

    title = hd.get("title") or page_title_from_html(soup)
    synopsis = clean_value(hd.get("synopsis", ""))

    return {
        "asin": asin,
        "source": "prime_video",
        "page_title": page_title_from_html(soup),
        "title": clean_value(title),
        "title_raw": clean_value(title),
        "title_variants": sorted(title_variants(title)),
        "media_format": "Prime Video",
        "format_values": ["Prime Video"],
        "entity_type": hd.get("entityType", ""),
        "title_type": hd.get("titleType", ""),
        "directors": dedupe(directors),
        "actors": dedupe(cast),
        "writers": dedupe(writers),
        "producers": dedupe(producers),
        "contributors_unlabeled": [],
        "genres": dedupe(genres),
        "runtime_minutes": runtime_min,
        "release_date_raw": clean_value(hd.get("releaseDate", "")),
        "product_year": None,
        "prime_release_year": hd.get("releaseYear"),
        "studio": clean_value(studio),
        "mpaa_rating": clean_value(mpaa),
        "language": ", ".join(hd.get("audioTracks", []) or []),
        "subtitles": ", ".join(dedupe(subtitles)),
        "imdb_rating": imdb_score,
        "amazon_rating": (hd.get("amazonRating", {}) or {}).get("value"),
        "is_prime": bool(hd.get("isPrime")),
        "description": synopsis,
        "best_sellers_rank": "",
        "breadcrumb": "Prime Video",
        "byline_text": "",
        "byline_roles": {},
        "extraction_notes": [],
    }


# ---------------------------------------------------------------------------
# 普通商品页
# ---------------------------------------------------------------------------

def parse_ratings(soup: BeautifulSoup) -> tuple[float | None, float | None]:
    """提取普通商品页的 Amazon 星级与 IMDb 评分。

    Amazon：<span id="acrPopover" title="4.6 out of 5 stars">
    IMDb：  <span class="imdb-rating"><i>IMDb</i><strong>6.6</strong>/10.0</span>
    """
    def _num(text: str) -> float | None:
        m = re.search(r"(\d+(?:\.\d+)?)", text or "")
        if not m:
            return None
        try:
            return float(m.group(1))
        except ValueError:
            return None

    amazon_rating = None
    acr = soup.select_one("#acrPopover")
    if acr:
        amazon_rating = _num(acr.get("title") or "")
    if amazon_rating is None:
        alt = soup.select_one("#acrPopover .a-icon-alt")
        if alt:
            amazon_rating = _num(alt.get_text(" ", strip=True))

    imdb_rating = None
    imdb_span = soup.select_one("span.imdb-rating")
    if imdb_span:
        strong = imdb_span.select_one("strong")
        imdb_rating = _num(strong.get_text(strip=True) if strong
                           else imdb_span.get_text(" ", strip=True))
    return amazon_rating, imdb_rating


def parse_product(soup: BeautifulSoup, asin: str) -> dict[str, Any]:
    title_el = soup.select_one("#productTitle")
    title = clean_value(title_el.get_text(" ", strip=True)) if title_el else ""

    subtitle_el = soup.select_one("#productSubtitle")
    subtitle = clean_value(subtitle_el.get_text(" ", strip=True)) if subtitle_el else ""

    details: dict[str, list[str]] = {}
    # detail bullets
    for li in soup.select("#detailBullets_feature_div li span.a-list-item"):
        bold = li.select_one("span.a-text-bold")
        if not bold:
            continue
        key = bold.get_text(" ", strip=True)
        key_word = clean_key(key)
        full = clean_value(li.get_text(" ", strip=True))
        # 结构化剥掉 "Director : " / "Actors:" 这类键前缀
        val = re.sub(
            r"^\s*" + re.escape(key_word) + r"\s*[:：\-–—.]?\s*",
            "", full, flags=re.I,
        )
        if val == full:
            val = full.replace(clean_value(key), "", 1)
        val = clean_value(val).lstrip(":：-–— ").strip()
        add_detail(details, key, val)

    parse_tables(soup, details)
    overview = parse_overview(soup)
    roles, byline_fmt, byline_rated, byline_text = parse_byline(soup)

    # 统一取值
    directors = dedupe(roles["director"] + all_detail_people(details, "director", "directors"))
    actors = dedupe(roles["actor"] + all_detail_people(details, "actors", "actor", "starring", "cast"))
    writers = dedupe(roles["writer"] + all_detail_people(details, "writers", "writer", "screenwriter"))
    producers = dedupe(roles["producer"] + all_detail_people(details, "producers", "producer"))

    contributors_unlabeled = split_people(overview.get("contributor", ""))
    contributors_unlabeled = [p for p in contributors_unlabeled if is_person_like_name(p)]
    contributors_unlabeled = dedupe(contributors_unlabeled)
    # 去掉已被明确角色覆盖的人
    covered = {basic_clean(x) for x in directors + actors + writers + producers}
    contributors_unlabeled = [p for p in contributors_unlabeled if basic_clean(p) not in covered]

    genres = split_people(overview.get("genre", ""))
    for g in details.get("genre", []):
        genres.extend(split_people(g))
    genres =dedupe([g for g in genres if g])

    fmt_values = [byline_fmt, subtitle, overview.get("format", "")]
    fmt_values += details.get("media format", [])
    fmt_values += details.get("format", [])
    fmt_values = [v for v in fmt_values if v]
    media_format = detect_media_format(fmt_values + [title, " ".join(details.get("format", []))])

    runtime_raw = (
        first_detail(details, "run time", "runtime")
        or overview.get("runtime", "")
    )
    runtime_min = parse_runtime_minutes(runtime_raw)

    mpaa = first_detail(details, "mpaa rating", "rated") or byline_rated
    studio = first_detail(details, "studio", "manufacturer", "label", "publisher")

    release_date = first_detail(details, "release date")
    product_year = None
    m = re.search(r"(19|20)\d{2}", release_date)
    if m:
        product_year = int(m.group(0))

    language = first_detail(details, "language") or overview.get("language", "")
    subtitles = first_detail(details, "subtitles")

    amazon_rating, imdb_rating = parse_ratings(soup)

    return {
        "asin": asin,
        "source": "product",
        "page_title": page_title_from_html(soup),
        "title": title,
        "title_raw": title,
        "title_variants": sorted(title_variants(title)),
        "media_format": media_format,
        "format_values": dedupe(fmt_values),
        "entity_type": "",
        "title_type": "",
        "directors": directors,
        "actors": actors,
        "writers": writers,
        "producers": producers,
        "contributors_unlabeled": contributors_unlabeled,
        "genres": genres,
        "runtime_minutes": runtime_min,
        "release_date_raw": release_date,
        "product_year": product_year,
        "prime_release_year": None,
        "studio": clean_value(studio),
        "mpaa_rating": clean_value(mpaa),
        "language": clean_value(language),
        "subtitles": clean_value(subtitles),
        "imdb_rating": imdb_rating,
        "amazon_rating": amazon_rating,
        "is_prime": False,
        "description": get_description(soup),
        "best_sellers_rank": get_best_sellers_rank(details),
        "breadcrumb": get_breadcrumb(soup),
        "byline_text": byline_text,
        "byline_roles": {k: dedupe(v) for k, v in roles.items() if v},
        "extraction_notes": [],
        "details": {k: v for k, v in details.items()},
        "overview": overview,
    }


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------

def parse_file(path: str) -> dict[str, Any]:
    asin = os.path.basename(path).split(".")[0]
    with gzip.open(path, "rb") as fh:
        raw = fh.read()
    html = decode_html_bytes(raw)
    soup = BeautifulSoup(html, "lxml")

    prime = parse_prime(soup, asin) if "dv-web-page-hydration-data" in html else None
    if prime:
        return prime

    if 'id="productTitle"' in html:
        rec = parse_product(soup, asin)
        # 去掉中间调试字段（details/overview 不进入最终输出）
        rec.pop("details", None)
        rec.pop("overview", None)
        return rec

    return {
        "asin": asin,
        "source": "unavailable",
        "page_title": page_title_from_html(soup),
        "title": "",
        "title_raw": "",
        "title_variants": [],
        "media_format": "",
        "format_values": [],
        "entity_type": "",
        "title_type": "",
        "directors": [],
        "actors": [],
        "writers": [],
        "producers": [],
        "contributors_unlabeled": [],
        "genres": [],
        "runtime_minutes": None,
        "release_date_raw": "",
        "product_year": None,
        "prime_release_year": None,
        "studio": "",
        "mpaa_rating": "",
        "language": "",
        "subtitles": "",
        "imdb_rating": None,
        "amazon_rating": None,
        "is_prime": False,
        "description": "",
        "best_sellers_rank": "",
        "breadcrumb": "",
        "byline_text": "",
        "byline_roles": {},
        "extraction_notes": ["no product data (continue shopping / blocked page)"],
    }


def main() -> None:
    os.makedirs(OUT_DIR, exist_ok=True)
    files = sorted(glob.glob(os.path.join(RAW_DIR, "*", "*.html.gz")))
    # 支持快速验证：PARSE_LIMIT=N 时只解析前 N 个网页
    limit = int(os.environ.get("PARSE_LIMIT", "0") or 0)
    if limit:
        files = files[:limit]
    out_path = os.path.join(OUT_DIR, "pages.jsonl")
    stats: dict[str, int] = {}
    errors = 0
    with open(out_path, "w", encoding="utf-8") as out:
        for i, path in enumerate(files, 1):
            try:
                rec = parse_file(path)
            except Exception as e:  # 单页失败不影响整体
                rec = {
                    "asin": os.path.basename(path).split(".")[0],
                    "source": "error",
                    "title": "",
                    "extraction_notes": [f"{type(e).__name__}: {e}"],
                }
                errors += 1
            stats[rec.get("source", "?")] = stats.get(rec.get("source", "?"), 0) + 1
            out.write(json.dumps(rec, ensure_ascii=False) + "\n")
            if i % 100 == 0:
                print(f"  parsed {i}/{len(files)}", flush=True)
    print("done:", out_path)
    print("stats:", stats, "errors:", errors)


if __name__ == "__main__":
    main()
