"""第 3 步：把电影表与 IMDb 数据集匹配并补全信息。

匹配策略（由强到弱）：
1. 标题规范化精确匹配（去格式后缀、忽略 the/a/an、数字词互换）；
2. 导演 nconst 交叉验证；
3. 演员 nconst 交叉验证（≥2 人最强）；
4. 编剧/未知角色贡献者交叉验证；
5. 仅标题匹配时，用片长/类型消歧，仍多解则标 ambiguous。

注意：普通商品页的 Release date 是碟片发行日期，绝不作为电影年份；
Prime Video 页面的 releaseYear 也常是上线年，因此年份不参与匹配打分。

产物：
- out/matched.csv
- out/ambiguous.csv
- out/unmatched.csv
"""

from __future__ import annotations

import csv
import gzip
import os
import pickle
import re
import subprocess
import sys
import time
from collections import defaultdict
from difflib import SequenceMatcher

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import (  # noqa: E402
    basic_clean,
    name_variants,
    surname_key,
    title_variants,
)

_HERE = os.path.dirname(os.path.abspath(__file__))            # .../scripts
_PYTHON_DIR = os.path.dirname(os.path.dirname(_HERE))         # python/
if _PYTHON_DIR not in sys.path:
    sys.path.insert(0, _PYTHON_DIR)
from pipeline.config import OUT, RAW  # noqa: E402

DATA = RAW
MOVIES = os.path.join(OUT, "movies.csv")
INDEX = os.path.join(OUT, "imdb_title_index.pkl")
NAME_BASICS = os.path.join(DATA, "name.basics.tsv.gz")
CREW = os.path.join(DATA, "title.crew.tsv.gz")
PRINCIPALS = os.path.join(DATA, "title.principals.tsv.gz")

TMP_PRINCIPALS = os.path.join(OUT, "_principals_filtered.tsv")
TMP_CREW = os.path.join(OUT, "_crew_filtered.tsv")
TMP_NAMES = os.path.join(OUT, "_names_filtered.tsv")
TMP_SET = os.path.join(OUT, "_id_set.txt")

# 输出时使用的 nconst -> 姓名映射（main 中填充）
name_map_global: dict[str, str] = {}


# ---------------------------------------------------------------------------
# 工具
# ---------------------------------------------------------------------------

def split_list(s: str) -> list[str]:
    return [x.strip() for x in (s or "").split(" | ") if x.strip()]


def to_int(v) -> int | None:
    try:
        if v in (None, "", "\\N"):
            return None
        return int(v)
    except (TypeError, ValueError):
        return None


def write_set_file(values: set[str]) -> None:
    with open(TMP_SET, "w", encoding="utf-8") as f:
        for v in values:
            if v:
                f.write(v + "\n")


def run_awk_filter(command: str) -> None:
    t0 = time.time()
    proc = subprocess.run(command, shell=True, executable="/bin/zsh")
    if proc.returncode != 0:
        raise RuntimeError(f"awk filter failed: {command}")
    print(f"  filtered in {time.time()-t0:.0f}s", flush=True)


def token_jaccard(a: str, b: str) -> float:
    ta, tb = set(a.split()), set(b.split())
    if not ta or not tb:
        return 0.0
    return len(ta & tb) / len(ta | tb)


def name_norm_set(names: list[str]) -> set[str]:
    """人名规范化集合；单词姓名额外保留姓氏键。"""
    out: set[str] = set()
    for n in names:
        out |= name_variants(n)
        sk = surname_key(n)
        if sk:
            out.add(sk)
    return out


# ---------------------------------------------------------------------------
# 1. 解析电影表
# ---------------------------------------------------------------------------

def load_movies() -> list[dict]:
    rows: list[dict] = []
    with open(MOVIES, encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            variants = set(split_list(r["title_variants"]))
            rows.append({
                "asin": r["asin"],
                "title": r["title"],
                "title_raw": r.get("title_raw", ""),
                "variants": variants,
                "tokens": set(max(variants, key=len).split()) if variants else set(),
                "media_format": r["media_format"],
                "directors": split_list(r["directors"]),
                "actors": split_list(r["actors"]),
                "writers": split_list(r["writers"]),
                "producers": split_list(r["producers"]),
                "contributors": split_list(r["contributors_unlabeled"]),
                "genres": split_list(r["genres"]),
                "runtime": to_int(r.get("runtime_minutes")),
                "product_year": to_int(r.get("product_year")),
                "prime_year": to_int(r.get("prime_release_year")),
                "studio": r.get("studio", ""),
                "mpaa": r.get("mpaa_rating", ""),
                "description": r.get("description", ""),
                "score": to_int(r.get("is_movie_score")),
                "class_conf": r.get("confidence", ""),
            })
    return rows


# ---------------------------------------------------------------------------
# 2. 人名解析：page name -> nconst
# ---------------------------------------------------------------------------

def resolve_names(movies: list[dict]) -> tuple[dict, dict, set]:
    """扫描 name.basics，把页面人名解析为 nconst。

    返回 name_index(variant -> nconsts), nconst_info, query_variants。
    """
    query_variants: set[str] = set()
    for m in movies:
        for key in ("directors", "actors", "writers", "producers", "contributors"):
            for n in m[key]:
                query_variants |= name_variants(n)
    print(f"  query name variants: {len(query_variants)}", flush=True)

    name_index: dict[str, list[str]] = defaultdict(list)
    nconst_info: dict[str, dict] = {}
    t0 = time.time()
    n = 0
    with gzip.open(NAME_BASICS, "rt", encoding="utf-8", errors="replace") as f:
        f.readline()
        for line in f:
            n += 1
            parts = line.rstrip("\n").split("\t")
            if len(parts) < 5:
                continue
            nconst, primary, birth, death, prof = parts[:5]
            # 快速路径：两段姓名通常只需要 base 键
            base = basic_clean(primary)
            toks = base.split()
            if len(toks) == 2:
                vs = (base,)
            elif base in query_variants:
                vs = (base,)
            else:
                vs = tuple(name_variants(primary))
            if not any(v in query_variants for v in vs):
                continue
            nconst_info[nconst] = {"name": primary, "prof": prof}
            for v in vs:
                if v in query_variants and len(name_index[v]) < 30:
                    name_index[v].append(nconst)
            if n % 2_000_000 == 0:
                print(f"    names {n} hits {len(nconst_info)} {time.time()-t0:.0f}s", flush=True)
    print(f"  resolved nconsts: {len(nconst_info)} ({time.time()-t0:.0f}s)", flush=True)
    return name_index, nconst_info, query_variants


def pick_nconsts(person: str, role: str, name_index: dict, nconst_info: dict) -> set[str]:
    variants = name_variants(person)
    cands: set[str] = set()
    for v in variants:
        cands.update(name_index.get(v, []))
    if not cands:
        return set()

    prof_key = {
        "director": ("director",),
        "actor": ("actor", "actress", "self"),
        "writer": ("writer",),
        "producer": ("producer",),
        "flex": (),
    }.get(role, ())

    if prof_key:
        preferred = {
            n for n in cands
            if any(p in (nconst_info.get(n, {}).get("prof") or "") for p in prof_key)
        }
        if preferred:
            return preferred
    return cands


# ---------------------------------------------------------------------------
# 3. 预过滤 IMDb 大表
# ---------------------------------------------------------------------------

def filter_principals(id_set: set[str]) -> None:
    write_set_file(id_set)
    cmd = (
        f"gzip -dc {PRINCIPALS!r} | awk -F'\\t' "
        f"'NR==FNR{{k[$1]=1;next}} FNR==1{{next}} ($3 in k)||($1 in k)' "
        f"{TMP_SET!r} - > {TMP_PRINCIPALS!r}"
    )
    run_awk_filter(cmd)


def filter_crew(id_set: set[str]) -> None:
    write_set_file(id_set)
    cmd = (
        f"gzip -dc {CREW!r} | awk -F'\\t' "
        f"'NR==FNR{{k[$1]=1;next}} FNR==1{{next}} "
        f"{{if($1 in k){{print;next}} "
        f"n=split($2,a,\",\"); for(i=1;i<=n;i++) if(a[i] in k){{print;next}} "
        f"n=split($3,a,\",\"); for(i=1;i<=n;i++) if(a[i] in k){{print;next}}}}' "
        f"{TMP_SET!r} - > {TMP_CREW!r}"
    )
    run_awk_filter(cmd)


def filter_names(id_set: set[str]) -> None:
    write_set_file(id_set)
    cmd = (
        f"gzip -dc {NAME_BASICS!r} | awk -F'\\t' "
        f"'NR==FNR{{k[$1]=1;next}} FNR==1{{next}} ($1 in k)' "
        f"{TMP_SET!r} - > {TMP_NAMES!r}"
    )
    run_awk_filter(cmd)


# ---------------------------------------------------------------------------
# 4. 匹配
# ---------------------------------------------------------------------------

def score_candidate(m: dict, tconst: str, info: dict, crew: dict, cast: dict,
                    name_map: dict, page_dir_nc: set, page_act_nc: set,
                    page_wr_nc: set, page_flex_nc: set,
                    page_dir_names: set, page_act_names: set,
                    page_surnames: set, page_genres: set,
                    candidate_variants: dict) -> dict | None:
    imdb = info.get(tconst)
    if not imdb:
        return None

    cand_vars = candidate_variants.get(tconst)
    if cand_vars is None:
        cand_vars = title_variants(imdb["primaryTitle"]) | title_variants(imdb["originalTitle"])
        candidate_variants[tconst] = cand_vars

    exact = bool(m["variants"] & cand_vars)
    if exact:
        title_sim = 1.0
    else:
        title_sim = 0.0
        for v in m["variants"]:
            for cv in cand_vars:
                j = token_jaccard(v, cv)
                if j > title_sim:
                    title_sim = j
                if j >= 0.6:
                    ratio = SequenceMatcher(None, v, cv).ratio()
                    if ratio * 0.97 > title_sim:
                        title_sim = ratio * 0.97

    cand_dirs, cand_writers = crew.get(tconst, (set(), set()))
    cand_people = cast.get(tconst, set())
    cand_dirs = set(cand_dirs)
    cand_writers = set(cand_writers)
    cand_people = set(cand_people)

    dir_m = len(page_dir_nc & cand_dirs)
    act_m = len(page_act_nc & cand_people)
    wr_m = len(page_wr_nc & cand_writers)
    flex_m = len(page_flex_nc & (cand_dirs | cand_writers | cand_people))

    # 姓名兜底匹配（nconst 未解析成功、或 Amazon 只给姓氏）
    cand_dir_names: set[str] = set()
    cand_people_names: set[str] = set()
    for n in cand_dirs:
        nm = name_map.get(n, "")
        if nm:
            cand_dir_names |= name_variants(nm)
    for n in cand_people:
        nm = name_map.get(n, "")
        if nm:
            cand_people_names |= name_variants(nm)
    name_dir_m = len(page_dir_names & cand_dir_names) if page_dir_names else 0
    name_act_m = len(page_act_names & cand_people_names) if page_act_names else 0
    cand_surnames = {surname_key(n) for n in (cand_dir_names | cand_people_names)}
    cand_surnames.discard("")
    surf_m = len(page_surnames & cand_surnames) if page_surnames else 0

    # 商品描述里若出现完整人名，可作为没有结构化演职员字段时的佐证
    desc_m = 0
    desc_text = " " + basic_clean(m.get("description", "")) + " "
    if len(desc_text) > 4:
        for nv in cand_dir_names | cand_people_names:
            if len(nv.split()) >= 2 and re.search(r"\b" + re.escape(nv) + r"\b", desc_text):
                desc_m += 1
    dir_m_total = dir_m + (1 if name_dir_m and not dir_m else 0)
    # 姓氏匹配只在没有精确 nconst 命中时兜底；多个不同姓氏同时命中更具说服力
    act_m_total = act_m + (1 if name_act_m and not act_m else 0)
    if not act_m and not name_act_m and surf_m:
        act_m_total = min(surf_m, 3)

    rt = to_int(imdb.get("runtimeMinutes"))
    runtime_diff = abs(m["runtime"] - rt) if (m["runtime"] and rt) else None
    year = to_int(imdb.get("startYear"))
    # 商品/流媒体发行年不能当作电影首映年，仅用于展示，不参与打分
    year_diff = abs(m["prime_year"] - year) if (m["prime_year"] and year) else None
    imdb_genres = {basic_clean(g) for g in (imdb.get("genres") or "").split(",") if g}
    genre_overlap = len(page_genres & imdb_genres) if page_genres else 0

    # 候选片名对页面标题的“覆盖精度”，用于区分同名续集/纪录片
    cand_tokens = set(basic_clean(imdb["primaryTitle"]).split())
    title_precision = (
        len(m["tokens"] & cand_tokens) / len(cand_tokens) if (m["tokens"] and cand_tokens) else 0.0
    )

    s = 0.50 * title_sim + 0.10 * title_precision
    page_seq = list(m["tokens"])
    if page_seq and page_seq[0] in {"the", "a", "an"}:
        page_seq = page_seq[1:]
    cand_seq = list(cand_tokens)
    if cand_seq and cand_seq[0] in {"the", "a", "an"}:
        cand_seq = cand_seq[1:]
    if page_seq and page_seq == cand_seq:
        s += 0.05
    if dir_m_total:
        s += 0.30 + 0.02 * min(dir_m_total - 1, 2)
    if act_m_total:
        s += 0.10 + 0.05 * min(act_m_total - 1, 3)
    if wr_m:
        s += 0.05
    if flex_m:
        s += 0.04 * min(flex_m, 2)
    if desc_m:
        s += 0.05 * min(desc_m, 3)
    if runtime_diff is not None:
        s += 0.08 if runtime_diff <= 10 else (0.03 if runtime_diff <= 20 else -0.06)
    # 商品发行年只能作为“不可能早于影片首映”的上界，不能当作首映年
    product_year = m.get("product_year")
    if product_year and product_year >= 1900 and year and year > product_year + 1:
        s -= 0.30
    if imdb.get("titleType") == "movie":
        s += 0.02
    elif imdb.get("titleType") == "video":
        s -= 0.01
    if year:
        s += 0.01
    if genre_overlap:
        s += 0.05
    s = max(0.0, s)

    title_strong = title_sim >= 0.92
    title_ok = title_sim >= 0.80
    people_dir = dir_m_total >= 1
    people_act1 = act_m_total >= 1
    people_act2 = act_m_total >= 2
    people_writer = wr_m >= 1
    people_desc = desc_m >= 1

    strong = (
        (people_dir and title_ok)
        or (people_dir and people_act1)
        or (people_act2 and title_sim >= 0.70)
        or (desc_m >= 2 and title_ok)
    )
    medium = (
        (title_strong and (people_dir or people_act1 or people_writer or people_desc
                           or (year_diff is not None and year_diff <= 2)
                           or (runtime_diff is not None and runtime_diff <= 10)
                           or genre_overlap))
        or (people_dir and title_sim >= 0.55)
    )
    accept = (strong or medium) and s >= 0.58

    evidence = []
    if exact:
        evidence.append("title_exact")
    elif title_sim >= 0.8:
        evidence.append(f"title_sim={title_sim:.2f}")
    if dir_m_total:
        evidence.append(f"director={dir_m_total}")
    if act_m_total:
        evidence.append(f"actor={act_m_total}")
    if wr_m:
        evidence.append(f"writer={wr_m}")
    if flex_m:
        evidence.append(f"contributor={flex_m}")
    if surf_m:
        evidence.append(f"surname={surf_m}")
    if desc_m:
        evidence.append(f"desc={desc_m}")
    if runtime_diff is not None and runtime_diff <= 10:
        evidence.append(f"runtime_diff={runtime_diff}")
    if genre_overlap:
        evidence.append(f"genre={genre_overlap}")

    return {
        "tconst": tconst,
        "score": s,
        "title_sim": title_sim,
        "dir_m": dir_m_total,
        "act_m": act_m_total,
        "wr_m": wr_m,
        "flex_m": flex_m,
        "runtime_diff": runtime_diff,
        "year_diff": year_diff,
        "genre_overlap": genre_overlap,
        "strong": strong,
        "accept": accept,
        "evidence": "+".join(evidence),
        "imdb": imdb,
        "cand_people": cand_people,
        "cand_dirs": cand_dirs,
    }


def main() -> None:
    global name_map_global
    t_start = time.time()
    os.makedirs(OUT, exist_ok=True)
    movies = load_movies()
    print(f"movies: {len(movies)}", flush=True)

    print("loading IMDb title index ...", flush=True)
    with open(INDEX, "rb") as f:
        idx = pickle.load(f)
    keys, info = idx["keys"], idx["info"]
    print(f"  title keys={len(keys)} titles={len(info)}", flush=True)

    # 标题候选
    title_candidates: dict[int, set[str]] = {}
    all_title_candidates: set[str] = set()
    for i, m in enumerate(movies):
        cand: set[str] = set()
        for v in m["variants"]:
            cand.update(keys.get(v, [])[:200])
        title_candidates[i] = cand
        all_title_candidates |= cand
    print(f"  title candidates: {len(all_title_candidates)}", flush=True)

    # 人名解析
    print("resolving people names ...", flush=True)
    name_index, nconst_info, _ = resolve_names(movies)

    movie_dir_nc: list[set] = []
    movie_act_nc: list[set] = []
    movie_wr_nc: list[set] = []
    movie_flex_nc: list[set] = []
    all_people_nc: set[str] = set()
    for m in movies:
        dirs = set().union(*[pick_nconsts(n, "director", name_index, nconst_info) for n in m["directors"]]) if m["directors"] else set()
        acts = set().union(*[pick_nconsts(n, "actor", name_index, nconst_info) for n in m["actors"]]) if m["actors"] else set()
        wrs = set().union(*[pick_nconsts(n, "writer", name_index, nconst_info) for n in m["writers"]]) if m["writers"] else set()
        flex = set().union(*[pick_nconsts(n, "flex", name_index, nconst_info) for n in m["contributors"]]) if m["contributors"] else set()
        movie_dir_nc.append(dirs)
        movie_act_nc.append(acts)
        movie_wr_nc.append(wrs)
        movie_flex_nc.append(flex)
        all_people_nc |= dirs | acts | wrs | flex
    print(f"  resolved people nconsts: {len(all_people_nc)}", flush=True)

    # 提单 1：principals
    print("filtering title.principals ...", flush=True)
    filter_principals(all_people_nc | all_title_candidates)

    filmography: dict[str, list[str]] = defaultdict(list)
    cast_by_tconst: dict[str, set[str]] = defaultdict(set)
    cast_ordered: dict[str, list[tuple[int, str]]] = defaultdict(list)
    cast_lookup: dict[str, set[str]] = defaultdict(set)
    with open(TMP_PRINCIPALS, encoding="utf-8", errors="replace") as f:
        for line in f:
            parts = line.rstrip("\n").split("\t")
            if len(parts) < 4:
                continue
            tconst, ordering, nconst, category = parts[0], parts[1], parts[2], parts[3]
            if nconst in all_people_nc:
                filmography[nconst].append(tconst)
                if category in ("actor", "actress", "self"):
                    cast_lookup[tconst].add(nconst)
            if tconst in all_title_candidates:
                cast_by_tconst[tconst].add(nconst)
                cast_ordered[tconst].append((to_int(ordering) or 9999, nconst))
    print(f"  filmography rows={sum(len(v) for v in filmography.values())} "
          f"title-cast={len(cast_by_tconst)}", flush=True)

    # 预候选：标题候选 + 人物参演作品
    pre_candidates = set(all_title_candidates)
    for tconsts in filmography.values():
        pre_candidates.update(tconsts)
    print(f"  pre-candidates: {len(pre_candidates)}", flush=True)

    # 提单 2：crew（导演/编剧）
    print("filtering title.crew ...", flush=True)
    dir_writer_ids = set()
    for i in range(len(movies)):
        dir_writer_ids |= movie_dir_nc[i] | movie_wr_nc[i]
    filter_crew(pre_candidates | dir_writer_ids)

    crew: dict[str, tuple[set[str], set[str]]] = {}
    person_crew_titles: dict[str, set[str]] = defaultdict(set)
    candidate_nconsts: set[str] = set(all_people_nc)
    with open(TMP_CREW, encoding="utf-8", errors="replace") as f:
        for line in f:
            parts = line.rstrip("\n").split("\t")
            if len(parts) < 3:
                continue
            tconst, dirs_s, writers_s = parts[0], parts[1], parts[2]
            dirs = set(dirs_s.split(",")) if dirs_s and dirs_s != "\\N" else set()
            writers = set(writers_s.split(",")) if writers_s and writers_s != "\\N" else set()
            crew[tconst] = (dirs, writers)
            for n in dirs | writers:
                if n in dir_writer_ids or n in all_people_nc:
                    person_crew_titles[n].add(tconst)
            candidate_nconsts |= dirs | writers
    print(f"  crew rows={len(crew)} person-titles={len(person_crew_titles)}", flush=True)

    # 提单 3：候选 nconst 姓名
    print("filtering name.basics for candidate nconsts ...", flush=True)
    candidate_nconsts |= all_people_nc
    for tcid in all_title_candidates:
        candidate_nconsts |= cast_by_tconst.get(tcid, set())
    filter_names(candidate_nconsts)

    name_map: dict[str, str] = {}
    with open(TMP_NAMES, encoding="utf-8", errors="replace") as f:
        for line in f:
            parts = line.rstrip("\n").split("\t")
            if len(parts) >= 2:
                name_map[parts[0]] = parts[1]
    name_map.update({k: v["name"] for k, v in nconst_info.items()})
    name_map_global = name_map
    print(f"  name map: {len(name_map)}", flush=True)

    # 为每个电影构造候选集
    movie_candidates: list[set[str]] = []
    for i, m in enumerate(movies):
        cand = set(title_candidates[i])
        # 导演/编剧作品
        for n in movie_dir_nc[i] | movie_wr_nc[i]:
            cand |= person_crew_titles.get(n, set())
        # 演员交集（≥2 人）或单人作品
        act_films = [set(filmography.get(n, [])) for n in movie_act_nc[i]]
        act_films = [x for x in act_films if x]
        if len(act_films) >= 2:
            inter = set.intersection(*act_films[:3])
            cand |= inter
        elif len(act_films) == 1:
            cand |= set(list(act_films[0])[:300])
        # 未知角色贡献者：导演或演员作品
        flex_films = []
        for n in movie_flex_nc[i]:
            s = set(filmography.get(n, [])) | set(person_crew_titles.get(n, set()))
            if s:
                flex_films.append(s)
        if len(flex_films) >= 2:
            cand |= set.intersection(*flex_films[:3])
        elif len(flex_films) == 1:
            cand |= set(list(flex_films[0])[:300])
        movie_candidates.append(cand)
    print(f"  movie candidates avg={sum(len(c) for c in movie_candidates)/max(1,len(movies)):.1f}", flush=True)

    # 评分
    matched: list[dict] = []
    ambiguous: list[dict] = []
    unmatched: list[dict] = []
    candidate_variants: dict[str, set[str]] = {}
    cast_view = _cast_view(cast_by_tconst, cast_lookup)
    cast_ordered_map = cast_ordered

    for i, m in enumerate(movies):
        page_genres = {basic_clean(g) for g in m["genres"] if g}
        page_dir_names = name_norm_set(m["directors"])
        page_act_names = name_norm_set(m["actors"])
        # 仅对单词姓名启用姓氏兜底，避免普通名误配
        page_surnames = {
            surname_key(n) for n in (m["directors"] + m["actors"] + m["contributors"])
            if n and len(basic_clean(n).split()) == 1
        }
        page_surnames.discard("")

        results: list[dict] = []
        for tcid in movie_candidates[i]:
            r = score_candidate(
                m, tcid, info, crew, cast_view,
                name_map, movie_dir_nc[i], movie_act_nc[i], movie_wr_nc[i], movie_flex_nc[i],
                page_dir_names, page_act_names, page_surnames, page_genres,
                candidate_variants,
            )
            if r:
                results.append(r)

        if not results:
            unmatched.append(_base_row(m, "unmatched", "no_candidate"))
            continue

        accepted = [r for r in results if r["accept"]]
        if not accepted:
            # 标题精确命中兜底：唯一标题才接受，多个同名片名视为歧义
            exacts = _dedupe([r for r in results if r["title_sim"] >= 0.999])
            if exacts:
                exacts.sort(key=lambda x: x["score"], reverse=True)
                tids = {r["imdb"]["tconst"] for r in exacts}
                if len(tids) == 1:
                    matched.append(_match_row(m, exacts[0], None, "matched", cast_ordered_map, True))
                elif exacts[0]["score"] - exacts[1]["score"] >= 0.05:
                    matched.append(_match_row(m, exacts[0], None, "matched", cast_ordered_map, True))
                else:
                    ambiguous.append(_match_row(m, exacts[0], exacts[1], "ambiguous", cast_ordered_map, True))
            else:
                fuzzy = [r for r in results if r["score"] >= 0.45]
                if fuzzy:
                    fuzzy.sort(key=lambda x: x["score"], reverse=True)
                    unmatched.append(_base_row(m, "unmatched", "low_score", fuzzy[0]))
                else:
                    unmatched.append(_base_row(m, "unmatched", "no_evidence"))
            continue

        accepted.sort(key=lambda x: x["score"], reverse=True)
        accepted = _dedupe(accepted)
        top = accepted[0]
        # 歧义判定：前两名接近，且不是“强证据 vs 弱证据”的清晰胜出
        amb = False
        if len(accepted) >= 2:
            second = accepted[1]
            if top["score"] - second["score"] < 0.05:
                if top["strong"] and not second["strong"]:
                    amb = False
                elif top["strong"] and second["strong"]:
                    if top["title_sim"] >= 0.999 and second["title_sim"] < 0.999:
                        amb = False
                    else:
                        amb = top["imdb"]["primaryTitle"] != second["imdb"]["primaryTitle"]
                else:
                    amb = True
        if amb:
            ambiguous.append(_match_row(m, top, accepted[1], "ambiguous", cast_ordered_map))
        else:
            matched.append(_match_row(m, top, None, "matched", cast_ordered_map))

    # 输出
    base_cols = [
        "asin", "title", "media_format", "is_movie_score", "class_confidence",
        "page_directors", "page_actors", "page_runtime", "page_genres", "match_status",
    ]
    match_cols = [
        "imdb_tconst", "imdb_title", "imdb_original_title", "imdb_year",
        "imdb_type", "imdb_runtime", "imdb_genres", "imdb_directors",
        "imdb_top_cast", "match_confidence", "match_score",
        "title_sim", "director_matches", "actor_matches", "writer_matches",
        "runtime_diff", "year_diff", "evidence", "runner_up",
    ]

    with open(os.path.join(OUT, "matched.csv"), "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=base_cols + match_cols)
        w.writeheader()
        for row in sorted(matched, key=lambda x: x["asin"]):
            w.writerow(row)

    with open(os.path.join(OUT, "ambiguous.csv"), "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=base_cols + match_cols)
        w.writeheader()
        for row in sorted(ambiguous, key=lambda x: x["asin"]):
            w.writerow(row)

    with open(os.path.join(OUT, "unmatched.csv"), "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=base_cols + [
            "reason", "best_tconst", "best_title", "best_score", "best_evidence",
        ])
        w.writeheader()
        for row in sorted(unmatched, key=lambda x: x["asin"]):
            w.writerow(row)

    print("\n===== SUMMARY =====")
    print(f"movies={len(movies)} matched={len(matched)} ambiguous={len(ambiguous)} unmatched={len(unmatched)}")
    print(f"elapsed={time.time()-t_start:.0f}s")
    print("outputs: out/matched.csv out/ambiguous.csv out/unmatched.csv")


def _dedupe(cands: list[dict]) -> list[dict]:
    """同一片名+年份的重复条目（公版片常见）只保留分数最高者。"""
    best: dict[tuple[str, str], dict] = {}
    for r in cands:
        imdb = r["imdb"]
        key = (basic_clean(imdb["primaryTitle"]), str(imdb.get("startYear") or ""))
        if key not in best or r["score"] > best[key]["score"]:
            best[key] = r
    return sorted(best.values(), key=lambda x: x["score"], reverse=True)


def _cast_view(cast_by_tconst: dict[str, set[str]], cast_lookup: dict[str, set[str]]):
    """合并标题候选的完整 cast 与人物作品的 cast（按 key 惰性合并）。"""
    class _View(dict):
        def get(self, k, default=None):
            return cast_by_tconst.get(k, set()) | cast_lookup.get(k, set())
    return _View()


def _base_row(m: dict, status: str, reason: str, best: dict | None = None) -> dict:
    return {
        "asin": m["asin"], "title": m["title"], "media_format": m["media_format"],
        "is_movie_score": m["score"], "class_confidence": m["class_conf"],
        "page_directors": " | ".join(m["directors"]),
        "page_actors": " | ".join(m["actors"]),
        "page_runtime": m["runtime"] or "",
        "page_genres": " | ".join(m["genres"]),
        "match_status": status,
        "reason": reason,
        "best_tconst": best["imdb"]["tconst"] if best else "",
        "best_title": best["imdb"]["primaryTitle"] if best else "",
        "best_score": f"{best['score']:.3f}" if best else "",
        "best_evidence": best["evidence"] if best else "",
    }


def _match_row(m: dict, top: dict, second: dict | None, status: str,
               cast_ordered: dict[str, list[tuple[int, str]]],
               force_low: bool = False) -> dict:
    imdb = top["imdb"]
    tcid = top["tconst"]
    # 优先按 IMDb ordering 展示前 8 位演员
    if cast_ordered.get(tcid):
        ordered = sorted(cast_ordered[tcid])[:8]
        cast_names = [name_map_global.get(n, n) for _, n in ordered]
    else:
        cast_names = [name_map_global.get(n, n) for n in sorted(top["cand_people"])][:8]
    dir_names = [name_map_global.get(n, n) for n in sorted(top["cand_dirs"])][:5]

    row = {
        "asin": m["asin"], "title": m["title"], "media_format": m["media_format"],
        "is_movie_score": m["score"], "class_confidence": m["class_conf"],
        "page_directors": " | ".join(m["directors"]),
        "page_actors": " | ".join(m["actors"]),
        "page_runtime": m["runtime"] or "",
        "page_genres": " | ".join(m["genres"]),
        "match_status": status,
        "imdb_tconst": imdb["tconst"],
        "imdb_title": imdb["primaryTitle"],
        "imdb_original_title": imdb["originalTitle"],
        "imdb_year": "" if imdb["startYear"] in ("\\N", None) else imdb["startYear"],
        "imdb_type": imdb["titleType"],
        "imdb_runtime": "" if imdb["runtimeMinutes"] in ("\\N", None) else imdb["runtimeMinutes"],
        "imdb_genres": imdb["genres"],
        "imdb_directors": " | ".join(dir_names),
        "imdb_top_cast": " | ".join(cast_names),
        "match_confidence": "low" if force_low else (
            "high" if top["strong"] else ("medium" if top["title_sim"] >= 0.92 else "low")
        ),
        "match_score": f"{top['score']:.3f}",
        "title_sim": f"{top['title_sim']:.3f}",
        "director_matches": top["dir_m"],
        "actor_matches": top["act_m"],
        "writer_matches": top["wr_m"],
        "runtime_diff": top["runtime_diff"] if top["runtime_diff"] is not None else "",
        "year_diff": top["year_diff"] if top["year_diff"] is not None else "",
        "evidence": top["evidence"],
        "runner_up": (
            f"{second['imdb']['tconst']}:{second['imdb']['primaryTitle']}:{second['score']:.3f}"
            if second else ""
        ),
    }
    return row


if __name__ == "__main__":
    main()
