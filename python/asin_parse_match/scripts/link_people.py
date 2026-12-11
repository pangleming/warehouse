#!/usr/bin/env python3
"""人员主数据构建：把 IMDb 数据集投影到 matched.csv 的 tconst 上。

思路（权威且无歧义）：
- matched.csv 给出我们关心的电影 tconst 集合；
- 对这些 tconst，从 IMDb 取 title.crew（导演/编剧）、title.principals（全部署名人员）、
  name.basics（人员档案），原样并入人员主数据；
- 人员主键 person_key = IMDb nconst，天然唯一，不做任何基于姓名的猜测、合并或消歧；
- 人物关系边以 tconst 为电影主键，不携带 asin（asin 属于商品维度，见 matched.csv）。

输入（均在 data/full/out/）：
- matched.csv                  已匹配电影：asin <-> imdb_tconst
- _crew_filtered.tsv           tconst, 导演(nconst,逗号分隔), 编剧(nconst,逗号分隔)
- _principals_filtered.tsv     tconst, ordering, nconst, category, job, characters
- _names_filtered.tsv          nconst, 主名, 出生年, 去世年, 职业, 代表作

输出（均在 data/full/out/）：
- persons.csv                  人员主表（一人一行，person_key = nconst）
- person_roles.csv             人-片-角色 边表（主键 person_key + tconst + role）
"""

from __future__ import annotations

import csv
import os
import re
import sys
from collections import defaultdict

_HERE = os.path.dirname(os.path.abspath(__file__))                 # .../scripts
_PYTHON_DIR = os.path.dirname(os.path.dirname(_HERE))              # python/
if _PYTHON_DIR not in sys.path:
    sys.path.insert(0, _PYTHON_DIR)
from pipeline.config import OUT  # noqa: E402

MATCHED = os.path.join(OUT, "matched.csv")
CREW = os.path.join(OUT, "_crew_filtered.tsv")
PRINCIPALS = os.path.join(OUT, "_principals_filtered.tsv")
NAMES = os.path.join(OUT, "_names_filtered.tsv")


# ---------------------------------------------------------------------------
# 工具
# ---------------------------------------------------------------------------

def to_int(v) -> int | None:
    """把 TSV 里的整数/空值安全转成 int，'\\N' 与空串返回 None。"""
    try:
        if v in (None, "", "\\N"):
            return None
        return int(v)
    except (TypeError, ValueError):
        return None


def clean_characters(raw: str) -> str:
    """清理 principals 的角色名字段，如 '["Dr. No"]' -> 'Dr. No'。"""
    if not raw or raw == "\\N":
        return ""
    s = raw.strip().strip("[]").replace('"', "").replace("'", "")
    s = re.sub(r"\s+", " ", s).strip()
    return "" if s == "\\N" else s


# ---------------------------------------------------------------------------
# 读取输入
# ---------------------------------------------------------------------------

def load_matched_tconsts() -> set[str]:
    """从 matched.csv 读出所有已匹配电影的 tconst（本项目关心的电影范围）。"""
    tconsts: set[str] = set()
    with open(MATCHED, encoding="utf-8-sig") as f:
        for row in csv.DictReader(f):
            tcid = (row.get("imdb_tconst") or "").strip()
            if tcid:
                tconsts.add(tcid)
    return tconsts


def load_crew(tconst_set: set[str]) -> dict[str, dict[str, list[str]]]:
    """读取过滤后的 title.crew，返回 tconst -> {directors: [...], writers: [...]}。"""
    crew: dict[str, dict[str, list[str]]] = {}
    with open(CREW, encoding="utf-8", errors="replace") as f:
        for line in f:
            parts = line.rstrip("\n").split("\t")
            if len(parts) < 2:
                continue
            tcid = parts[0]
            if tcid not in tconst_set:
                continue
            directors = [x for x in (parts[1] or "").split(",") if x and x != "\\N"]
            writers = [x for x in (parts[2] if len(parts) > 2 else "").split(",")
                       if x and x != "\\N"]
            crew[tcid] = {"directors": directors, "writers": writers}
    return crew


def load_principals(tconst_set: set[str]) -> dict[str, list[dict]]:
    """读取过滤后的 title.principals，保留全部类别（actor/actress/producer/...）。"""
    rows_by_title: dict[str, list[dict]] = defaultdict(list)
    with open(PRINCIPALS, encoding="utf-8", errors="replace") as f:
        for line in f:
            parts = line.rstrip("\n").split("\t")
            if len(parts) < 4:
                continue
            tcid = parts[0]
            if tcid not in tconst_set:
                continue
            rows_by_title[tcid].append({
                "ordering": to_int(parts[1]),
                "nconst": parts[2],
                "category": parts[3],
                "job": "" if len(parts) <= 4 or parts[4] == "\\N" else parts[4],
                "character": clean_characters(parts[5] if len(parts) > 5 else ""),
            })
    return rows_by_title


def load_names(nconst_set: set[str]) -> dict[str, dict]:
    """读取过滤后的 name.basics，仅保留需要的人。"""
    names: dict[str, dict] = {}
    with open(NAMES, encoding="utf-8", errors="replace") as f:
        for line in f:
            parts = line.rstrip("\n").split("\t")
            if len(parts) < 5:
                continue
            nconst = parts[0]
            if nconst not in nconst_set:
                continue
            names[nconst] = {
                "name": parts[1],
                "birth": "" if parts[2] == "\\N" else parts[2],
                "death": "" if parts[3] == "\\N" else parts[3],
                "prof": "" if parts[4] == "\\N" else parts[4],
            }
    return names


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------

def main() -> None:
    print("loading matched.csv ...", flush=True)
    tconst_set = load_matched_tconsts()
    print(f"  matched movies (tconst): {len(tconst_set)}", flush=True)

    print("loading crew ...", flush=True)
    crew = load_crew(tconst_set)
    print(f"  crew rows: {len(crew)}", flush=True)

    print("loading principals ...", flush=True)
    principals = load_principals(tconst_set)
    print(f"  titles with principals: {len(principals)}", flush=True)

    # 收集所有需要的 nconst：导演 + 编剧 + 全部 principals 人员
    needed: set[str] = set()
    for c in crew.values():
        needed.update(c["directors"])
        needed.update(c["writers"])
    for rows in principals.values():
        needed.update(r["nconst"] for r in rows)
    print(f"  distinct nconst: {len(needed)}", flush=True)

    print("loading names ...", flush=True)
    names = load_names(needed)
    missing = len(needed) - len(names)
    print(f"  names found: {len(names)}  (missing profile: {missing})", flush=True)

    # ---- 人员实体：nconst -> 聚合信息 ----
    persons: dict[str, dict] = {}

    def get_person(nconst: str) -> dict:
        """按 nconst 取（或创建）人员实体；nconst 即唯一主键。"""
        p = persons.get(nconst)
        if p is None:
            meta = names.get(nconst, {})
            p = {
                "person_key": nconst,
                "imdb_nconst": nconst,
                "primary_name": meta.get("name", ""),
                "birth_year": meta.get("birth", ""),
                "death_year": meta.get("death", ""),
                "professions": meta.get("prof", ""),
                "titles": set(),        # 参与的全部影片
                "dir_titles": set(),
                "writer_titles": set(),
                "cast_titles": set(),   # actor/actress
                "other_titles": set(),  # 制片/摄影/配乐/选角等非导演编剧演员岗位
                "profile_found": nconst in names,
            }
            persons[nconst] = p
        return p

    # ---- 角色边 ----
    # 键 (person_key, tconst, role)：同一人在同一片的同一角色只留一条
    edges: dict[tuple[str, str, str], dict] = {}

    def add_edge(nconst: str, tcid: str, role: str,
                 ordering: int | None, character: str, source: str) -> None:
        key = (nconst, tcid, role)
        if key in edges:
            return
        edges[key] = {
            "person_key": nconst,
            "imdb_tconst": tcid,
            "role": role,
            "ordering": "" if ordering is None else ordering,
            "character": character,
            "role_source": source,
        }

    # ---- 遍历 matched 的每部片，把 IMDb 侧的人员全部落库 ----
    for tcid in tconst_set:
        crew_row = crew.get(tcid, {"directors": [], "writers": []})

        # 导演 / 编剧：来自 title.crew（权威）
        for nconst in crew_row["directors"]:
            p = get_person(nconst)
            p["titles"].add(tcid)
            p["dir_titles"].add(tcid)
            add_edge(nconst, tcid, "director", None, "", "imdb_crew")

        for nconst in crew_row["writers"]:
            p = get_person(nconst)
            p["titles"].add(tcid)
            p["writer_titles"].add(tcid)
            add_edge(nconst, tcid, "writer", None, "", "imdb_crew")

        # 其他署名人员：来自 title.principals，role 原样取 category
        for row in principals.get(tcid, []):
            nconst = row["nconst"]
            if not nconst:
                continue
            p = get_person(nconst)
            p["titles"].add(tcid)
            if row["category"] in ("actor", "actress"):
                p["cast_titles"].add(tcid)
            elif row["category"] not in ("director", "writer"):
                p["other_titles"].add(tcid)
            add_edge(nconst, tcid, row["category"], row["ordering"],
                     row["character"], "imdb_principals")

    # ---- 输出 persons.csv ----
    persons_path = os.path.join(OUT, "persons.csv")
    with open(persons_path, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=[
            "person_key", "imdb_nconst", "primary_name",
            "birth_year", "death_year", "professions",
            "n_titles", "n_director", "n_writer", "n_cast", "n_other",
        ])
        w.writeheader()
        for p in sorted(persons.values(),
                        key=lambda x: (-len(x["titles"]), x["person_key"])):
            w.writerow({
                "person_key": p["person_key"],
                "imdb_nconst": p["imdb_nconst"],
                "primary_name": p["primary_name"],
                "birth_year": p["birth_year"],
                "death_year": p["death_year"],
                "professions": p["professions"],
                "n_titles": len(p["titles"]),
                "n_director": len(p["dir_titles"]),
                "n_writer": len(p["writer_titles"]),
                "n_cast": len(p["cast_titles"]),
                "n_other": len(p["other_titles"]),
            })
    print(f"\nwrote {persons_path}")

    # ---- 输出 person_roles.csv ----
    roles_path = os.path.join(OUT, "person_roles.csv")
    with open(roles_path, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=[
            "person_key", "imdb_tconst", "role",
            "ordering", "character", "role_source",
        ])
        w.writeheader()
        for e in sorted(edges.values(),
                        key=lambda x: (x["person_key"], x["imdb_tconst"], x["role"])):
            w.writerow(e)
    print(f"wrote {roles_path}")

    # ---- 汇总 ----
    role_counts: dict[str, int] = defaultdict(int)
    for e in edges.values():
        role_counts[e["role"]] += 1
    print("\n===== SUMMARY =====")
    print(f"persons={len(persons)}")
    print(f"persons_with_profile={sum(1 for p in persons.values() if p['profile_found'])}")
    print(f"persons_director={sum(1 for p in persons.values() if p['dir_titles'])}")
    print(f"persons_writer={sum(1 for p in persons.values() if p['writer_titles'])}")
    print(f"persons_cast={sum(1 for p in persons.values() if p['cast_titles'])}")
    print(f"role_edges={len(edges)}")
    print("role distribution:")
    for role, n in sorted(role_counts.items(), key=lambda x: -x[1]):
        print(f"  {role}: {n}")


if __name__ == "__main__":
    main()
