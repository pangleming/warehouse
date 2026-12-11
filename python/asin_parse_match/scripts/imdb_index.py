"""构建 IMDb 标题索引（供分类器的标题存在性校验与第 3 步匹配复用）。

只保留影视类 titleType：movie / tvMovie / video。
产物：
- out/imdb_title_index.pkl   {'keys': {规范标题: [tconst...]}, 'info': {tconst: {...}}}
- out/imdb_title_keys.txt.gz 每行一个规范标题（分类器轻量加载）

说明：IMDb 数据未提供 title.ratings / title.akas，因此只能利用
primaryTitle + originalTitle 做标题匹配，再用导演/演员/编剧交叉验证。
"""

from __future__ import annotations

import gzip
import os
import pickle
import sys
import time
from collections import defaultdict

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import title_variants  # noqa: E402

_HERE = os.path.dirname(os.path.abspath(__file__))            # .../scripts
_PYTHON_DIR = os.path.dirname(os.path.dirname(_HERE))         # python/
if _PYTHON_DIR not in sys.path:
    sys.path.insert(0, _PYTHON_DIR)
from pipeline.config import OUT, RAW  # noqa: E402

DATA = RAW
BASICS = os.path.join(DATA, "title.basics.tsv.gz")

KEEP_TYPES = {"movie", "tvMovie", "video"}


def main() -> None:
    import argparse

    ap = argparse.ArgumentParser(description="构建 IMDb 标题索引")
    ap.add_argument("--force", action="store_true", help="强制重建（默认索引已存在则跳过）")
    args = ap.parse_args()

    os.makedirs(OUT, exist_ok=True)
    index_path = os.path.join(OUT, "imdb_title_index.pkl")
    types_path = os.path.join(OUT, "imdb_title_key_types.pkl")
    if os.path.exists(index_path) and os.path.exists(types_path) and not args.force:
        print(f"索引已存在，跳过重建：{index_path}")
        print("如需重建请加 --force")
        return

    keys: dict[str, list[str]] = defaultdict(list)
    info: dict[str, dict] = {}
    movie_keys: set[str] = set()
    video_keys: set[str] = set()
    n_rows = n_keep = 0
    t0 = time.time()

    with gzip.open(BASICS, "rt", encoding="utf-8", errors="replace") as f:
        header = f.readline()
        for line in f:
            n_rows += 1
            parts = line.rstrip("\n").split("\t")
            if len(parts) < 9:
                continue
            tconst, title_type, primary, original, is_adult, start, end, runtime, genres = parts[:9]
            if title_type not in KEEP_TYPES:
                continue
            n_keep += 1
            info[tconst] = {
                "tconst": tconst,
                "titleType": title_type,
                "primaryTitle": primary,
                "originalTitle": original,
                "startYear": start,
                "endYear": end,
                "runtimeMinutes": runtime,
                "genres": genres,
            }
            seen: set[str] = set()
            for key in title_variants(primary) | title_variants(original):
                if key in seen:
                    continue
                seen.add(key)
                keys[key].append(tconst)
                if title_type in {"movie", "tvMovie"}:
                    movie_keys.add(key)
                else:
                    video_keys.add(key)
            if n_rows % 2_000_000 == 0:
                print(f"  rows={n_rows} kept={n_keep} keys={len(keys)} "
                      f"elapsed={time.time()-t0:.0f}s", flush=True)

    print(f"scanned rows={n_rows} kept={n_keep} unique_keys={len(keys)} "
          f"elapsed={time.time()-t0:.0f}s")

    with open(os.path.join(OUT, "imdb_title_index.pkl"), "wb") as f:
        pickle.dump({"keys": dict(keys), "info": info}, f, protocol=5)

    with open(os.path.join(OUT, "imdb_title_key_types.pkl"), "wb") as f:
        pickle.dump({"movie": movie_keys, "video": video_keys}, f, protocol=5)

    with gzip.open(os.path.join(OUT, "imdb_title_keys.txt.gz"), "wt", encoding="utf-8") as f:
        for k in keys:
            f.write(k + "\n")

    print("done:", os.path.join(OUT, "imdb_title_index.pkl"))


if __name__ == "__main__":
    main()
