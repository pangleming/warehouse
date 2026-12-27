"""逐条验收：把 catalog 里的 55 条查询按三端原生参数各跑一遍。

用法：
    cd python/app && /opt/miniconda3/bin/python3 verify_queries.py            # 全量
    cd python/app && /opt/miniconda3/bin/python3 verify_queries.py T01 M08    # 只跑指定编号

结果同时打印到终端并写入 artifacts/query-verify.json，作为「查询落地清单」的实测证据。
三端服务必须先在 8001 / 8002 / 8003 端口起来。
"""

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parent))

import catalog
import engine_remote as engines

only = sys.argv[1:] if len(sys.argv) > 1 else None
records = []
out = ROOT / 'artifacts' / 'query-verify.json'
out.parent.mkdir(parents=True, exist_ok=True)

for spec in catalog.QUERIES:
    if only and spec["id"] not in only:
        continue
    params = {p["name"]: p["default"] for p in spec["params"] if p.get("default") is not None}
    record = {"id": spec["id"], "title": spec["title"], "params": params, "engines": {}}
    for engine, mapping in spec["engines"].items():
        if not mapping:
            record["engines"][engine] = {"status": "unsupported"}
            continue
        native = engines.build_params(mapping.get("params", {}), params, engine,
                                      declared={p["name"] for p in spec["params"]})
        result = engines.call(engine, mapping["query"], native)
        result["native_query"] = mapping["query"]
        result["native_params"] = native
        record["engines"][engine] = result
    records.append(record)
    partial=out.with_suffix('.json.partial')
    partial.write_text(json.dumps(records,ensure_ascii=False,indent=1),encoding='utf-8')
    partial.replace(out)

    line = [record["id"]]
    for engine in ("A", "B", "C"):
        r = record["engines"].get(engine) or {}
        if r.get("status") == "unsupported":
            line.append(f"{engine}:---")
        elif r.get("status") == "ok":
            line.append(f"{engine}:ok({r['row_count']},{r['wall_ms']:.0f}ms)")
        else:
            line.append(f"{engine}:ERR {str(r.get('reason'))[:80]}")
    print(" | ".join(line), flush=True)

out = ROOT / "artifacts" / "query-verify.json"
out.parent.mkdir(parents=True, exist_ok=True)
out.write_text(json.dumps(records, ensure_ascii=False, indent=1), encoding="utf-8")
print(f"\n写入 {out}")
