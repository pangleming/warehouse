"""Web 应用后端：只做三端调用的编排与前端静态资源托管，不做任何本地数据计算。

启动：
    cd python && python3 -m app.server            # 默认 http://127.0.0.1:8088
    PORT=9000 python3 -m app.server

环境变量：
    PORT            应用端口，默认 8088
    ENGINE_A/B/C    三端基地址覆盖，例如 ENGINE_A=http://10.0.0.2:8001
"""

from __future__ import annotations

import json
import math
import os
import sys
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

_HERE = Path(__file__).resolve().parent
_ROOT = _HERE.parent.parent                      # 项目根目录 数据存管final/
if str(_HERE.parent) not in sys.path:            # 让 `from app import ...` 可用
    sys.path.insert(0, str(_HERE.parent))

from app import catalog as catalog_mod           # noqa: E402
from app import engine_remote as engines         # noqa: E402

WEB_DIR = _HERE / "web"
MANIFEST = Path(os.environ.get("WAREHOUSE_DIR", _ROOT / "data/full/warehouse")) / "_manifest.json"
VERIFY = _ROOT / "artifacts" / "query-verify.json"      # 55 条查询三端实测记录

# 三端已经产出的基准证据文件（仅用于展示，不参与查询计算）
EVIDENCE = {
    "A": [(_ROOT / "python/relational/output/benchmark.json", "openGauss 基准报告")],
    "B": [(Path(os.environ.get("BENCHMARK_B_DIR", _ROOT / "python/spark/benchmark_results")).parent / "paired-benchmarks/spark-paired-summary.json", "Spark 优化前后成对实验"),
          (Path(os.environ.get("BENCHMARK_B_DIR", _ROOT / "python/spark/benchmark_results")).parent / "p4-spark-build.json", "Spark 存储与统计构建报告")],
    "C": [(Path(os.environ.get("GRAPH_EVIDENCE_DIR", _ROOT / "python/graph_c/evidence")) / "paired-benchmarks/neo4j-paired-summary.json", "Neo4j 优化前后成对实验"),
          (Path(os.environ.get("GRAPH_EVIDENCE_DIR", _ROOT / "python/graph_c/evidence")) / "query-repair-graph.json", "Neo4j 数据与统计校验报告")],
}


# ---------------------------------------------------------------------------
# JSON 清洗：numpy / NaN / Infinity 都不能直接进 JSON
# ---------------------------------------------------------------------------

def clean(value):
    """递归清洗成可 JSON 序列化的结构。"""
    if isinstance(value, dict):
        return {str(k): clean(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [clean(v) for v in value]
    if isinstance(value, bool):
        return value
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            return None
        return value
    if value is None or isinstance(value, (str, int)):
        return value
    if hasattr(value, "item"):                   # numpy 标量
        return clean(value.item())
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


# ---------------------------------------------------------------------------
# 业务接口
# ---------------------------------------------------------------------------

def api_meta() -> dict:
    """目录 + 三端健康状态 + 数仓行数概览。"""
    manifest = {}
    if MANIFEST.exists():
        try:
            data = json.loads(MANIFEST.read_text(encoding="utf-8"))
            manifest = {
                "dataset_version": data.get("dataset_version"),
                "delta_fingerprint": data.get("delta_fingerprint"),
                "generated_at": data.get("generated_at"),
                "params": data.get("params", {}),
                "tables": {k: v.get("rows") for k, v in (data.get("tables") or {}).items()},
            }
        except Exception as exc:
            manifest = {"error": f"{type(exc).__name__}: {exc}"}

    return {
        "catalog": catalog_mod.public_catalog(),
        "engines": engines.health_all(),
        "warehouse": manifest,
    }


def api_query(payload: dict) -> tuple[int, dict]:
    """执行一次统一查询，返回三端各自的结果。"""
    qid = (payload or {}).get("query_id", "")
    catalog = catalog_mod.by_id()
    if qid not in catalog:
        return 404, {"error": f"未知查询 {qid}"}

    spec = catalog[qid]
    raw_params = payload.get("params") or {}

    # 参数规整：按目录声明做类型转换，忽略未声明的参数
    params = {}
    for p in spec["params"]:
        name = p["name"]
        value = raw_params.get(name, p.get("default"))
        if value is None or value == "":
            if p.get("required"):
                return 400, {"error": f"参数 {name} 为必填项"}
            continue
        try:
            if p["type"] == "int":
                value = int(value)
            elif p["type"] == "float":
                value = float(value)
            else:
                value = str(value)
        except (TypeError, ValueError):
            return 400, {"error": f"参数 {name} 类型应为 {p['type']}"}
        params[name] = value

    wanted = payload.get("engines") or list(engines.ENGINES)
    results = {}
    for engine in engines.ENGINES:
        mapping = spec["engines"].get(engine)
        if engine not in wanted:
            results[engine] = {"status": "skipped", "reason": "本次未请求该引擎"}
            continue
        if not mapping:
            results[engine] = {"status": "unsupported", "reason": "该端没有语义等价的查询"}
            continue
        state = engines.health(engine)
        if not state["online"]:
            results[engine] = {"status": "offline", "reason": f"服务未启动（{state['detail']}）"}
            continue
        native = engines.build_params(mapping.get("params", {}), params, engine,
                                      declared={p["name"] for p in spec["params"]})
        result = engines.call(engine, mapping["query"], native)
        result["native_query"] = mapping["query"]
        result["native_params"] = native
        results[engine] = result

    ok_any = any(r.get("status") == "ok" for r in results.values())
    return 200, {
        "query_id": qid,
        "title": spec["title"],
        "params": params,
        "note": spec.get("note", ""),
        "results": results,
        "any_success": ok_any,
        "comparable": spec.get("comparable",False),
    }


def api_performance() -> dict:
    """三种存储模型的执行时间（数值 + 图表数据源）：读 55 条验收记录。"""
    if not VERIFY.exists():
        return {"error": "尚未生成 artifacts/query-verify.json"}
    try:
        raw = json.loads(VERIFY.read_text(encoding="utf-8"))
    except Exception as exc:
        return {"error": f"{type(exc).__name__}: {exc}"}

    items, samples = [], {}
    for row in raw:
        entry = {"id": row.get("id"), "title": row.get("title"), "engines": {}, "comparable": catalog_mod.by_id().get(row.get("id"),{}).get("comparable",False)}
        for key in ("A", "B", "C"):
            res = (row.get("engines") or {}).get(key) or {}
            ok = res.get("status") == "ok"
            ms = res.get("wall_ms")
            entry["engines"][key] = {
                "status": res.get("status") or "unknown",
                "ms": round(float(ms), 1) if ok and ms is not None else None,
                "rows": res.get("row_count") if ok else None,
            }
            if entry["engines"][key]["ms"] is not None:
                samples.setdefault(key, []).append(entry["engines"][key]["ms"])
        items.append(entry)

    summary = {}
    for key, values in samples.items():
        values.sort()
        mid = values[len(values) // 2] if len(values) % 2 else \
            (values[len(values) // 2 - 1] + values[len(values) // 2]) / 2
        summary[key] = {"ok": len(values), "min": values[0],
                        "median": round(mid, 1), "max": values[-1]}

    return {
        "source": "artifacts/query-verify.json",
        "generated_at": datetime.fromtimestamp(VERIFY.stat().st_mtime).strftime("%Y-%m-%d %H:%M"),
        "summary": summary,
        "queries": items,
    }


def evidence_path(path: Path) -> str:
    """Display paths outside the source tree without treating them as invalid."""
    try:
        return Path(os.path.relpath(path, _ROOT)).as_posix()
    except ValueError:
        return path.name


def api_evidence() -> dict:
    """汇总三端已落盘的基准/证据文件，供前端性能对比页展示。"""
    out = {}
    for engine, items in EVIDENCE.items():
        entries = []
        for path, title in items:
            entry = {"title": title, "path": evidence_path(path)}
            try:
                entry["data"] = clean(json.loads(path.read_text(encoding="utf-8")))
            except FileNotFoundError:
                entry["missing"] = True
            except (OSError, ValueError) as exc:
                entry["error"] = f"{type(exc).__name__}: {exc}"
            entries.append(entry)
        out[engine] = entries
    if VERIFY.is_file():
        try:
            measured = json.loads(VERIFY.read_text(encoding="utf-8"))
            for engine in out:
                rows = []
                for query in measured:
                    result = (query.get("engines") or {}).get(engine, {})
                    rows.append({"查询": query.get("id"), "名称": query.get("title"),
                                 "状态": result.get("status", "unknown"),
                                 "耗时_ms": result.get("wall_ms") if result.get("status") == "ok" else None,
                                 "返回行数": result.get("row_count") if result.get("status") == "ok" else None})
                out[engine].append({"title": "当前数据集查询实测", "path": evidence_path(VERIFY),
                                    "data": {"metric": "client wall milliseconds", "rows": rows}})
        except (OSError, ValueError) as exc:
            for engine in out:
                out[engine].append({"title": "当前数据集查询实测", "path": evidence_path(VERIFY),
                                    "error": f"{type(exc).__name__}: {exc}"})
    return out


# ---------------------------------------------------------------------------
# HTTP 处理
# ---------------------------------------------------------------------------

STATIC_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".svg": "image/svg+xml",
    ".json": "application/json; charset=utf-8",
}


class Handler(BaseHTTPRequestHandler):
    server_version = "MovieApp/1.0"

    def log_message(self, fmt, *args):          # 精简日志，只保留错误
        if args and str(args[1]).startswith(("4", "5")):
            sys.stderr.write("[%s] %s\n" % (self.log_date_time_string(), fmt % args))

    # ---------- 输出助手 ----------
    def send_json(self, status: int, content):
        body = json.dumps(clean(content), ensure_ascii=False, allow_nan=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def send_file(self, path: Path):
        if not path.exists() or not path.is_file():
            return self.send_json(404, {"error": "not found"})
        body = path.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", STATIC_TYPES.get(path.suffix, "application/octet-stream"))
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    # ---------- 路由 ----------
    def do_GET(self):
        url = urlsplit(self.path)
        path = url.path
        try:
            if path == "/api/meta":
                return self.send_json(200, api_meta())
            if path == "/api/engines":
                return self.send_json(200, engines.health_all(force=True))
            if path == "/api/evidence":
                return self.send_json(200, api_evidence())
            if path == "/api/performance":
                return self.send_json(200, api_performance())
            if path == "/api/query":
                query = {k: v[0] for k, v in parse_qs(url.query).items() if v}
                qid = query.pop("query_id", "")
                return self._run_query({"query_id": qid, "params": query})
            if path in ("/", "/index.html"):
                return self.send_file(WEB_DIR / "index.html")
            if path.startswith("/static/"):
                target = (WEB_DIR / path[len("/static/"):]).resolve()
                if WEB_DIR.resolve() not in target.parents:
                    return self.send_json(403, {"error": "forbidden"})
                return self.send_file(target)
            return self.send_json(404, {"error": "未知路径"})
        except Exception as exc:
            return self.send_json(500, {"error": f"{type(exc).__name__}: {exc}"})

    def do_POST(self):
        url = urlsplit(self.path)
        if url.path != "/api/query":
            return self.send_json(404, {"error": "未知路径"})
        try:
            length = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(length) or b"{}")
        except Exception as exc:
            return self.send_json(400, {"error": f"请求体不是合法 JSON: {exc}"})
        try:
            return self._run_query(body)
        except Exception as exc:
            return self.send_json(500, {"error": f"{type(exc).__name__}: {exc}"})

    def _run_query(self, payload: dict):
        status, content = api_query(payload)
        return self.send_json(status, content)


def main():
    port = int(os.getenv("PORT", "8088"))
    for engine, cfg in engines.ENGINES.items():
        env = os.getenv(f"ENGINE_{engine}")
        if env:
            cfg["base"] = env.rstrip("/")

    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    states = engines.health_all(force=True)
    print(f"电影数据仓库应用已启动: http://127.0.0.1:{port}", flush=True)
    for engine, state in states.items():
        flag = "在线" if state["online"] else "离线"
        print(f"  {engines.ENGINES[engine]['label']:<22} {flag}  {state['detail']}", flush=True)
    print("按 Ctrl+C 停止", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n已停止", flush=True)
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
