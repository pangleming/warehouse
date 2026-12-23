"""B 端 HTTP 外壳：把 spark/queries.py 与 spark/lineage.py 暴露成 HTTP 服务。

端口 8002。与其他两端一致的三件事：/health 探活、/queries 列目录、POST /query 取数。

    python spark/server.py            # baseline
    SPARK_PORT=8002 python spark/server.py

请求体：{"query_id": "movies_by_year", "params": {"year": 2001}, "variant": "baseline"}
响应体：{"engine":"spark","query_id":...,"rows":[...],"row_count":N,"elapsed_ms":...,"timing":{...}}

Spark 懒启动：第一个查询进来才建会话（JVM 启动十几秒），/health 不触发启动，避免探活超时。
"""

import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import lineage
import queries
from common import get_spark

LOCK = threading.Lock()


class Engine:
    """持有唯一的 SparkSession，并记录已注册过哪些表组合。"""

    def __init__(self):
        self.spark = None
        self.prepared = set()

    def session(self, variant):
        """按 variant 准备表（raw 常驻，optimized 按需追加），返回 spark。"""
        if self.spark is None:
            self.spark = get_spark("movies-api")
        if variant not in self.prepared:
            if variant == "optimized":
                # 复用 baseline 的 UDF 注册，再追加 optimize.py 产出的表
                queries.setup(self.spark, "optimized")
            else:
                queries.setup(self.spark, "baseline")
            lineage.setup(self.spark)
            self.prepared.add(variant)
        return self.spark

    def reset(self):
        """丢弃当前会话：本地模式 executor 心跳中断后会话已不可用，只能重建。"""
        spark, self.spark = self.spark, None
        self.prepared = set()
        if spark is not None:
            try:
                spark.stop()
            except Exception:
                pass


ENGINE = Engine()


def _clean(params):
    return {k: v for k, v in (params or {}).items() if v is not None and v != ""}


def _is_dead_session(error):
    """判断是否为本地模式 Spark 会话已死的错误（executor 心跳中断 / RPC 断开）。"""
    text = f"{type(error).__name__}: {error}"
    return any(sign in text for sign in
               ("Connection refused", "heartbeats to driver", "RpcEndpointNotFoundException",
                "SparkException: Job aborted", "Lost task"))


def run_query(query_id, params, variant):
    """执行一个查询，返回统一的响应体；未知查询抛 ValueError。"""
    params = _clean(params)
    is_lineage = query_id in lineage.LINEAGE
    if not is_lineage and query_id not in queries.QUERIES:
        raise KeyError(query_id)
    if is_lineage:
        variant = "baseline"

    def execute():
        with LOCK:  # Spark 会话同一时刻只跑一个作业，避免多线程互相干扰
            spark = ENGINE.session(variant)
            started = time.perf_counter()
            if is_lineage:
                result = lineage.run(spark, query_id, **params)
                elapsed = (time.perf_counter() - started) * 1000
            else:
                result = queries.run(spark, query_id, mode=variant, **params)
                elapsed = result["ms"]
        return result, elapsed

    try:
        result, elapsed = execute()
    except Exception as error:
        if not _is_dead_session(error):
            raise
        # 会话已死：重建会话后重试一次，避免演示中途直接 503
        sys.stderr.write(f"[spark-api] session lost ({error}), rebuilding\n")
        with LOCK:
            ENGINE.reset()
        result, elapsed = execute()

    body = {
        "engine": "spark",
        "query_id": query_id,
        "variant": variant,
        "rows": result["rows"],
        "row_count": len(result["rows"]),
        "elapsed_ms": round(elapsed, 3),
        "timing": {"execute_fetch_ms": round(result["ms"], 3),
                   "service_ms": round(elapsed, 3)},
    }
    if "skipped" in result:
        body["skipped"] = result["skipped"]
        body["note"] = result["skipped"]
    return body


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def send_json(self, status, content):
        body = json.dumps(content, ensure_ascii=False, allow_nan=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt, *args):
        sys.stderr.write("[spark-api] " + (fmt % args) + "\n")

    def do_GET(self):
        path = self.path.split("?", 1)[0]
        if path == "/health":
            return self.send_json(200, {"status": "ok", "engine": "spark",
                                        "started": ENGINE.spark is not None,
                                        "prepared": sorted(ENGINE.prepared)})
        if path == "/queries":
            listing = {}
            for name, spec in queries.QUERIES.items():
                used = [k for k in queries.DEFAULTS if f":{k}" in spec["sql"]]
                listing[name] = {"category": spec["category"], "params": used}
            for name, spec in lineage.LINEAGE.items():
                used = [k for k in lineage.DEFAULTS if f":{k}" in spec["sql"]]
                listing[name] = {"category": "lineage", "params": used}
            return self.send_json(200, {"engine": "spark", "queries": listing})
        if path == "/":
            return self.send_json(200, {"engine": "spark",
                                        "endpoints": ["GET /health", "GET /queries", "POST /query"]})
        return self.send_json(404, {"error": "Unknown endpoint. See /queries"})

    def do_POST(self):
        if self.path.split("?", 1)[0] != "/query":
            return self.send_json(404, {"error": "Unknown endpoint. Use POST /query"})
        length = int(self.headers.get("Content-Length") or 0)
        try:
            payload = json.loads(self.rfile.read(length) or b"{}")
        except json.JSONDecodeError:
            return self.send_json(400, {"error": "Body must be JSON"})
        query_id = payload.get("query_id")
        if not isinstance(query_id, str) or not query_id:
            return self.send_json(400, {"error": "query_id is required"})
        variant = payload.get("variant") or "baseline"
        if variant not in ("baseline", "optimized"):
            return self.send_json(400, {"error": "variant must be baseline or optimized"})
        params = payload.get("params") or {}
        if not isinstance(params, dict):
            return self.send_json(400, {"error": "params must be an object"})
        try:
            return self.send_json(200, run_query(query_id, params, variant))
        except KeyError:
            return self.send_json(404, {"error": f"Unknown query_id: {query_id}"})
        except (TypeError, ValueError) as error:
            return self.send_json(400, {"error": f"{type(error).__name__}: {error}"})
        except Exception as error:  # Spark 作业失败、缺失表等
            self.log_message("query failed: %s: %s", type(error).__name__, error)
            return self.send_json(503, {"error": f"{type(error).__name__}: {error}"})


if __name__ == "__main__":
    port = int(os.getenv("SPARK_PORT", "8002"))
    with ThreadingHTTPServer(("127.0.0.1", port), Handler) as server:
        print(f"Spark API at http://127.0.0.1:{server.server_port}", flush=True)
        server.serve_forever()
