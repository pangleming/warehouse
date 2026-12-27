"""三端远端适配器：openGauss(A) / Spark(B) / Neo4j(C)。

应用层不计算任何数据，只负责：
  1. 探测三端是否在线；
  2. 把统一参数翻译成各端原生参数并发出请求；
  3. 把三端风格迥异的响应体归一化成同一结构，交给前端对比展示。

三端响应风格差异（这也是需要适配的原因）：
  A  POST /query  {"query_id","params","variant"} -> 完整契约体（含 timing/semantics）
  B  POST /query  {"query_id","params"}           -> 由 B 端补的 HTTP 壳返回（未启动则不可用）
  C  GET  /query/<name>?k=v                       -> {"engine","query","elapsed_ms","row_count","rows"}
"""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request

# 各端服务地址，可用环境变量覆盖
ENGINES = {
    "A": {"name": "openGauss", "base": "http://127.0.0.1:8001", "style": "post",
          "max_limit": 1000, "timeout": 60, "label": "A · openGauss 关系型"},
    "B": {"name": "Spark", "base": "http://127.0.0.1:8002", "style": "post",
          "max_limit": 1000, "timeout": 300, "label": "B · Spark 分布式"},
    "C": {"name": "Neo4j", "base": "http://127.0.0.1:8003", "style": "get",
          "max_limit": 500, "timeout": 60, "label": "C · Neo4j 图数据库"},
}

# 健康探测结果缓存，避免每次查询都打一遍 /health
_HEALTH_TTL = 8.0
_health_cache: dict[str, tuple[float, dict]] = {}


def _request(url: str, data: bytes | None = None, timeout: float = 5.0, headers: dict | None = None):
    """发一个请求并返回 (状态码, JSON)。网络异常统一抛 OSError 的子类。"""
    req = urllib.request.Request(url, data=data, method="POST" if data is not None else "GET")
    req.add_header("Accept", "application/json")
    if data is not None:
        req.add_header("Content-Type", "application/json")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = resp.read().decode("utf-8", errors="replace")
        return resp.status, (json.loads(body) if body.strip() else {})


def health(engine: str, force: bool = False) -> dict:
    """探测某端是否可用。返回 {online, latency_ms, detail}。"""
    now = time.time()
    if not force and engine in _health_cache:
        ts, value = _health_cache[engine]
        if now - ts < _HEALTH_TTL:
            return value

    cfg = ENGINES[engine]
    started = time.perf_counter()
    try:
        status, payload = _request(cfg["base"] + "/health", timeout=3.0)
        elapsed = round((time.perf_counter() - started) * 1000, 1)
        ok = status == 200
        detail = payload.get("engine") if isinstance(payload, dict) else None
        value = {"engine": engine, "online": ok, "latency_ms": elapsed,
                 "detail": detail or "", "label": cfg["label"]}
    except urllib.error.HTTPError as exc:
        value = {"engine": engine, "online": False, "latency_ms": None,
                 "detail": f"HTTP {exc.code}", "label": cfg["label"]}
    except Exception as exc:  # 连接拒绝、超时、DNS 等
        value = {"engine": engine, "online": False, "latency_ms": None,
                 "detail": f"{type(exc).__name__}: {exc}", "label": cfg["label"]}
    _health_cache[engine] = (now, value)
    return value


def health_all(force: bool = False) -> dict:
    return {e: health(e, force=force) for e in ENGINES}


# ---------------------------------------------------------------------------
# 参数翻译
# ---------------------------------------------------------------------------

def build_params(mapping: dict, unified: dict, engine: str, declared: set | None = None) -> dict:
    """把统一参数翻译成某端原生参数。

    mapping 的 value 若命中该查询声明的参数名（declared），则取统一参数里的值；
    否则当作字面量（如 True / 2100）。判定依据是「是否声明过」，而不是「本次是否传了值」，
    否则用户把可选参数留空时，参数名会被误当成字面量传下去。

    空字符串与 None 一律剔除，避免触发各端参数校验（A 端 extra='forbid' + min_length=1）。
    """
    declared = declared or set(unified)
    native: dict = {}
    for native_name, spec in mapping.items():
        if isinstance(spec, str) and spec in declared:
            value = unified.get(spec)
        else:
            value = spec
        if value is None or value == "":
            continue
        native[native_name] = value

    if "limit" in unified and unified["limit"]:
        native["limit"] = min(int(unified["limit"]), ENGINES[engine]["max_limit"])
    return native


# ---------------------------------------------------------------------------
# 三端调用
# ---------------------------------------------------------------------------

def _call_a(query_name: str, params: dict, variant: str = "baseline") -> dict:
    if query_name in ('movie_filters','actor_collaborations','director_actor_collaborations',
                      'actor_combinations','review_window','genre_top_movies','reviews_without_movie','classification_scope'):
        variant=os.environ.get('A_VARIANT','optimized')
    body = json.dumps({"query_id": query_name, "params": params, "variant": variant}).encode()
    _, payload = _request(ENGINES["A"]["base"] + "/query", data=body,
                               timeout=ENGINES["A"]["timeout"])
    rows = payload.get("rows") or []
    timing = payload.get("timing") or {}
    return {
        "rows": rows,
        "row_count": payload.get("returned_rows", len(rows)),
        "engine_ms": timing.get("execute_fetch_ms"),
        "service_ms": timing.get("service_ms"),
        "query": query_name,
        "variant": payload.get("variant", variant),
        "semantics": payload.get("semantics") or {},
        "truncated": payload.get("possibly_truncated", False),
    }


def _call_b(query_name: str, params: dict) -> dict:
    # 默认走 optimize.py 构建的预聚合表；设 B_VARIANT=baseline 可回退到现场计算路径
    variant = os.environ.get("B_VARIANT", "optimized")
    body = json.dumps({"query_id": query_name, "params": params, "variant": variant}).encode()
    _, payload = _request(ENGINES["B"]["base"] + "/query", data=body,
                               timeout=ENGINES["B"]["timeout"])
    rows = payload.get("rows") or []
    return {
        "rows": rows,
        "row_count": payload.get("returned_rows", payload.get("row_count", len(rows))),
        "engine_ms": payload.get("elapsed_ms") or (payload.get("timing") or {}).get("execute_fetch_ms"),
        "service_ms": (payload.get("timing") or {}).get("service_ms"),
        "query": query_name,
        "variant": payload.get("variant", "baseline"),
        "semantics": payload.get("semantics") or {},
        "truncated": payload.get("possibly_truncated", False),
    }


def _call_c(query_name: str, params: dict) -> dict:
    query = urllib.parse.urlencode({k: v for k, v in params.items()}, doseq=False)
    url = f"{ENGINES['C']['base']}/query/{urllib.parse.quote(query_name)}"
    if query:
        url += "?" + query
    _, payload = _request(url, timeout=ENGINES["C"]["timeout"])
    rows = payload.get("rows") or []
    return {
        "rows": rows,
        "row_count": payload.get("row_count", len(rows)),
        "engine_ms": payload.get("elapsed_ms"),
        "service_ms": None,
        "query": query_name,
        "variant": payload.get("variant","baseline"),
        "semantics": {},
        "truncated": False,
    }


_CALLERS = {"A": _call_a, "B": _call_b, "C": _call_c}


def call(engine: str, query_name: str, params: dict) -> dict:
    """调用某一端并归一化结果；失败时返回带 reason 的错误结构，不抛异常给上层。"""
    started = time.perf_counter()
    try:
        result = _CALLERS[engine](query_name, params)
        result["status"] = "ok"
        result["wall_ms"] = round((time.perf_counter() - started) * 1000, 1)
        return result
    except urllib.error.HTTPError as exc:
        detail = ""
        try:
            detail = exc.read().decode("utf-8", errors="replace")[:400]
        except Exception:
            pass
        return {"status": "error", "reason": f"HTTP {exc.code} {detail}".strip(),
                "rows": [], "row_count": 0, "wall_ms": round((time.perf_counter() - started) * 1000, 1)}
    except Exception as exc:
        return {"status": "error", "reason": f"{type(exc).__name__}: {exc}",
                "rows": [], "row_count": 0, "wall_ms": round((time.perf_counter() - started) * 1000, 1)}
