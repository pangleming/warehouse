"""集中路径配置：所有流水线阶段统一从这里取路径。

可用环境变量覆盖，便于换机器/换目录而不改代码：
- DATA_DIR        数据根目录            （默认 <项目根>/data）
- RAW_HTML_DIR    原始网页目录          （默认 <DATA_DIR>/raw_htmls）
- OUT_DIR         中间产物目录          （默认 <DATA_DIR>/full/out）
- WAREHOUSE_DIR   parquet 仓库目录      （默认 <DATA_DIR>/full/warehouse）
"""

from __future__ import annotations

import os

_HERE = os.path.dirname(os.path.abspath(__file__))     # python/pipeline
PYTHON_DIR = os.path.dirname(_HERE)                    # python
ROOT = os.path.dirname(PYTHON_DIR)                     # 项目根

# 数据根目录与各子目录
DATA = os.environ.get("DATA_DIR") or os.path.join(ROOT, "data")
RAW = os.path.join(DATA, "raw")                                    # IMDb TSV + 原始评论
RAW_HTML = os.environ.get("RAW_HTML_DIR") or os.path.join(DATA, "raw_htmls")
OUT = os.environ.get("OUT_DIR") or os.path.join(DATA, "full", "out")
WAREHOUSE = os.environ.get("WAREHOUSE_DIR") or os.path.join(DATA, "full", "warehouse")

# 兼容旧命名
RAW_DIR = RAW_HTML


def ensure_dirs() -> None:
    """确保输出目录存在（输入目录不存在时报错更清晰）。"""
    os.makedirs(OUT, exist_ok=True)
    os.makedirs(WAREHOUSE, exist_ok=True)
