"""Serve the Web gateway with this checkout's measured evidence."""
import os
from pathlib import Path
import runpy
import sys

ROOT = Path(__file__).resolve().parents[1]
reports = ROOT / "artifacts/performance-20261227"
os.environ.setdefault("BENCHMARK_B_DIR", str(reports / "spark-benchmarks"))
os.environ.setdefault("GRAPH_EVIDENCE_DIR", str(reports))
sys.path.insert(0, str(ROOT / "python"))
runpy.run_module("app.server", run_name="__main__")
