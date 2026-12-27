"""Run an existing service with the image's Spark Python and isolated dependencies."""
from pathlib import Path
import glob
import os
import runpy
import sys

sys.path[:0]=['/opt/warehouse-deps','/app/python','/opt/spark/python']
sys.path[:0]=glob.glob('/opt/spark/python/lib/py4j-*.zip')
os.environ.setdefault('PYSPARK_PYTHON',sys.executable)
os.environ.setdefault('PYSPARK_DRIVER_PYTHON',sys.executable)
target=Path(sys.argv[1])
sys.path.insert(0,str(target.parent))
sys.argv=sys.argv[1:]
runpy.run_path(str(target),run_name='__main__')
