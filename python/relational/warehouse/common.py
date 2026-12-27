import hashlib
import json
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WORKSPACE = Path(os.environ.get("WAREHOUSE_PROJECT_ROOT", ROOT.parent))
SCHEMA = "dw_a_pilot"


def sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for block in iter(lambda: handle.read(8 * 1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def write_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")
    temporary.replace(path)


def load_env():
    path = ROOT / ".env"
    if path.exists():
        for line in path.read_text(encoding="utf-8-sig").splitlines():
            if line and not line.startswith("#"):
                key, value = line.split("=", 1)
                os.environ.setdefault(key, value)


def connection_options(readonly=False):
    load_env()
    prefix = "READER" if readonly else "LOADER"
    return dict(
        host=os.getenv("PGHOST", "127.0.0.1"),
        port=int(os.getenv("PGPORT", "15433")),
        dbname=os.getenv("PGDATABASE", "postgres"),
        user=os.getenv(f"{prefix}_USER", f"a_{prefix.lower()}"),
        password=os.environ[f"{prefix}_PASSWORD"],
        connect_timeout=10,
    )


def connect(readonly=False):
    import psycopg2
    connection = psycopg2.connect(**connection_options(readonly))
    connection.set_session(readonly=readonly)
    return connection
