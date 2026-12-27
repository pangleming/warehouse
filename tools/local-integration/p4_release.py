"""Shared locations and atomic state for the reviewed baseline + P4 release."""
from pathlib import Path
import hashlib,json
from datetime import datetime

ROOT=Path(__file__).resolve().parents[2]
BASE=ROOT/'outputs/integration/baseline-20261226'
DELTA=ROOT/'outputs/integration/p4-incremental-20261227/warehouse-delta/package'
REL=ROOT/'outputs/integration/p4-release-20261227'
CODE=REL/'code/python'
DATA=REL/'data'
WAREHOUSE=DATA/'full/warehouse'
RUNTIME=REL/'runtime'
VERSION='baseline-plus-p4-20261227'


def now():return datetime.now().astimezone().isoformat()


def sha(path):
    with Path(path).open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()


def save(path,doc):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    tmp=path.with_suffix(path.suffix+'.partial')
    tmp.write_text(json.dumps(doc,ensure_ascii=False,indent=2,default=str),encoding='utf-8');tmp.replace(path)


def phase(name,state='running',**detail):
    save(REL/f'{name}-status.json',dict(status=state,updated_at=now(),**detail))
    print(now(),name,state,detail,flush=True)


def identity():return json.loads((DELTA/'replay-identity.json').read_text(encoding='utf-8'))
