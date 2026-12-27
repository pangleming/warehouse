"""Use the shared API transport with the new snapshot model and registered queries."""
import json
import time
from typing import Literal

from fastapi import HTTPException,Request as HttpRequest
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException
from uuid import uuid4
from pydantic import BaseModel,ConfigDict,Field,field_validator

from .api import app,run
from .package_queries import REGISTRY,execute
from .advanced_queries import NAMES,ALLOWED,compile_query
from .queries import fetch
from .common import ROOT
from fastapi.responses import FileResponse,HTMLResponse
from .contract import VERSION,catalog,contract,success_schema

# Retain docs/lifespan/connection pool, replace the four application routes.
app.router.routes[:] = [r for r in app.router.routes if r.path not in ('/health','/metadata','/queries','/query')]
app.title = 'A — openGauss warehouse'
app.version = '1.0.0'


@app.middleware('http')
async def request_identity(request:HttpRequest,call_next):
    request.state.request_id=str(uuid4())
    response=await call_next(request)
    response.headers['X-Request-ID']=request.state.request_id
    response.headers['X-Contract-Version']=VERSION
    return response


def failure(request,status,detail):
    codes={404:'NOT_FOUND',409:'CONFLICT',422:'INVALID_REQUEST',501:'NOT_IMPLEMENTED',503:'UNAVAILABLE',504:'TIMEOUT'}
    request_id=getattr(request.state,'request_id',str(uuid4()))
    response=JSONResponse(status_code=status,content=dict(detail=detail,error=dict(
        code=codes.get(status,'INTERNAL_ERROR'),message=detail if isinstance(detail,str) else 'Request validation failed',
        request_id=request_id)))
    response.headers['X-Request-ID']=request_id
    response.headers['X-Contract-Version']=VERSION
    return response


@app.exception_handler(Exception)
async def unexpected_error(request,error):
    import logging
    logging.exception('Unhandled service error')
    return failure(request,500,'Internal server error; see local service logs')


@app.exception_handler(StarletteHTTPException)
async def http_error(request,error):return failure(request,error.status_code,error.detail)


@app.exception_handler(RequestValidationError)
async def validation_error(request,error):
    detail=[dict(loc=list(e['loc']),msg=e['msg'],type=e['type']) for e in error.errors()]
    return failure(request,422,detail)


class Params(BaseModel):
    model_config = ConfigDict(extra='forbid')
    movie_id: str | None = Field(default=None,min_length=1,max_length=100)
    person_id: str | None = Field(default=None,min_length=1,max_length=100)
    genre: str | None = Field(default=None,min_length=1,max_length=100)
    title: str | None = Field(default=None,min_length=1,max_length=200)
    limit: int = Field(default=100,ge=1,le=1000)
    actor_id: str | None = Field(default=None,min_length=1,max_length=100)
    actor_2_id: str | None = Field(default=None,min_length=1,max_length=100)
    director_id: str | None = Field(default=None,min_length=1,max_length=100)
    review_id: str | None = Field(default=None,min_length=1,max_length=100)
    year: int | None = Field(default=None,ge=1800,le=2200)
    year_from: int | None = Field(default=None,ge=1800,le=2200)
    year_to: int | None = Field(default=None,ge=1800,le=2200)
    min_score: float | None = Field(default=None,ge=1,le=5)
    min_reviews: int | None = Field(default=None,ge=0)
    min_works: int | None = Field(default=None,ge=1)
    combination_size: Literal[2,3] | None = None
    has_positive_score: bool | None = None
    date_from: str | None = Field(default=None,pattern=r'^\d{4}-\d{2}-\d{2}$')
    date_to: str | None = Field(default=None,pattern=r'^\d{4}-\d{2}-\d{2}$')
    time_grain: Literal['year','month','quarter','weekday'] | None = None
    prefix: str | None = Field(default=None,min_length=1,max_length=120)


class Request(BaseModel):
    model_config = ConfigDict(extra='forbid')
    query_id: str = Field(min_length=1,max_length=80)
    params: Params = Field(default_factory=Params)
    variant: Literal['baseline','optimized'] = 'baseline'

    @field_validator('query_id')
    @classmethod
    def known_query(cls,value):
        if value not in REGISTRY and value not in NAMES:
            raise ValueError('Unknown query_id')
        return value


def metadata(c):
    c.execute('SELECT metadata_json FROM dw_a_v2.dataset WHERE singleton=1')
    row = c.fetchone()
    if not row:
        raise HTTPException(503,'Snapshot not loaded')
    return dict(json.loads(row[0]),contract_version=VERSION,engine='opengauss')


@app.get('/health')
def health():
    return run(lambda c:dict(status='ok',engine='opengauss',contract_version=VERSION,dataset_version=metadata(c)['dataset_version']))


@app.get('/metadata')
def get_metadata():
    return run(metadata)


@app.get('/queries')
def queries():
    return catalog()


@app.get('/contract')
def get_contract():return contract()


@app.post('/query',responses={200:{'description':'Business rows; per-query field schema is in GET /contract',
                                'content':{'application/json':{'schema':success_schema()}}}})
def query(request:Request,http_request:HttpRequest):
    started = time.perf_counter()
    def operation(c):
        info = metadata(c)
        params = request.params.model_dump(exclude_none=True)
        advanced=request.query_id in NAMES
        if request.query_id not in REGISTRY and not advanced:
            raise HTTPException(422,'Unknown query_id')
        if not advanced and request.variant!='baseline' and request.query_id not in ('genre_top_movies','reviews_without_movie'):
            raise HTTPException(422,'This query supports baseline only; use movie_filters for optimized ratings')
        required = REGISTRY[request.query_id][0] if not advanced else 'none'
        if required!='none' and not params.get(required):
            raise HTTPException(422,f'{required} is required')
        extra = [k for k,v in params.items() if k not in (required,'limit') and v is not None]
        if extra and not advanced:
            raise HTTPException(422,f'Unsupported filters for this query: {extra}')
        if required=='movie_id':
            c.execute('SELECT 1 FROM dw_a_v2.dim_movie WHERE movie_id=%s',(params['movie_id'],))
            if c.fetchone() is None:
                raise HTTPException(404,'Movie not in this snapshot')
        before = time.perf_counter()
        try:
            if advanced:
                sql,args=compile_query(request.query_id,params,request.variant)
                rows=fetch(c,sql,args)
            else:
                rows = execute(c,request.query_id,params,request.variant)
        except ValueError as error:
            raise HTTPException(422,str(error)) from None
        elapsed = (time.perf_counter()-before)*1000
        return dict(contract_version=VERSION,request_id=http_request.state.request_id,
            engine='opengauss',dataset_version=info['dataset_version'],fingerprint=info['fingerprint'],
            scope=info['scope'],query_id=request.query_id,rows=rows,returned_rows=len(rows),
            variant=request.variant,
            semantics={'positive_score':'score>=4 proxy, not text sentiment',
                       'series_scope':'explicit eight core candidates; human review pending',
                       'review_date':'UTC; date_to exclusive'} if advanced else {},
            limit=params['limit'],possibly_truncated=len(rows)==params['limit'],
            timing=dict(execute_fetch_ms=round(elapsed,3)))
    result = run(operation)
    result['timing']['service_ms'] = round((time.perf_counter()-started)*1000,3)
    return result


@app.get('/benchmark')
def get_benchmark():
    path=ROOT/'output/benchmark.json'
    if not path.exists():raise HTTPException(404,'Benchmark not generated')
    report=json.loads(path.read_text(encoding='utf-8'))
    def checked(c):
        if metadata(c)['fingerprint']!=report['dataset']['fingerprint']:
            raise HTTPException(409,'Benchmark belongs to a different snapshot')
        return report
    return run(checked)


@app.get('/benchmark/chart')
def benchmark_chart():
    path=ROOT/'output/benchmark.png'
    if not path.exists():raise HTTPException(404,'Chart not generated')
    return FileResponse(path,media_type='image/png')


@app.get('/performance',response_class=HTMLResponse)
def performance():
    return (ROOT/'web/performance.html').read_text(encoding='utf-8')
