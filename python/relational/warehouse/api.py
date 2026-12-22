import json
import time
from contextlib import asynccontextmanager
from typing import Literal

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, ConfigDict, Field
from psycopg2.pool import ThreadedConnectionPool
from psycopg2.pool import PoolError
import psycopg2

from .common import SCHEMA, connection_options
from .queries import REGISTRY, fetch


@asynccontextmanager
async def lifespan(app):
    # Connection factory loads .env; reader has SELECT only.
    pool = ThreadedConnectionPool(1,5,**connection_options(readonly=True))
    app.state.pool = pool
    try:
        yield
    finally:
        pool.closeall()


app = FastAPI(title="A — openGauss pilot",version="0.1.0",lifespan=lifespan)


class Parameters(BaseModel):
    model_config = ConfigDict(extra="forbid")
    movie_id: str = Field(min_length=1,max_length=80)


class Request(BaseModel):
    model_config = ConfigDict(extra="forbid")
    query_id: Literal["movie_versions","movie_rating"]
    params: Parameters


def run(operation):
    connection = None
    try:
        connection = app.state.pool.getconn()
        connection.set_session(readonly=True)
        with connection:
            with connection.cursor() as cursor:
                cursor.execute("SET LOCAL statement_timeout=15000")
                return operation(cursor)
    except HTTPException:
        raise
    except PoolError:
        raise HTTPException(503,'Query connection pool is busy') from None
    except psycopg2.Error as error:
        import logging
        logging.exception('Database operation failed')
        if error.pgcode=='57014':
            raise HTTPException(504,'Query execution timed out') from None
        raise HTTPException(503,'Database request failed; see local service logs') from None
    except Exception:
        import logging
        logging.exception("Database request failed")
        raise HTTPException(503,"Database request failed; see local service logs") from None
    finally:
        if connection is not None:
            app.state.pool.putconn(connection)


def metadata(cursor):
    cursor.execute(f"SELECT metadata_json FROM {SCHEMA}.dataset WHERE singleton=1")
    row = cursor.fetchone()
    if not row:
        raise HTTPException(503,"Pilot dataset not loaded")
    return json.loads(row[0])


@app.get("/health")
def health():
    return run(lambda c: {"status":"ok","engine":"opengauss","scope":metadata(c)["scope"]})


@app.get("/metadata")
def get_metadata():
    return run(metadata)


@app.get("/queries")
def queries():
    return {"query_ids":list(REGISTRY),"required_parameter":"movie_id","scope":"pilot_3_movies"}


@app.post("/query")
def query(request: Request):
    started = time.perf_counter()
    def operation(cursor):
        info = metadata(cursor)
        mid = request.params.movie_id
        cursor.execute(f"SELECT 1 FROM {SCHEMA}.dim_movie WHERE movie_id=%s",(mid,))
        if cursor.fetchone() is None:
            raise HTTPException(404,"Movie not in loaded pilot dataset")
        before = time.perf_counter()
        data = fetch(cursor,REGISTRY[request.query_id],(mid,))
        elapsed = (time.perf_counter()-before)*1000
        return dict(engine="opengauss",dataset_version=info["dataset_version"],scope=info["scope"],
                    query_id=request.query_id,rows=data,returned_rows=len(data),
                    timing={"execute_fetch_ms":round(elapsed,3)})
    result = run(operation)
    result["timing"]["service_ms"] = round((time.perf_counter()-started)*1000,3)
    return result
