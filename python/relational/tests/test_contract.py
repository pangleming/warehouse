import importlib.util
from pathlib import Path
from types import SimpleNamespace
import pytest
from fastapi.testclient import TestClient
from psycopg2.pool import PoolError

from warehouse.contract import contract,catalog,row_schema
from warehouse.package_queries import REGISTRY
from warehouse.advanced_queries import NAMES
from warehouse.package_api import app
from warehouse.api import run


def checker():
    spec=importlib.util.spec_from_file_location('backend_checker',Path(__file__).resolve().parents[1]/'integration/check_backend.py')
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module);return module


def test_catalog_and_variable_response_shapes():
    assert set(catalog())==set(REGISTRY)|set(NAMES)
    assert catalog()['review_window']['required_parameters']==['date_from','date_to']
    assert 'actor_3' in row_schema('actor_combinations',dict(combination_size=3))['required']
    assert 'actor_3' not in row_schema('actor_combinations',dict(combination_size=2))['required']
    assert set(row_schema('review_window',dict(time_grain='weekday'))['required'])=={'iso_weekday','logical_review_count','score_count','score_sum'}


def test_error_envelope_without_database():
    client=TestClient(app,raise_server_exceptions=False)
    response=client.post('/query',json=dict(query_id='raw_sql'))
    assert response.status_code==422
    data=response.json()
    assert data['error']['code']=='INVALID_REQUEST'
    assert data['error']['request_id']==response.headers['X-Request-ID']
    assert response.headers['X-Contract-Version']=='1.0.0'
    assert client.get('/contract').json()['contract_version']=='1.0.0'
    assert client.get('/not-a-route').json()['error']['code']=='NOT_FOUND'


def test_numeric_boolean_null_and_order_comparison():
    module=checker()
    assert module.equal([{'a':1.123456789}],[{'a':1.123456788}])
    assert not module.equal(True,1)
    assert not module.equal(None,0)
    assert not module.equal([1,2],[2,1])
    with pytest.raises(AssertionError):module.schema_row({'score_count':True},{'required':['score_count'],'properties':{'score_count':{'type':'integer'}}})


def test_busy_pool_is_reported_as_503(monkeypatch):
    def busy():raise PoolError('connection pool exhausted')
    monkeypatch.setattr(app.state,'pool',SimpleNamespace(getconn=busy),raising=False)
    from fastapi import HTTPException
    with pytest.raises(HTTPException) as caught:run(lambda cursor:None)
    assert caught.value.status_code==503
