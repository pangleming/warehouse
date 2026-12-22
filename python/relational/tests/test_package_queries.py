import pytest

from warehouse.package_queries import execute
from warehouse.package_api import Request


class Cursor:
    description = [('movie_id',)]
    def execute(self,sql,params):
        self.sql,self.params=sql,params
    def fetchall(self):
        return [('tt001',)]


def test_queries_bind_values_instead_of_interpolating():
    c = Cursor()
    value = "' OR 1=1 --"
    assert execute(c,'movie_rating',dict(movie_id=value,limit=10))==[dict(movie_id='tt001')]
    assert value not in c.sql
    assert c.params==(value,10)


def test_required_parameter_and_limit():
    with pytest.raises(ValueError,match='genre'):
        execute(Cursor(),'movies_by_genre',{})
    with pytest.raises(ValueError):
        Request(query_id='genre_counts',params=dict(limit=1001))
    with pytest.raises(ValueError):
        Request(query_id='raw_sql',params={})
