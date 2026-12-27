import pytest
from warehouse.advanced_queries import compile_query,CORE_IDS
from warehouse.package_api import Request


def test_filter_bindings_and_no_person_join_fanout():
    sql,args=compile_query('movie_filters',dict(title="' OR 1=1 --",actor_id='nm1',genre='Action',min_reviews=2))
    assert "' OR 1=1 --" not in sql
    assert args==(2,"%' OR 1=1 --%",'Action','nm1',100)
    assert 'EXISTS' in sql


@pytest.mark.parametrize('variant,table,key',[
    ('baseline','dw_a_v2.fact_review','date_key'),
    ('optimized','opt_a_v2.review_daily','date_key'),
])
def test_review_window_preserves_half_open_range(variant,table,key):
    sql,args=compile_query('review_window',dict(date_from='2011-01-01',date_to='2012-01-01'),variant)
    assert table in sql
    assert f'f.{key}>=%s' in sql and f'f.{key}<%s' in sql
    assert args==(20110101,20120101,100)


def test_invalid_and_unrelated_filters_rejected():
    with pytest.raises(ValueError):compile_query('actor_combinations',{})
    with pytest.raises(ValueError):compile_query('movie_filters',dict(year_from=2010,year_to=2000))
    with pytest.raises(ValueError):compile_query('review_window',dict(date_from='2011-02-30',date_to='2012-01-01'))
    with pytest.raises(ValueError):compile_query('series_lineage',dict(genre='Action'))
    with pytest.raises(ValueError):Request(query_id='movie_filters',params=dict(combination_size=4))


def test_combination_ids_strictly_ordered_and_core_scope_explicit():
    sql,args=compile_query('actor_combinations',dict(genre='Action',combination_size=3),'optimized')
    assert 'a.person_id<b.person_id' in sql and 'b.person_id<z.person_id' in sql
    assert len(CORE_IDS)==len(set(CORE_IDS))==8
