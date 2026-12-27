"""Versioned, engine-neutral interface definitions; A is the reference implementation."""
VERSION='1.0.0'
EXAMPLES={
 'movie_versions':{'movie_id':'tt0438488'},'movie_rating':{'movie_id':'tt0438488'},
 'movies_by_year':{},'movies_by_genre':{'genre':'Action'},
 'person_movies':{'person_id':'nm0000001'},'genre_counts':{},'review_time_counts':{},
 'movie_search':{'title':'Harry Potter'},'movie_lineage':{'movie_id':'tt0438488'},
 'movie_filters':{'genre':'Action','min_reviews':1,'min_score':3},
 'actor_collaborations':{'genre':'Action','min_works':3},
 'director_actor_collaborations':{'genre':'Action','min_works':3},
 'actor_combinations':{'genre':'Action','combination_size':3,'min_reviews':1},
 'review_window':{'date_from':'2011-01-01','date_to':'2012-01-01','time_grain':'month'},
 'classification_scope':{},'series_lineage':{}}
# Compact field descriptors: ? allows null; s=string, i=integer, n=number, b=boolean.
FIELDS={
 'movie_versions':'product_id:s page_title:s? edition_format:s? release_date_raw:s? metadata_missing:b match_basis:s? match_confidence:s? supports_bundle:b?',
 'movie_rating':'movie_id:s canonical_title:s is_movie_eligible:b logical_review_count:i score_count:i score_sum:n average_score:n?',
 'movies_by_year':'release_year:i? movie_count:i',
 'movies_by_genre':'movie_id:s canonical_title:s release_year:i?',
 'person_movies':'movie_id:s canonical_title:s role:s signing_order:n?',
 'genre_counts':'genre:s movie_count:i',
 'review_time_counts':'year:i month:i logical_review_count:i',
 'movie_search':'movie_id:s canonical_title:s release_year:i? title_type:s is_movie_eligible:b',
 'movie_lineage':'field_name:s chosen_value:s? reason:s? chosen_assertion_id:s? source_record_id:s? extract_rule:s? source_uri:s? snapshot_hash:s? raw_locator:s? lineage_status:s',
 'movie_filters':'movie_id:s canonical_title:s release_year:i? logical_review_count:i score_count:i score_sum:n average_score:n? positive_score_review_count:i',
 'actor_collaborations':'person_1:s person_2:s movie_count:i',
 'director_actor_collaborations':'person_1:s person_2:s movie_count:i',
 'actor_combinations':'actor_1:s actor_2:s movie_count:i review_count:i',
 'review_window':'logical_review_count:i score_count:i score_sum:n',
 'classification_scope':'mapping_scope:s logical_review_count:i',
 'series_lineage':'movie_id:s canonical_title:s release_year:i? asin_versions:i claimed_source_ids:i registered_source_records:i registered_urls:i registered_snapshot_hashes:i'}
ORDER={
 'movie_versions':'product_id ASC','movie_rating':'single movie',
 'movies_by_year':'release_year ASC NULLS LAST','movies_by_genre':'movie_id ASC',
 'person_movies':'movie_id ASC, role ASC','genre_counts':'movie_count DESC, genre ASC',
 'review_time_counts':'year ASC, month ASC','movie_search':'movie_id ASC',
 'movie_lineage':'field_name ASC, selection_id ASC (selection_id is internal tie-breaker)',
 'movie_filters':'logical_review_count DESC, movie_id ASC',
 'actor_collaborations':'movie_count DESC, person_1 ASC, person_2 ASC',
 'director_actor_collaborations':'movie_count DESC, person_1 ASC, person_2 ASC',
 'actor_combinations':'review_count DESC, actor_1 ASC, actor_2 ASC, actor_3 ASC when present',
 'review_window':'grouping keys ASC','classification_scope':'mapping_scope ASC',
 'series_lineage':'release_year ASC, movie_id ASC'}
DEFAULTS={'actor_collaborations':{'min_works':2},'director_actor_collaborations':{'min_works':2},
          'actor_combinations':{'combination_size':2,'min_reviews':1},'review_window':{'time_grain':'month'}}


def row_schema(qid,params=None):
    params=params or {}
    fields=FIELDS[qid]
    if qid=='actor_combinations' and params.get('combination_size',2)==3:
        fields+=' actor_3:s'
    if qid=='review_window':
        fields+=' '+{'year':'year:i','month':'year:i month:i','quarter':'year:i quarter:i','weekday':'iso_weekday:i'}[params.get('time_grain','month')]
    types={'s':'string','i':'integer','n':'number','b':'boolean'}
    props={}
    for pair in fields.split():
        name,kind=pair.split(':')
        props[name]={'type':[types[kind[0]],'null'] if kind.endswith('?') else types[kind]}
    return {'type':'object','properties':props,'required':list(props),'additionalProperties':False}


def catalog():
    from .package_queries import REGISTRY
    from .advanced_queries import NAMES,ALLOWED
    result={}
    for qid in EXAMPLES:
        advanced=qid in NAMES
        required=[] if advanced or REGISTRY[qid][0]=='none' else [REGISTRY[qid][0]]
        if qid=='actor_combinations':required=['genre']
        if qid=='review_window':required=['date_from','date_to']
        allowed=sorted(ALLOWED[qid]) if advanced else required.copy()
        entry=dict(required_parameter=REGISTRY[qid][0] if not advanced else 'none',
             required_parameters=required,parameters=allowed,maximum_rows=1000,
             defaults=dict(limit=100,**DEFAULTS.get(qid,{})),
             variants=['baseline','optimized'] if advanced else ['baseline'],
             ordering=ORDER[qid],example_params=dict(EXAMPLES[qid],limit=5))
        if qid=='actor_combinations':
            entry['row_schema_by_combination_size']={str(k):row_schema(qid,{'combination_size':k}) for k in (2,3)}
        elif qid=='review_window':
            entry['row_schema_by_time_grain']={g:row_schema(qid,{'time_grain':g}) for g in ('year','month','quarter','weekday')}
        else:entry['row_schema']=row_schema(qid)
        result[qid]=entry
    # The unified Web catalogue also uses the additional registered native queries.
    for qid in sorted((set(REGISTRY)|set(NAMES))-set(result)):
        advanced=qid in NAMES
        required=[] if advanced or REGISTRY[qid][0]=='none' else [REGISTRY[qid][0]]
        parameters=sorted(ALLOWED[qid]) if advanced else required.copy()
        optimized=advanced or qid in ('genre_top_movies','reviews_without_movie')
        result[qid]=dict(required_parameters=required,parameters=parameters,maximum_rows=1000,
            defaults=dict(limit=100),variants=['baseline','optimized'] if optimized else ['baseline'],
            row_schema={'type':'object','additionalProperties':True})
    return result


def contract():
    from .package_api import Params
    return dict(contract_version=VERSION,status='A reference; pending B/C agreement',
      parameter_schema=Params.model_json_schema(),
      engines={'A':'opengauss','B':'spark','C':'neo4j'},ports={'A':8001,'B':8002,'C':8003},
      required_endpoints=['GET /health','GET /metadata','GET /queries','GET /contract','POST /query'],
      queries=catalog(),numeric_tolerance=dict(relative=1e-9,absolute=1e-6),
      rules=dict(snapshot='dataset_version AND fingerprint must match before result/time comparisons',
                 null='JSON null differs from 0, empty string and missing field',
                 limit='1..1000; returned_rows is NOT total_count; possibly_truncated is conservative',
                 date='UTC review date; [date_from,date_to); no fabricated release month/day',
                 movie="title_type=movie; unique non-bundle product mapping for review attribution",
                 score='valid score in [1,5]; weighted average = score_sum/score_count; zero denominator -> null',
                 positive='score>=4 proxy; not text sentiment',
                 engine_unavailable='Mark unavailable; do not fill in zero times or mock successful rows',
                 unsupported='501 with error.code=NOT_IMPLEMENTED; no silent fallback'),
      success_required=['contract_version','request_id','engine','dataset_version','fingerprint','scope','query_id',
                        'variant','rows','returned_rows','limit','possibly_truncated','timing'],
      error_shape=dict(detail='compatible FastAPI detail',error=dict(code='INVALID_REQUEST|NOT_FOUND|CONFLICT|NOT_IMPLEMENTED|UNAVAILABLE|TIMEOUT|INTERNAL_ERROR',
                     message='public message',request_id='UUID')),
      timing=dict(execute_fetch_ms='actual backend execute and collect/fetch all returned rows; no lazy Spark plan timing',
                  service_ms='service handler including connection acquisition and metadata; excludes JSON serialization/network',
                  cross_engine='same input, logical query and result limit; record client roundtrip separately'))


def success_schema():
    props={name:{'type':'string'} for name in ('contract_version','request_id','engine','dataset_version','fingerprint','scope','query_id','variant')}
    props.update(rows={'type':'array','items':{'type':'object'}},returned_rows={'type':'integer','minimum':0},
                 limit={'type':'integer','minimum':1,'maximum':1000},possibly_truncated={'type':'boolean'},
                 semantics={'type':'object'},timing={'type':'object','required':['execute_fetch_ms','service_ms'],
                    'properties':{k:{'type':'number','minimum':0} for k in ('execute_fetch_ms','service_ms')}})
    return {'type':'object','required':[k for k in props if k!='semantics'],'properties':props}
