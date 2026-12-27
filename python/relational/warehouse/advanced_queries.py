"""Same result definitions for baseline and optimized implementations."""
from datetime import date

RATING_BASE="""SELECT m.movie_id,COUNT(f.logical_review_id) AS logical_review_count,
 COUNT(CASE WHEN f.score_valid THEN 1 END) AS score_count,
 COALESCE(SUM(CASE WHEN f.score_valid THEN f.score END),0) AS score_sum,
 AVG(CASE WHEN f.score_valid THEN f.score END) AS average_score,
 COUNT(CASE WHEN f.score_valid AND f.score>=4 THEN 1 END) AS positive_score_review_count
 FROM dw_a_v2.dim_movie m LEFT JOIN dw_a_v2.fact_review f ON f.movie_id=m.movie_id GROUP BY m.movie_id"""
CREDIT_BASE="""SELECT DISTINCT b.movie_id,b.person_id,
 CASE WHEN b.role IN ('actor','actress') THEN 'actor' ELSE 'director' END AS credit_role
 FROM dw_a_v2.bridge_movie_person b JOIN dw_a_v2.dim_movie m ON m.movie_id=b.movie_id
 WHERE m.is_movie_eligible AND b.role IN ('actor','actress','director')"""
NAMES=('movie_filters','actor_collaborations','director_actor_collaborations',
       'actor_combinations','review_window','classification_scope','series_lineage',
       'series_versions','director_genre_movies','pair_movies','director_actor_movies')
ALLOWED={
 'movie_filters':{'title','genre','actor_id','director_id','year_from','year_to','min_score','min_reviews','has_positive_score'},
 'actor_collaborations':{'genre','min_works'},
 'director_actor_collaborations':{'genre','min_works'},
 'actor_combinations':{'genre','combination_size','min_reviews'},
 'review_window':{'date_from','date_to','time_grain'},
 'classification_scope':set(),'series_lineage':set(),'series_versions':{'prefix'},
 'director_genre_movies':{'director_id','genre'},
 'pair_movies':{'actor_id','actor_2_id'},
 'director_actor_movies':{'director_id','actor_id'}}
CORE_IDS=('tt0241527','tt0295297','tt0304141','tt0330373','tt0373889','tt0417741','tt0926084','tt1201607')


def validate(qid,p):
    unknown={k for k,v in p.items() if v is not None}-ALLOWED[qid]-{'limit'}
    if unknown:
        raise ValueError('Unsupported parameters: '+','.join(sorted(unknown)))
    if p.get('year_from') is not None and p.get('year_to') is not None and p['year_from']>p['year_to']:
        raise ValueError('year_from must not exceed year_to')
    if qid=='actor_combinations' and not p.get('genre'):
        raise ValueError('genre is required')
    for qid_,keys in (('pair_movies',('actor_id','actor_2_id')),
                      ('director_actor_movies',('director_id','actor_id')),
                      ('director_genre_movies',('director_id','genre'))):
        if qid==qid_:
            for key in keys:
                if not p.get(key):
                    raise ValueError(f'{key} is required')
    if qid=='review_window':
        if not p.get('date_from') or not p.get('date_to'):
            raise ValueError('date_from and date_to are required')
        if date.fromisoformat(p['date_from'])>=date.fromisoformat(p['date_to']):
            raise ValueError('Use a nonempty [date_from,date_to) range')


def compile_query(qid,p,variant='baseline'):
    validate(qid,p)
    if variant not in ('baseline','optimized','unindexed'):
        raise ValueError('Unknown variant')
    opt=variant=='optimized'
    rating='SELECT * FROM opt_a_v2.movie_rating' if opt else RATING_BASE
    credit='SELECT * FROM opt_a_v2.movie_credit' if opt else CREDIT_BASE
    args=[]
    limit=p.get('limit',100)
    if qid=='movie_filters':
        conditions=['m.is_movie_eligible']
        for name,col,op in [('year_from','m.release_year','>='),('year_to','m.release_year','<='),
                            ('min_score','r.average_score','>='),('min_reviews','r.logical_review_count','>=')]:
            if p.get(name) is not None:
                conditions.append(col+op+'%s');args.append(p[name])
        if p.get('title'):
            conditions.append('m.canonical_title ILIKE %s');args.append('%'+p['title']+'%')
        if p.get('genre'):
            conditions.append('EXISTS(SELECT 1 FROM dw_a_v2.bridge_movie_genre g WHERE g.movie_id=m.movie_id AND g.genre=%s)');args.append(p['genre'])
        for field,role in [('actor_id','actor'),('director_id','director')]:
            if p.get(field):
                conditions.append(f"EXISTS(SELECT 1 FROM credits c WHERE c.movie_id=m.movie_id AND c.person_id=%s AND c.credit_role='{role}')");args.append(p[field])
        if p.get('has_positive_score') is not None:
            conditions.append('r.positive_score_review_count'+('>0' if p['has_positive_score'] else '=0'))
        sql=f"""WITH ratings AS ({rating}),credits AS ({credit})
        SELECT m.movie_id,m.canonical_title,m.release_year,r.logical_review_count,r.score_count,r.score_sum,r.average_score,r.positive_score_review_count
        FROM dw_a_v2.dim_movie m JOIN ratings r ON r.movie_id=m.movie_id WHERE {' AND '.join(conditions)}
        ORDER BY r.logical_review_count DESC,m.movie_id LIMIT %s"""
    elif qid in ('actor_collaborations','director_actor_collaborations','actor_combinations'):
        genre_filter=''
        if p.get('genre'):
            genre_filter='AND EXISTS(SELECT 1 FROM dw_a_v2.bridge_movie_genre g WHERE g.movie_id=a.movie_id AND g.genre=%s)'
            args.append(p['genre'])
        if qid=='actor_combinations':
            size=p.get('combination_size',2)
            if size not in (2,3):raise ValueError('combination_size must be 2 or 3')
            extra="JOIN credits z ON z.movie_id=a.movie_id AND z.credit_role='actor' AND b.person_id<z.person_id" if size==3 else ''
            cols='a.person_id AS actor_1,b.person_id AS actor_2'+(',z.person_id AS actor_3' if size==3 else '')
            group='a.person_id,b.person_id'+(',z.person_id' if size==3 else '')
            args.append(p.get('min_reviews',1))
            sql=f"""WITH ratings AS ({rating}),credits AS ({credit}) SELECT {cols},COUNT(*) AS movie_count,
            SUM(r.logical_review_count) AS review_count FROM credits a JOIN credits b ON b.movie_id=a.movie_id
            AND b.credit_role='actor' AND a.person_id<b.person_id {extra}
            JOIN ratings r ON r.movie_id=a.movie_id WHERE a.credit_role='actor' AND r.logical_review_count>0 {genre_filter}
            GROUP BY {group} HAVING SUM(r.logical_review_count)>=%s
            ORDER BY review_count DESC,{group} LIMIT %s"""
        else:
            roles="a.credit_role='actor' AND b.credit_role='actor' AND a.person_id<b.person_id" if qid=='actor_collaborations' else "a.credit_role='director' AND b.credit_role='actor' AND a.person_id<>b.person_id"
            args.append(p.get('min_works',2))
            sql=f"""WITH credits AS ({credit}) SELECT a.person_id AS person_1,b.person_id AS person_2,
            COUNT(*) AS movie_count FROM credits a JOIN credits b ON b.movie_id=a.movie_id
            WHERE {roles} {genre_filter} GROUP BY a.person_id,b.person_id HAVING COUNT(*)>=%s
            ORDER BY movie_count DESC,a.person_id,b.person_id LIMIT %s"""
    elif qid=='review_window':
        grain=p.get('time_grain','month')
        groups={'year':'d.year','month':'d.year,d.month','quarter':'d.year,d.quarter','weekday':'d.iso_weekday'}
        if grain not in groups:raise ValueError('Unsupported time_grain')
        table='opt_a_v2.review_partitioned' if opt else ('opt_a_v2.review_unindexed' if variant=='unindexed' else 'dw_a_v2.fact_review')
        key='partition_date_key' if opt else 'date_key'
        args.extend([int(p['date_from'].replace('-','')),int(p['date_to'].replace('-',''))])
        if opt:
            sql=f"""SELECT {groups[grain]},CAST(SUM(f.logical_review_count) AS BIGINT) AS logical_review_count,
            CAST(SUM(f.score_count) AS BIGINT) AS score_count,SUM(f.score_sum) AS score_sum
            FROM opt_a_v2.review_daily f JOIN dw_a_v2.dim_date d ON d.date_key=f.date_key
            WHERE f.date_key>=%s AND f.date_key<%s
            GROUP BY {groups[grain]} ORDER BY {groups[grain]} LIMIT %s"""
        else:
            sql=f"""SELECT {groups[grain]},COUNT(*) AS logical_review_count,
            COUNT(CASE WHEN f.score_valid THEN 1 END) AS score_count,
            COALESCE(SUM(CASE WHEN f.score_valid THEN f.score END),0) AS score_sum
            FROM {table} f JOIN dw_a_v2.dim_date d ON d.date_key=f.date_key
            WHERE f.movie_id IS NOT NULL AND f.{key}>=%s AND f.{key}<%s
            GROUP BY {groups[grain]} ORDER BY {groups[grain]} LIMIT %s"""
    elif qid=='classification_scope':
        if opt:
            sql="SELECT * FROM opt_a_v2.classification_scope ORDER BY mapping_scope LIMIT %s"
        else:
            sql="""WITH product_types AS (SELECT b.product_id,COUNT(DISTINCT m.title_type) AS type_count,
            MIN(m.title_type) AS title_type FROM dw_a_v2.bridge_movie_product b JOIN dw_a_v2.dim_movie m ON m.movie_id=b.movie_id GROUP BY b.product_id)
            SELECT CASE WHEN t.product_id IS NULL THEN 'unmapped' WHEN t.type_count>1 THEN 'mixed' ELSE t.title_type END AS mapping_scope,
            COUNT(*) AS logical_review_count FROM dw_a_v2.fact_review f LEFT JOIN product_types t ON t.product_id=f.product_id
            GROUP BY CASE WHEN t.product_id IS NULL THEN 'unmapped' WHEN t.type_count>1 THEN 'mixed' ELSE t.title_type END ORDER BY mapping_scope LIMIT %s"""
    elif qid=='director_genre_movies':
        args.extend([p['director_id'],p['genre']])
        sql="""SELECT m.movie_id,m.canonical_title,m.release_year,m.imdb_rating
        FROM dw_a_v2.dim_movie m WHERE m.is_movie_eligible
        AND EXISTS(SELECT 1 FROM dw_a_v2.bridge_movie_person d WHERE d.movie_id=m.movie_id
                   AND d.person_id=%s AND d.role='director')
        AND EXISTS(SELECT 1 FROM dw_a_v2.bridge_movie_genre g WHERE g.movie_id=m.movie_id AND g.genre=%s)
        ORDER BY m.release_year NULLS LAST,m.movie_id LIMIT %s"""
    elif qid=='pair_movies':
        args.extend([p['actor_id'],p['actor_2_id']])
        sql="""SELECT m.movie_id,m.canonical_title,m.release_year,m.imdb_rating
        FROM dw_a_v2.dim_movie m WHERE m.is_movie_eligible
        AND EXISTS(SELECT 1 FROM dw_a_v2.bridge_movie_person x WHERE x.movie_id=m.movie_id
                   AND x.person_id=%s AND x.role IN ('actor','actress'))
        AND EXISTS(SELECT 1 FROM dw_a_v2.bridge_movie_person y WHERE y.movie_id=m.movie_id
                   AND y.person_id=%s AND y.role IN ('actor','actress'))
        ORDER BY m.release_year NULLS LAST,m.movie_id LIMIT %s"""
    elif qid=='director_actor_movies':
        args.extend([p['director_id'],p['actor_id']])
        sql="""SELECT m.movie_id,m.canonical_title,m.release_year,m.imdb_rating
        FROM dw_a_v2.dim_movie m WHERE m.is_movie_eligible
        AND EXISTS(SELECT 1 FROM dw_a_v2.bridge_movie_person d WHERE d.movie_id=m.movie_id
                   AND d.person_id=%s AND d.role='director')
        AND EXISTS(SELECT 1 FROM dw_a_v2.bridge_movie_person a WHERE a.movie_id=m.movie_id
                   AND a.person_id=%s AND a.role IN ('actor','actress'))
        ORDER BY m.release_year NULLS LAST,m.movie_id LIMIT %s"""
    elif qid=='series_versions':
        # 按作品名前缀圈定任意系列（不限哈利波特），逐部给出 ASIN 版本数与已登记网页数
        args.append((p.get('prefix') or '').lower()+'%')
        sql="""SELECT m.movie_id,m.canonical_title,m.release_year,COUNT(DISTINCT b.product_id) AS asin_versions,
        COUNT(DISTINCT p.source_record_id) AS claimed_source_ids,COUNT(DISTINCT s.source_record_id) AS registered_source_records,
        COUNT(DISTINCT CASE WHEN s.source_uri LIKE 'http%%' THEN s.source_uri END) AS registered_urls,
        COUNT(DISTINCT NULLIF(s.snapshot_hash,'')) AS registered_snapshot_hashes
        FROM dw_a_v2.dim_movie m LEFT JOIN dw_a_v2.bridge_movie_product b ON b.movie_id=m.movie_id
        LEFT JOIN dw_a_v2.dim_product p ON p.product_id=b.product_id
        LEFT JOIN dw_a_v2.source_record s ON s.source_record_id=p.source_record_id
        WHERE m.is_movie_eligible AND lower(m.canonical_title) LIKE %s
        GROUP BY m.movie_id,m.canonical_title,m.release_year ORDER BY m.release_year NULLS LAST,m.movie_id LIMIT %s"""
    else:
        args.extend(CORE_IDS)
        sql="""SELECT m.movie_id,m.canonical_title,m.release_year,COUNT(DISTINCT b.product_id) AS asin_versions,
        COUNT(DISTINCT p.source_record_id) AS claimed_source_ids,COUNT(DISTINCT s.source_record_id) AS registered_source_records,
        COUNT(DISTINCT CASE WHEN s.source_uri LIKE 'http%%' THEN s.source_uri END) AS registered_urls,
        COUNT(DISTINCT NULLIF(s.snapshot_hash,'')) AS registered_snapshot_hashes
        FROM dw_a_v2.dim_movie m LEFT JOIN dw_a_v2.bridge_movie_product b ON b.movie_id=m.movie_id
        LEFT JOIN dw_a_v2.dim_product p ON p.product_id=b.product_id
        LEFT JOIN dw_a_v2.source_record s ON s.source_record_id=p.source_record_id
        WHERE m.movie_id IN (%s,%s,%s,%s,%s,%s,%s,%s)
        GROUP BY m.movie_id,m.canonical_title,m.release_year ORDER BY m.release_year,m.movie_id LIMIT %s"""
    args.append(limit)
    return sql,tuple(args)
