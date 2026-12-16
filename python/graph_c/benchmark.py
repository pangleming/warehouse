"""Compare identical result queries using real PROFILE plans."""
import argparse
import json
from pathlib import Path
from statistics import median
from time import perf_counter

from load_graph import connect, database
from queries import QUERIES


def profile_tree(plan):
    return {
        'operator': plan['operatorType'],
        'db_hits': plan.get('dbHits', 0),
        'rows': plan.get('rows', 0),
        'children': [profile_tree(child) for child in plan.get('children', [])],
    }


def hits(plan):
    return plan['db_hits'] + sum(hits(child) for child in plan['children'])


def measure(session, queries, params, runs):
    durations = [[], []]
    for query in queries:
        session.run(query, **params).consume()
    for run in range(runs):
        for index in ([0, 1] if run % 2 == 0 else [1, 0]):
            started = perf_counter()
            session.run(queries[index], **params).data()
            durations[index].append((perf_counter() - started) * 1000)
    metrics, rows = [], []
    for index, query in enumerate(queries):
        result = session.run('PROFILE ' + query, **params)
        rows.append(result.data())
        plan = profile_tree(result.consume().profile)
        metrics.append(dict(median_ms=round(median(durations[index]), 3), db_hits=hits(plan),
                            plan=plan, runs=runs, row_count=len(rows[-1])))
    if rows[0] != rows[1] or not rows[0]:
        raise ValueError('Benchmark needs identical nonempty results')
    return dict(baseline=metrics[0], optimized=metrics[1], identical_results=True, parameters=params)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument('--out', type=Path, required=True)
    args = cli.parse_args()
    with connect() as driver, driver.session(database=database()) as session:
        year = int(session.run('MATCH (m:Movie) WHERE m.start_year IS NOT NULL RETURN m.start_year AS value, count(*) AS n ORDER BY n DESC,value LIMIT 1').single()['value'])
        genre = session.run('MATCH (g:Genre) RETURN g.name AS value ORDER BY value LIMIT 1').single()['value']
        year_query = QUERIES['movies_by_year'][0]
        year_scan = year_query.replace('m.start_year = $year', 'toInteger(m.start_year) = $year')
        genre_scan = 'MATCH (m:Movie) WHERE $genre IN m.genre_list RETURN m.movie_id AS movie_id, m.primary_title AS title ORDER BY title, movie_id LIMIT $limit'
        report = {
            'method': 'Warm cache, alternating query order, same parameters; timing includes Bolt and fetch.',
            'year_index': measure(session, [year_scan, year_query], dict(year=year, limit=500), 15),
            'genre_relationship': measure(session, [genre_scan, QUERIES['movies_by_genre'][0]], dict(genre=genre, limit=500), 15),
        }
    args.out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')


if __name__ == '__main__':
    main()
