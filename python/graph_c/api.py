"""Team C local HTTP adapter, standard-library transport."""
import json
import hashlib
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from time import perf_counter
from urllib.parse import parse_qs, urlsplit

from neo4j import Query, READ_ACCESS
from neo4j.exceptions import DriverError, Neo4jError

from load_graph import connect, database
from queries import QUERIES, parameters
from query_optimized import SQL as OPTIMIZED
from pathlib import Path


class Handler(BaseHTTPRequestHandler):
    def send_json(self, status, content):
        body = json.dumps(content, ensure_ascii=False, allow_nan=False).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        url = urlsplit(self.path)
        if url.path == '/queries':
            return self.send_json(200, {'engine':'neo4j','queries': {key:list(spec) for key,(_,spec) in QUERIES.items()}})
        try:
            if url.path == '/health':
                self.server.driver.verify_connectivity()
                with self.server.driver.session(database=database(), default_access_mode=READ_ACCESS) as session:
                    session.run('RETURN 1').consume()
                return self.send_json(200, {'engine':'neo4j','status':'ok','pid':os.getpid()})
            name = url.path.removeprefix('/query/')
            if not url.path.startswith('/query/') or name not in QUERIES:
                return self.send_json(404, {'error':'Unknown endpoint. See /queries'})
            values = parse_qs(url.query, keep_blank_values=True, max_num_fields=16)
            if any(len(v) != 1 for v in values.values()):
                raise ValueError('Repeated query parameter')
            variant=values.pop('variant',['optimized'])[0]
            if variant not in ('baseline','optimized'): raise ValueError('Unknown variant')
            params = parameters(name, {k:v[0] for k,v in values.items()})
            started = perf_counter()
            with self.server.driver.session(database=database(), default_access_mode=READ_ACCESS) as session:
                ready=Path('/runtime/query-repair-graph.json')
                state=json.loads(ready.read_text()) if ready.exists() else {}
                available=state.get('status')=='complete' and state.get('verification',{}).get('status')=='passed' and state.get('manifest_sha256')==hashlib.sha256(Path(os.environ['WAREHOUSE_DIR'],'_manifest.json').read_bytes()).hexdigest() and state.get('review_day_total')==state.get('verification',{}).get('review_counts',{}).get('timed')
                optimized=variant=='optimized' and available and name in OPTIMIZED
                sql=OPTIMIZED[name] if optimized else QUERIES[name][0]
                rows = session.run(Query(sql, timeout=30), **params).data()
            return self.send_json(200, {'engine':'neo4j','query':name,'variant':'optimized' if optimized else 'baseline','elapsed_ms':round((perf_counter()-started)*1000,3),
                                       'row_count':len(rows),'rows':rows})
        except (ValueError, TypeError) as error:
            return self.send_json(400, {'error':str(error)})
        except (Neo4jError, DriverError, OSError) as error:
            self.log_error('Neo4j query failed: %s', type(error).__name__)
            return self.send_json(503, {'error':'Neo4j query unavailable'})


if __name__ == '__main__':
    with connect() as driver, ThreadingHTTPServer((os.getenv('GRAPH_HOST', '127.0.0.1'), int(os.getenv('GRAPH_PORT', '8003'))),Handler) as server:
        driver.verify_connectivity()
        server.driver = driver
        print(f'Neo4j API at http://127.0.0.1:{server.server_port}', flush=True)
        server.serve_forever()
