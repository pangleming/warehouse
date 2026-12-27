"""Write an explicit new data/runtime layout, retaining the existing Neo4j volume."""
import json
from p4_release import *

def main():
    old=ROOT/'outputs/integration/local-bc'
    # These are the reviewed local compose settings; credentials remain env substitutions.
    commonvol=[f'{CODE.as_posix()}:/app/python:ro',f'{DATA.as_posix()}:/dataset:ro',
               f'{RUNTIME.as_posix()}:/runtime',f'{old.as_posix()}/runtime_entry.py:/runtime-tools/runtime_entry.py:ro',
               f'{ROOT.as_posix()}/outputs/integration:/p4-tools:ro',f'{DELTA.as_posix()}:/delta:ro',
               f'{old.as_posix()}/runtime:/baseline-runtime:ro']
    env={'SPARK_HOST':'0.0.0.0','SPARK_PORT':'8002','SPARK_MASTER':'local[2]',
         'SPARK_DRIVER_MEMORY':'2g','SHUFFLE_PARTITIONS':'16','SPARK_WARM_CTES':'0',
         'CLASSIFICATION_CSV':'/dataset/full/out/classification.csv','WAREHOUSE_DIR':'/dataset/full/warehouse',
         'OPTIMIZED_DIR':'/runtime/spark-optimized','BENCHMARK_DIR':'/runtime/spark-benchmarks','SPARK_LOCAL_DIRS':'/runtime/spark-tmp'}
    entry=['python3','/runtime-tools/runtime_entry.py']
    graphenv={'GRAPH_HOST':'0.0.0.0','GRAPH_PORT':'8003','NEO4J_URI':'bolt://neo4j:7687','NEO4J_USER':'neo4j',
              'NEO4J_PASSWORD':'${NEO4J_PASSWORD:?Missing local credential}','NEO4J_DATABASE':'neo4j','WAREHOUSE_DIR':'/dataset/full/warehouse'}
    services={
      'b-api':{'image':'movie-warehouse-runtime:3f3c00e-vader','command':entry+['/app/python/spark/server.py'],
               'ports':['127.0.0.1:8002:8002'],'environment':env,'volumes':commonvol,'mem_limit':'3g'},
      'neo4j':{'image':'neo4j:5.26.26-community','ports':['127.0.0.1:7474:7474','127.0.0.1:7687:7687'],
               'environment':{'NEO4J_AUTH':'neo4j/${NEO4J_PASSWORD:?Missing local credential}',
                              'NEO4J_server_memory_heap_initial__size':'512M','NEO4J_server_memory_heap_max__size':'1G',
                              'NEO4J_server_memory_pagecache_size':'512M'},
               'volumes':['neo4j_data:/data','neo4j_logs:/logs'],'mem_limit':'2g',
               'healthcheck':{'test':['CMD-SHELL','cypher-shell -u neo4j -p "$${NEO4J_AUTH#*/}" \'RETURN 1\' >/dev/null 2>&1'],
                              'interval':'10s','timeout':'10s','retries':18,'start_period':'30s'}},
      'c-api':{'image':'movie-warehouse-runtime:3f3c00e-vader','command':entry+['/app/python/graph_c/api.py'],
               'ports':['127.0.0.1:8003:8003'],'environment':graphenv,'volumes':commonvol,'mem_limit':'768m',
               'depends_on':{'neo4j':{'condition':'service_healthy'}}},
    }
    save(REL/'compose.json',{'name':'movie-baseline-20261226','services':services,'volumes':{'neo4j_data':{},'neo4j_logs':{}}})
    print('Wrote new data/runtime configuration, with existing isolated Neo4j volume retained')


if __name__=='__main__':main()
