"""Finalize only measured P4 acceptance, and package reviewed code/evidence without data/secrets."""
import json,shutil,zipfile
from p4_release import *


def main():
    checks={}
    for name,path,status in [
        ('public_package',REL/'public-package-verification.json','passed'),
        ('a_load',REL/'a-load-verification.json','passed'),
        ('a_independent_totals',REL/'a-independent-reconciliation.json','passed'),
        ('spark',RUNTIME/'p4-spark-build.json','complete'),
        ('graph',RUNTIME/'p4-graph-load.json','complete'),
        ('queries',REL/'query-verification.json','passed'),
        ('same_results',REL/'result-equivalence.json','passed'),
        ('boundaries',REL/'query-repair/boundary-and-comparison-verification.json','passed'),
        ('web',REL/'web-verification.json','passed'),
        ('spark_neo4j_paired',REL/'paired-bc-verification.json','passed'),
    ]:
        doc=json.loads(path.read_text(encoding='utf-8'))
        if doc['status']!=status:raise ValueError('Acceptance incomplete: '+name)
        checks[name]={'status':'passed','path':str(path),'sha256':sha(path)}
    queries=json.loads((REL/'query-verification.json').read_text(encoding='utf-8'))
    if queries['calls']!={'ok':158,'unsupported':4}:raise ValueError('Unexpected query results')
    report=dict(status='passed',dataset_version=VERSION,checked_at=now(),checks=checks,
                supported_calls=158,unsupported_calls=4,errors=0,delta_fingerprint=identity()['fingerprint'],
                web='http://127.0.0.1:8088',limits=['Default catalogue parameters plus recorded boundary and same-result checks; not all arbitrary filters or concurrent loads.',
                'Only four marked movie-only query groups are comparable across engines. Review dedup scopes differ.',
                'A/C do not implement VADER text sentiment and original full ETL funnel.'])
    save(REL/'final-acceptance.json',report)
    text='''# 电影数据仓库 · 验收报告

验收日期：2026-12-27。所有数据以统一完整数据集展示。

- openGauss、Spark、Neo4j 三种存储模型装载及统计构建完成。
- 54 项查询、158 次支持的接口调用通过，0 次报错；4 次调用明确不支持（A/C 文本情感和原始 ETL 漏斗）。
- 四组统一 movie 类型统计同结果验证通过；其余查询有统计范围或评论去重差异，不据此进行公平排名。
- 日期 UTC 左闭右开区间验证通过，分类溯源核对通过，A 评分总量经过源数据独立重算核对。
- 性能成对实验：A 七组、Spark 四组、Neo4j 三组的结果一致。Spark 单片评分基础实验未完成，单独保留中断记录，不计入成对结论；详见 Spark 与 Neo4j 优化报告。
- 已有页面商品 207,720 个；影视条目 50,129 个；人物 303,146 人。A/C 评论 6,534,434 条，B 跨版本去重评论事实 1,233,347 条；公共原始评论总量仍为 7,880,399 条。
- 主键、外键、来源行号与统计总量核对通过；数据库恢复备份已保存在 D 盘。
- 统一 Web：http://127.0.0.1:8088。启动方式见 README.md。

逐项验收见 code/artifacts/query-verify.json；新版本同结果性能见 query-repair/comparable-performance.json；详细状态及哈希见 final-acceptance.json。

限制：验收覆盖默认目录参数及已记录边界，不是任意条件或并发压力的全面保证。性能结果对应本次完整数据集。代码尚未推送仓库，未创建 PR。
'''
    paired=json.loads((REL/'paired-bc-verification.json').read_text(encoding='utf-8'))
    text=text.replace('Spark 四组',f"Spark {paired['spark_cases']} 组")
    if not paired.get('excluded_cases',{}).get('spark'):
        text=text.replace('Spark 单片评分基础实验未完成，单独保留中断记录，不计入成对结论；','Spark 与 Neo4j 所列案例均完成三轮成对测量；')
    (REL/'FINAL-STATUS.md').write_text(text,encoding='utf-8')
    dest=ROOT/'releases/warehouse-final-20261227';dest.mkdir(exist_ok=True)
    allowed={'.py','.sql','.html','.css','.js','.svg','.md','.txt','.toml','.ini','.yaml','.yml'}
    for path in CODE.rglob('*'):
        if not path.is_file() or path.suffix not in allowed:continue
        rel=path.relative_to(CODE)
        if any(s in ('__pycache__','.venv','.git','output','runtime','benchmark_results','optimized','data') for s in rel.parts):continue
        target=dest/'python'/rel;target.parent.mkdir(parents=True,exist_ok=True);shutil.copy2(path,target)
    for pattern in ('p4_*.py','*p4*.py','START-P4.bat'):
        for path in (ROOT/'outputs/integration').glob(pattern):
            target=dest/'local-tools'/path.name;target.parent.mkdir(exist_ok=True);shutil.copy2(path,target)
    for name in ('task_lock.py','run_service.py','publish_paired_bc.py'):
        shutil.copy2(ROOT/'outputs/integration'/name,dest/'local-tools'/name)
    for name in ('README.md','FINAL-STATUS.md','final-acceptance.json','a-independent-reconciliation.json',
                 'query-verification.json','result-equivalence.json','web-verification.json'):
        shutil.copy2(REL/name,dest/name)
    evidence=dest/'evidence';evidence.mkdir(exist_ok=True)
    shutil.copy2(CODE.parent/'artifacts/query-verify.json',evidence/'query-verify.json')
    for path in (REL/'query-repair').glob('*'):
        if path.is_file():shutil.copy2(path,evidence/path.name)
    for name in ('p4-spark-build.json','query-repair-graph.json'):
        shutil.copy2(RUNTIME/name,evidence/name)
    for path in (RUNTIME/'paired-benchmarks').glob('*'):
        if path.is_file():shutil.copy2(path,evidence/path.name)
    for name in ('benchmark.json','benchmark.png','benchmark.svg','benchmark-report.md'):
        path=CODE/'relational/output'/name
        if path.exists():shutil.copy2(path,evidence/('a-'+name))
    files={p.relative_to(dest).as_posix():{'bytes':p.stat().st_size,'sha256':sha(p)} for p in sorted(dest.rglob('*')) if p.is_file() and p.name!='manifest.json'}
    save(dest/'manifest.json',dict(dataset_version=VERSION,created_at=now(),files=files))
    archive=dest.with_suffix('.zip')
    with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as writer:
        for path in sorted(dest.rglob('*')):
            if path.is_file():
                assert path.name!='.env' and path.suffix not in ('.parquet','.dump','.csv','.pyc')
                writer.write(path,path.relative_to(dest))
    with zipfile.ZipFile(archive) as reader:assert reader.testzip() is None
    print(json.dumps(dict(status='passed',archive=str(archive),files=len(files)+1),ensure_ascii=False))


if __name__=='__main__':main()
