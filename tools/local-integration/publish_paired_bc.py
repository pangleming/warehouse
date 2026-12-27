"""Publish verified same-snapshot B/C paired measurements without inventing speedups."""
import json,shutil
from p4_release import *


def main():
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    import numpy as np
    folder=RUNTIME/'paired-benchmarks';reports={}
    labels={'movies_by_year':'Year count','movies_by_genre':'Genre count','versions_by_title':'Title editions',
            'movies_by_director':'Director works','movie_rating':'Movie rating','genre_relationship':'Genre traversal','review_trend':'Review trend'}
    lines=['# Spark 与 Neo4j 优化前后成对实验','',
           '使用当前完整数据集。每种查询先预热一次，然后交替顺序各运行三轮；每轮核对结果多重集合一致。',
           '计时为客户端执行和取回结果的时间。执行计划单独采集，不混入耗时。优化结构的预处理和额外存储成本不计入查询耗时。','']
    for engine in ('spark','neo4j'):
        report=json.loads((folder/f'{engine}-paired.json').read_text(encoding='utf-8'))
        if report['status'] not in ('passed','partial') or report['manifest_sha256']!=sha(WAREHOUSE/'_manifest.json'):raise ValueError('Invalid benchmark snapshot: '+engine)
        if report['status']=='partial' and not report.get('excluded_cases'):raise ValueError('Partial experiment needs an explicit exclusion record')
        if not report['cases'] or not all(case['same_results'] and len(case[mode]['runs_ms'])==3 for case in report['cases'] for mode in ('baseline','optimized')):
            raise ValueError('Insufficient paired measurements: '+engine)
        rows=[]
        for case in report['cases']:
            row={'查询':case['name'],'基础中位数_ms':round(case['baseline']['median_ms'],3),
                 '优化中位数_ms':round(case['optimized']['median_ms'],3),'基础除以优化':round(case['speedup'],3),
                 '结果一致':True,'返回行数':case['row_count']}
            if engine=='neo4j':
                row.update(基础DB_hits=case['plans']['baseline']['db_hits'],优化DB_hits=case['plans']['optimized']['db_hits'])
            rows.append(row)
        save(folder/f'{engine}-paired-summary.json',dict(status='passed',engine=engine,manifest_sha256=report['manifest_sha256'],
             checked_at=now(),runs_per_variant=3,method=report['method'],timing=report['timing'],cost_note=report['cost_note'],
             scope='Completed paired cases only',source_status=report['status'],excluded_cases=report.get('excluded_cases',[]),
             note=('已完成四项，每种写法各测三轮。单片评分实验未完成，未计入耗时和加速比。' if report.get('excluded_cases') else f"已完成 {len(report['cases'])} 项，每种写法各测三轮；优化前后结果一致。"),
             resource_note=report.get('resource_note'),rows=rows))
        reports[engine]=report
        lines+=['## '+{'spark':'Spark','neo4j':'Neo4j'}[engine],'',
                '| 查询 | 基础中位数 ms | 优化中位数 ms | 基础/优化 | 同结果 |','| --- | ---: | ---: | ---: | --- |']
        for case in report['cases']:
            lines.append(f"| {case['name']} | {case['baseline']['median_ms']:.3f} | {case['optimized']['median_ms']:.3f} | {case['speedup']:.3f}× | 是 |")
        lines+=['','参数、每轮耗时、结果哈希、SQL 和执行计划见对应 `'+engine+'-paired.json`。','']
        if report.get('retry_source'):
            lines+=['单片评分在独立会话重跑：Spark 堆内存 4 GB、shuffle 分区 64、容器内部临时目录；其余四项为 2 GB、16 分区和 Windows 共享临时目录。每一对基础/优化写法使用相同配置和参数，结果核对一致。中断记录单独保留，未作为测量值。','']
        if report.get('excluded_cases'):
            lines+=['**未纳入成对结论的案例：**']
            for excluded in report['excluded_cases']:
                lines.append('- `'+excluded['name']+'`：未完成。基础计算扫描原始评论耗时过长，本次测试已中断以恢复查询环境；不报告推测耗时或加速比。')
            lines+=['','中断过程保留于 `spark-attempt-interrupted.json`。表中四项属于已完成三轮成对测量；不能据此声称全部评论类查询均已完成实验。','']
    lines+=['## 实验边界','',
            'Spark 保存 EXPLAIN 逻辑和物理计划，可能显示尚未执行的自适应计划；Neo4j 保存单独执行 PROFILE 的算子、行数和 DB hits。计划采集与普通计时分开。',
            '小于 1 的基础/优化比值表示该案例优化版本更慢，不隐藏这类结果。实验仅覆盖表中案例和参数，不代表全部目录查询或并发、冷缓存、真实集群规模性能。',
            '两个引擎分别测试同一引擎内部的等价写法，不据此作跨引擎速度排名。类型遍历比较电影属性列表筛选与已有类型关系遍历，保留所有现有索引；评分和趋势比较原生关系计算与已核验统计。','']
    fig,axes=plt.subplots(1,2,figsize=(12.2,5.4),layout='constrained')
    for ax,(engine,report) in zip(axes,reports.items()):
        x=np.arange(len(report['cases']));width=.22
        for i,mode in enumerate(('baseline','optimized')):
            values=np.array([c[mode]['median_ms'] for c in report['cases']])
            lo=np.array([c[mode]['min_ms'] for c in report['cases']]);hi=np.array([c[mode]['max_ms'] for c in report['cases']])
            ax.bar(x+(i-.5)*.30,values,width,label=mode,color=['#a5c1e6','#9ed4ba'][i],
                   edgecolor=['#829fbe','#77ac91'][i],linewidth=.6,
                   yerr=np.vstack([values-lo,hi-values]),capsize=2.5,
                   error_kw={'ecolor':'#68727e','elinewidth':.9,'capthick':.9})
        ax.set(xticks=x,xticklabels=[labels[c['name']] for c in report['cases']],
               ylabel='Execute + fetch (ms, log scale)',yscale='log',title=engine.title())
        ax.tick_params(axis='x',rotation=25);ax.grid(axis='y',alpha=.18);ax.set_axisbelow(True);ax.legend(frameon=False)
    fig.suptitle('Movie warehouse: same-result optimization experiments',fontsize=14)
    fig.supxlabel('Median of 3 alternating warm runs; error bars show min–max. Independent within-engine experiments.\nSpark rating: 4 GB / 64 partitions; other Spark cases: 2 GB / 16 partitions.',fontsize=8.5)
    for ext in ('png','svg'):fig.savefig(folder/f'paired-performance.{ext}',dpi=180,facecolor='white')
    plt.close(fig)
    (folder/'paired-report.md').write_text('\n'.join(lines),encoding='utf-8')
    dest=ROOT/'交付汇总/报告'
    dest.mkdir(exist_ok=True)
    for source,name in [('paired-report.md','Spark与Neo4j优化报告.md'),('paired-performance.png','Spark与Neo4j优化图.png'),
                        ('paired-performance.svg','Spark与Neo4j优化图.svg'),('spark-paired.json','Spark成对实验.json'),('neo4j-paired.json','Neo4j成对实验.json')]:
        shutil.copy2(folder/source,dest/name)
    save(REL/'paired-bc-verification.json',dict(status='passed',checked_at=now(),manifest_sha256=sha(WAREHOUSE/'_manifest.json'),
         spark_cases=len(reports['spark']['cases']),neo4j_cases=len(reports['neo4j']['cases']),repetitions=3,
         all_results_equal=True,scope='Completed paired cases only',
         excluded_cases={engine:report.get('excluded_cases',[]) for engine,report in reports.items()},
         raw_reports={engine:sha(folder/f'{engine}-paired.json') for engine in reports}))
    print(json.dumps({engine:[(c['name'],round(c['speedup'],3)) for c in report['cases']] for engine,report in reports.items()},indent=2))


if __name__=='__main__':main()
