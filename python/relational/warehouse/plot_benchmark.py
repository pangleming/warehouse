"""Run with existing base matplotlib: python -s -m warehouse.plot_benchmark."""
import json
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from .common import ROOT


def main():
    data=json.loads((ROOT/'output/benchmark.json').read_text(encoding='utf-8'))
    cases=data['cases']
    fig,ax=plt.subplots(figsize=(10,5.7),layout='constrained')
    labels=[x['name'] for x in cases]
    colors={'baseline':'#425d79','optimized':'#218677','unindexed':'#c38c48'}
    for i,case in enumerate(cases):
        ax.plot([case['variants']['baseline']['median_ms'],case['variants']['optimized']['median_ms']],
                [i,i],color='#b5c1ca',linewidth=2,zorder=1)
    for variant,offset in [('baseline',-.22),('optimized',.1)]:
        values=[x['variants'][variant]['median_ms'] for x in cases]
        ax.scatter(values,list(range(len(cases))),label=variant,color=colors[variant],s=45,zorder=3)
        for i,value in enumerate(values):ax.text(value*1.03,i+offset,f'{value:.2f}',va='center',fontsize=8)
    idx=labels.index('review_window')
    value=cases[idx]['variants']['unindexed']['median_ms']
    ax.scatter([value],[idx+.34],color=colors['unindexed'],marker='D',label='unindexed date scan',zorder=4)
    ax.set_yticks(range(len(labels)),labels)
    ax.set_xscale('log');ax.set_xlim(right=max(x['variants']['baseline']['median_ms'] for x in cases)*2)
    ax.set_xlabel('Median execute + fetch time (ms, logarithmic scale)')
    ax.invert_yaxis();ax.grid(axis='x',alpha=.18);ax.set_axisbelow(True)
    ax.spines[['top','right']].set_visible(False)
    ax.set_title('openGauss: equivalent-query optimization experiment',loc='left',pad=14)
    ax.legend(loc='upper center',bbox_to_anchor=(.5,-.12),ncol=3,frameon=False,fontsize=9)
    fig.supxlabel('22,152 reviews | warm cache | 5 alternating runs | local single-engine comparison',fontsize=9)
    for ext in ('png','svg','pdf'):
        fig.savefig(ROOT/f'output/benchmark.{ext}',dpi=180)
    plt.close(fig)
    lines=['# 优化前后性能实测','',
           '数据版本：warehouse-20261215。只比较 A 的 openGauss；不是三引擎比较。',
           '', '| 查询 | 基础版本中位数 ms | 优化版本中位数 ms | 基础/优化 |',
           '|---|---:|---:|---:|']
    for x in cases:
        lines.append(f"| {x['name']} | {x['variants']['baseline']['median_ms']:.3f} | {x['variants']['optimized']['median_ms']:.3f} | {x['speedup_baseline_over_optimized']:.2f}× |")
    lines += ['', '七组查询所有轮次结果一致。每个版本先预热一次，然后交替执行顺序，各运行五次。计时覆盖客户端 execute 和 fetchall；不含 HTTP、连接池获取和结果校验。EXPLAIN ANALYZE 单独保存，不混入普通查询耗时。',
              '', '基础模型保留已有索引；优化模型使用评分预聚合、去重后的演员/导演关系和年度分区。日期查询还单独比较无索引副本、已有索引事实表和分区副本，见 benchmark.json。没有通过关闭数据库优化器或删除生产索引制造慢基线。',
              '', '预聚合和人物投影的收益包含重新组织数据的成本转移。物化数据需要额外空间，源版本变化时必须重建；该实验不含首次建表成本、并发负载和冷缓存。当前评论只覆盖 236 部电影，不能外推到 791 万条评论全量。',
              '', '若基础/优化小于 1，表示优化版本更慢。年度分区在本次小样本上未获得收益，应保留此结果；不能宣称分区总能加速。',
              '', '原始轮次：benchmark-runs.csv；结果校验与环境：benchmark.json；执行计划：plans/；空间开销：optimization-build.json。']
    (ROOT/'output/benchmark-report.md').write_text('\n'.join(lines)+'\n',encoding='utf-8')
    print('Saved benchmark.png/.svg/.pdf and benchmark-report.md')


if __name__=='__main__':main()
