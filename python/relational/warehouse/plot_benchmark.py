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
    colors={'baseline':'#a5c1e6','optimized':'#9ed4ba','unindexed':'#fdd99d'}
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
    fig.supxlabel(f"{data['dataset']['counts']['review']:,} loaded reviews | warm cache | 5 alternating runs | local single-engine comparison",fontsize=9)
    for ext in ('png','svg','pdf'):
        fig.savefig(ROOT/f'output/benchmark.{ext}',dpi=180)
    plt.close(fig)
    lines=['# 优化前后性能实测','',
           f"数据版本：{data['dataset']['dataset_version']}。比较A的openGauss中相同语义查询；口径见benchmark.json。",
           '', '| 查询 | 基础版本中位数 ms | 优化版本中位数 ms | 基础/优化 |',
           '|---|---:|---:|---:|']
    for x in cases:
        lines.append(f"| {x['name']} | {x['variants']['baseline']['median_ms']:.3f} | {x['variants']['optimized']['median_ms']:.3f} | {x['speedup_baseline_over_optimized']:.2f}× |")
    lines += ['', '七组查询所有轮次结果一致。每个版本先预热一次，然后交替执行顺序，各运行五次。计时覆盖客户端 execute 和 fetchall；不含 HTTP、连接池获取和结果校验。EXPLAIN ANALYZE 单独保存，不混入普通查询耗时。',
              '', '基础模型保留已有索引；优化模型使用评分预聚合、去重后的演员/导演关系及日期汇总。日期查询比较无索引副本、已有索引事实表与按日汇总；年度分区副本单独保留用于其他实验，见 benchmark.json。没有通过关闭数据库优化器或删除生产索引制造慢基线。',
              '', '预聚合和人物投影的收益包含重新组织数据的成本转移。物化数据需要额外空间，源数据变化时必须刷新相应统计；该实验不含首次建表成本、并发负载和冷缓存。本次装载数量及电影范围见benchmark.json的dataset元数据。',
              '', '若基础/优化小于1，表示优化版本更慢。各项收益以本版实测表格和执行计划为准。',
              '', '原始轮次：benchmark-runs.csv；结果校验与环境：benchmark.json；执行计划：plans/；空间开销：optimization-build.json。']
    (ROOT/'output/benchmark-report.md').write_text('\n'.join(lines)+'\n',encoding='utf-8')
    print('Saved benchmark.png/.svg/.pdf and benchmark-report.md')


if __name__=='__main__':main()
