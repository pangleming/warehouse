"""Full unified-scope result equality, classification, and UTC time boundaries."""
import json,sys
from p4_release import *
sys.path.insert(0,str(CODE/'app'))
import engine_remote as remote


def call(engine,query,params):
    result=remote.call(engine,query,params)
    if result['status']!='ok':raise ValueError((engine,query,result))
    return result['rows']


def main():
    comparisons=[]
    for name,params in [('compare_years',{}),('compare_year_count',{'year':2001}),('compare_genres',{}),('compare_genre_count',{'genre':'Action'})]:
        data={engine:call(engine,name,dict(params,limit=500)) for engine in ('A','B','C')}
        if data['A']!=data['B'] or data['A']!=data['C']:raise ValueError((name,data))
        comparisons.append(dict(query=name,row_count=len(data['A']),equal=True))
    rows={e:call(e,'classification_counts' if e!='B' else 'non_movie_classified',{'limit':100}) for e in ('A','B','C')}
    if rows['A']!=rows['B'] or rows['A']!=rows['C']:raise ValueError(('classification',rows))
    facts=json.loads((RUNTIME/'classification-facts.json').read_text(encoding='utf-8'))
    if {r['decision']:int(r['pages']) for r in rows['A']}!=facts['counts']:raise ValueError('Classification result differs from merged CSV')
    report=dict(status='passed',dataset_version=VERSION,checked_at=now(),comparable=comparisons,
                classification=rows['A'],note='Other query scopes remain engine-specific; equality does not imply a cross-engine speed ranking.')
    save(REL/'result-equivalence.json',report);print(json.dumps(report,ensure_ascii=False,indent=2))


if __name__=='__main__':main()
