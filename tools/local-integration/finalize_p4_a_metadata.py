"""Publish current A manifest identity and measured totals after the load passed."""
import json,os,sys
from p4_release import *
from run_p4_service import service_env
os.environ.update(service_env());sys.path.insert(0,str(CODE/'relational'))
from warehouse.common import connect


def main():
    report=json.loads((REL/'a-load-verification.json').read_text(encoding='utf-8'))
    if report['status']!='passed':raise ValueError('A load did not pass')
    public=json.loads((WAREHOUSE/'_manifest.json').read_text(encoding='utf-8'))
    with connect() as conn,conn.cursor() as c:
        c.execute('SELECT metadata_json FROM dw_a_v2.dataset WHERE singleton=1');meta=json.loads(c.fetchone()[0])
        if meta['fingerprint']!=identity()['fingerprint']:raise ValueError('Different A data version')
        c.execute('SELECT COALESCE(SUM(score),0) FROM src_a_v2.review');score_sum=float(c.fetchone()[0])
        meta.update(manifest_sha256=sha(WAREHOUSE/'_manifest.json'),source_manifest_sha256=sha(WAREHOUSE/'_manifest.json'),
                    base_manifest_sha256=public['base_manifest_sha256'],generated_at=public['generated_at'],
                    scope='all_reviews_for_products_with_supplied_pages',review_score_sum=score_sum)
        c.execute('UPDATE dw_a_v2.dataset SET metadata_json=%s WHERE singleton=1',(json.dumps(meta),))
    report['metadata']=meta;save(REL/'a-load-verification.json',report)
    save(CODE/'relational/output/p4-dataset.json',meta)
    print('A metadata reconciled with new manifest and raw review score sum')


if __name__=='__main__':main()
