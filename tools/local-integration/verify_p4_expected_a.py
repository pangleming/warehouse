"""Independent expected A review scope/score totals from frozen baseline plus delta."""
from decimal import Decimal
import json
import pyarrow.parquet as pq
from p4_release import *


def main():
    old=json.loads((REL/'backups/a/metadata-before.json').read_text(encoding='utf-8'))
    loaded=json.loads((REL/'a-load-verification.json').read_text(encoding='utf-8'))['metadata']
    movies={r['movie_id'] for r in pq.read_table(DELTA/'movie.parquet',columns=['movie_id','title_type']).to_pylist() if r['title_type']=='movie'}
    groups={}
    for row in pq.read_table(DELTA/'product_movie.parquet').to_pylist():groups.setdefault(row['product_id'],[]).append(row)
    eligible={asin for asin,rows in groups.items() if len(rows)==1 and not rows[0]['supports_bundle'] and rows[0]['movie_id'] in movies}
    reviews=scored=0;total=Decimal(0);raw_total=Decimal(0)
    for batch in pq.ParquetFile(DELTA/'review.parquet').iter_batches(batch_size=20000,columns=['product_id','score']):
        for row in batch.to_pylist():
            if row['score'] is not None:raw_total+=Decimal(str(row['score']))
            if row['product_id'] not in eligible:continue
            reviews+=1
            if row['score'] is not None and 1<=row['score']<=5:scored+=1;total+=Decimal(str(row['score']))
    expected={'eligible_movie_review_count':old['eligible_movie_review_count']+reviews,
              'eligible_movie_score_count':old['eligible_movie_score_count']+scored,
              'eligible_movie_score_sum':Decimal(str(old['eligible_movie_score_sum']))+total,
              'review_score_sum':Decimal(str(old['review_score_sum']))+raw_total}
    for field,value in expected.items():
        if Decimal(str(loaded[field]))!=Decimal(str(value)):raise ValueError((field,loaded[field],value))
    report=dict(status='passed',delta_eligible_products=len(eligible),delta_eligible_reviews=reviews,
                delta_valid_scores=scored,delta_score_sum=str(total),expected={k:str(v) for k,v in expected.items()},
                method='Original baseline metadata plus an independent scan of immutable P4 raw reviews and unique non-bundle movie mappings')
    save(REL/'a-independent-reconciliation.json',report);print(json.dumps(report,indent=2))


if __name__=='__main__':main()
