"""Pure reconciliation rules for the baseline + P4 delta."""
from collections import defaultdict
import hashlib
import math

KEYS = {
    'movie':('movie_id',), 'product':('product_id',), 'person':('person_id',),
    'product_movie':('product_id','movie_id'), 'person_alias':('person_id','alias_norm'),
    'movie_person':('movie_id','person_id','role'), 'reviewer':('reviewer_id',),
    'review':('review_id',), 'review_mapping':('logical_review_id','raw_review_id'),
    'source_record':('source_record_id',), 'field_assertion':('assertion_id',),
    'field_selection':('selection_id',), 'merge_decision':('decision_id',),
}


def key(table, row):
    return tuple(row[c] for c in KEYS[table])


def same(a,b):
    return all(a.get(c)==b.get(c) or
               (isinstance(a.get(c),float) and isinstance(b.get(c),float)
                and math.isnan(a[c]) and math.isnan(b[c])) for c in set(a)|set(b))


def merge_movie(old, incoming):
    row=dict(old)
    row['n_product_editions']=int(old['n_product_editions'])+int(incoming['n_product_editions'])
    ratings=[r for r in (old['imdb_rating'],incoming['imdb_rating']) if r is not None and not math.isnan(float(r))]
    row['imdb_rating']=max(ratings) if ratings else None
    return row


def person_counts(edges):
    counts=defaultdict(lambda:defaultdict(set))
    for person,movie,role in edges:
        counts[person]['n_titles'].add(movie)
        group='n_director' if role=='director' else 'n_writer' if role=='writer' else 'n_cast' if role in ('actor','actress') else 'n_other'
        counts[person][group].add(movie)
    return {p:{field:len(values[field]) for field in ('n_titles','n_director','n_writer','n_cast','n_other')} for p,values in counts.items()}


def reconcile_assertions(old_rows, incoming):
    existing={r['assertion_id']:r for r in old_rows}
    result=[]
    for original in incoming:
        row=dict(original)
        old=existing.get(row['assertion_id'])
        if old:
            if old['source_record_id']==row['source_record_id']:
                # Same assertion identity: retain original extraction provenance.
                row=dict(old)
            else:
                # Same field/value, different physical source: retain both observations.
                value=f"{row['assertion_id']}|{row['source_record_id']}"
                row['assertion_id']='fa_'+hashlib.sha1(value.encode()).hexdigest()[:16]
        if row['assertion_id'] in existing and not same(existing[row['assertion_id']],row):
            raise ValueError('Conflicting assertion ID')
        existing[row['assertion_id']]=row
        result.append(row)
    return result,existing
