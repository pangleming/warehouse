"""Check reconciliation failure modes without touching the real baseline."""
import unittest
from p4_delta_rules import merge_movie, person_counts, reconcile_assertions


class DeltaRules(unittest.TestCase):
    def test_edition_count_uses_full_history(self):
        old={'n_product_editions':7,'imdb_rating':8.1,'primary_title':'Original'}
        result=merge_movie(old,{'n_product_editions':2,'imdb_rating':7.9})
        self.assertEqual(result['n_product_editions'],9)
        self.assertEqual(result['imdb_rating'],8.1)
        self.assertEqual(old['n_product_editions'],7)

    def test_people_count_union_and_multiple_roles(self):
        result=person_counts([('nm1','tt1','actor'),('nm1','tt1','actress'),
                              ('nm1','tt1','director'),('nm1','tt1','actor'),
                              ('nm1','tt2','writer'),('nm1','tt2','producer')])['nm1']
        self.assertEqual(result,{'n_titles':2,'n_cast':1,'n_director':1,'n_writer':1,'n_other':1})

    def test_same_value_different_page_keeps_two_provenances(self):
        old={'assertion_id':'fa_1','source_record_id':'old-page','candidate_value':'Film'}
        incoming={**old,'source_record_id':'new-page'}
        rows,combined=reconcile_assertions([old],[incoming])
        self.assertEqual(len(combined),2)
        self.assertNotEqual(rows[0]['assertion_id'],old['assertion_id'])
        self.assertEqual(reconcile_assertions([old],[incoming])[0],rows)

    def test_same_imdb_assertion_reuses_original_record(self):
        old={'assertion_id':'fa_1','source_record_id':'imdb','candidate_value':'Film','confidence':'high'}
        rows,combined=reconcile_assertions([old],[{**old,'confidence':'medium'}])
        self.assertEqual(rows,[old])
        self.assertEqual(len(combined),1)


if __name__=='__main__':
    unittest.main()
