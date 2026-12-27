"""Regression for external-runtime, missing, and unreadable evidence files."""
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
CODE=Path(__file__).resolve().parents[1]/"python"

spec=importlib.util.spec_from_file_location('evidence_page_server',CODE/'app/server.py')
server=importlib.util.module_from_spec(spec)
spec.loader.exec_module(server)


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name)
        self.source=self.root/'code';self.source.mkdir()
        self.runtime=self.root/'runtime';self.runtime.mkdir()

    def read(self,path):
        with patch.object(server,'_ROOT',self.source),patch.object(server,'VERIFY',self.root/'absent.json'),patch.object(server,'EVIDENCE',{'B':[(path,'report')]}):
            return server.api_evidence()['B'][0]

    def test_missing_runtime_file_does_not_break_endpoint(self):
        item=self.read(self.runtime/'missing.json')
        self.assertTrue(item['missing'])
        self.assertEqual(item['path'],'../runtime/missing.json')

    def test_valid_report_outside_code_is_read(self):
        path=self.runtime/'ok.json';path.write_text('{"rows":[]}',encoding='utf-8')
        self.assertEqual(self.read(path)['data'],{'rows':[]})

    def test_bad_json_is_isolated_to_single_report(self):
        path=self.runtime/'bad.json';path.write_text('{',encoding='utf-8')
        self.assertIn('JSONDecodeError',self.read(path)['error'])

    def test_current_query_status_and_timing_preserved(self):
        path=self.runtime/'calls.json'
        path.write_text(json.dumps([{'id':'X','title':'query','engines':{'B':{'status':'ok','wall_ms':12.5,'row_count':2},'C':{'status':'unsupported'}}}]),encoding='utf-8')
        with patch.object(server,'VERIFY',path),patch.object(server,'EVIDENCE',{'B':[],'C':[]}):
            data=server.api_evidence()
        self.assertEqual(data['B'][0]['data']['rows'][0]['耗时_ms'],12.5)
        self.assertIsNone(data['C'][0]['data']['rows'][0]['耗时_ms'])


if __name__=='__main__':unittest.main()
