import unittest
from unittest.mock import patch
import cwd_importer.reporting_api as a
class TestReportingSender(unittest.TestCase):
    def test_http_and_https_supported(self):
        for url in ('ftp://mumbai.example/api/manufacturing/ingest','http://mumbai.example:99999/api/manufacturing/ingest','https://mumbai.example/api/anything','https://user:pw@mumbai.example/api/manufacturing/ingest','https://mumbai.example/api/manufacturing/ingest?key=abc'):
            with self.assertRaises(ValueError):a.validate_url(url)
        self.assertEqual(a.validate_url('https://mumbai.example/api/manufacturing/ingest'),'https://mumbai.example/api/manufacturing/ingest')
        self.assertEqual(a.validate_url('http://122.170.117.56:50000/api/manufacturing/ingest'),'http://122.170.117.56:50000/api/manufacturing/ingest')
    def test_ack_and_recovery(self):
        cfg={'url':'https://mumbai.example/api/manufacturing/ingest','api_key':'key','enabled':True,'export':{'revision':1}}
        saved={'A':None};sent=[];lost=[True]
        def query(path,q):
            from urllib.parse import parse_qs
            if not q:return {'sources':['A'],'batch_size':5}
            cursor=parse_qs(q).get('cursor',[None])[0]
            return {'source_id':'A','next_cursor':'one' if cursor is None else 'two','record_count':1 if cursor is None else 0,'has_more':cursor is None}
        def post(url,key,p):
            if p['action']=='manifest':return {'ok':True,'cursors':dict(saved)}
            self.assertEqual(p['cursor'],saved['A']);saved['A']=p['page']['next_cursor'];sent.append(saved['A'])
            if lost[0]:lost[0]=False;raise OSError('lost response after commit')
            return {'ok':True,'next_cursor':saved['A']}
        with patch.object(a,'read_config',return_value=cfg),patch.object(a.pull_api,'query',side_effect=query),patch.object(a,'request',side_effect=post):
            self.assertTrue(a.send_cycle(cfg)[2]);self.assertEqual(saved['A'],'one')
            self.assertFalse(a.send_cycle(cfg)[2]);self.assertEqual(sent,['one','two'])
