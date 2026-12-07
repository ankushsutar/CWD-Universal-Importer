import copy
import datetime as dt
import json
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import MagicMock, patch
from urllib.parse import parse_qs, urlsplit
import cwd_importer.api_source as api
import cwd_importer.importer as m
from cwd_importer import audit
from cwd_importer.sql_source import SourceUnavailable

T=dt.datetime(2026,11,23,18,30)
RAW=json.loads((Path(__file__).resolve().parents[1]/'Machine_config'/'FACEGATE_API.json').read_text())
RAW['enabled']=True
RAW['api']['window_seconds']=300  # fixed unit-test window, independent of deployment settings
ROW={'personId':'10491','time':'2026-11-24 12:00:01 AM','direction':'0','deviceKey':''}


def cfg(**kwargs):
    raw=copy.deepcopy(RAW);raw['api'].update(kwargs)
    return api.config(raw,m.ident,m.SOURCE_ID)


class Handler(BaseHTTPRequestHandler):
    def log_message(self,*args): pass
    def do_POST(self): self.respond()
    def do_GET(self): self.respond()
    def respond(self):
        data=self.rfile.read(int(self.headers.get('Content-Length',0)))
        self.server.received=(self.command,self.path,self.headers.get('Content-Type'),data)
        self.send_response(self.server.status);self.end_headers();self.wfile.write(self.server.payload)


class ApiTests(unittest.TestCase):
    def setUp(self):
        self.server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
        self.server.status=200;self.server.payload=json.dumps({'code':0,'data':[ROW]}).encode()
        self.thread=threading.Thread(target=self.server.serve_forever,daemon=True);self.thread.start()
        self.url=f'http://127.0.0.1:{self.server.server_port}/apiExt/FindRecords'
        self.tmp=tempfile.TemporaryDirectory();self.root=Path(self.tmp.name)
    def tearDown(self):
        self.server.shutdown();self.server.server_close();self.thread.join();self.tmp.cleanup()
    def fetch(self,**kw): return api.fetch(cfg(url=self.url,**kw),T,T+dt.timedelta(seconds=299),self.root)
    def test_form_and_ist(self):
        self.assertEqual(self.fetch(),[ROW]);method,path,typ,body=self.server.received
        self.assertEqual((method,path,typ),('POST','/apiExt/FindRecords','application/x-www-form-urlencoded'))
        self.assertEqual(parse_qs(body.decode()),{'personId':['-1'],'startTime':['2026-11-24 00:00:00'],'endTime':['2026-11-24 00:04:59']})
    def test_json(self):
        self.fetch(encoding='json');self.assertEqual(json.loads(self.server.received[3])['personId'],'-1')
    def test_get(self):
        self.fetch(method='GET');self.assertEqual(parse_qs(urlsplit(self.server.received[1]).query)['personId'],['-1'])
    def test_http_error(self):
        self.server.status=503
        with self.assertRaises(SourceUnavailable): self.fetch()
    def test_bad_status(self):
        self.server.payload=b'{"code":1,"data":[]}'
        with self.assertRaisesRegex(ValueError,'unsuccessful'): self.fetch()
    def test_bad_json(self):
        self.server.payload=b'broken'
        with self.assertRaises(ValueError): self.fetch()
    def test_bad_records_path(self):
        with self.assertRaisesRegex(ValueError,'Missing API response path'): self.fetch(records_path='missing')
    def test_nested_path(self):
        self.server.payload=json.dumps({'code':'0','data':{'records':[ROW]}}).encode()
        self.assertEqual(self.fetch(records_path='data.records',empty_response_keys=None),[ROW])
    def test_max_records(self):
        with self.assertRaisesRegex(ValueError,'record limit'): self.fetch(max_records=1)
    def test_max_bytes(self):
        self.server.payload=b' '*1025
        with self.assertRaisesRegex(ValueError,'byte limit'): self.fetch(max_response_bytes=1024)
    def test_total_mismatch(self):
        self.server.payload=json.dumps({'code':0,'data':[ROW],'total':2}).encode()
        with self.assertRaisesRegex(ValueError,'incomplete'): self.fetch(total_path='total')
    def test_empty(self):
        self.server.payload=b'{"code":0,"data":[]}'
        self.assertEqual(self.fetch(),[])
    def test_facegate_success_without_data(self):
        self.server.payload=json.dumps({'code':0,'msg':'查询成功'}).encode()
        self.assertEqual(self.fetch(),[])
    def test_missing_data_remains_strict_without_opt_in(self):
        self.server.payload=b'{"code":0,"msg":"ok"}'
        with self.assertRaisesRegex(ValueError,'Missing API response path'): self.fetch(empty_response_keys=None)
    def test_missing_data_with_unexpected_payload(self):
        self.server.payload=b'{"code":0,"records":[{}]}'
        with self.assertRaisesRegex(ValueError,'Missing API response path'): self.fetch()
    def test_empty_envelope_error_code(self):
        self.server.payload=b'{"code":1,"msg":"failure"}'
        with self.assertRaisesRegex(ValueError,'unsuccessful'): self.fetch()
    def test_null_data_not_empty(self):
        self.server.payload=b'{"code":0,"data":null}'
        with self.assertRaisesRegex(ValueError,'array'): self.fetch()
    def test_empty_envelope_requires_status(self):
        self.server.payload=b'{"msg":"ok"}'
        with self.assertRaisesRegex(ValueError,'Missing API response path'): self.fetch()
    def test_duplicate_json_keys(self):
        self.server.payload=b'{"code":0,"data":[],"data":[]}'
        with self.assertRaisesRegex(ValueError,'Duplicate'): self.fetch()


class WindowAndTransactionTests(unittest.TestCase):
    def setUp(self):
        self.s=cfg(); self.db=MagicMock(); self.c=self.db.cursor.return_value.__enter__.return_value
        self.c.fetchall.return_value=[];self.c.executemany.return_value=1;self.audit=MagicMock()
    def ingest(self,rows=None):
        return api.ingest(self.db,self.s,[ROW] if rows is None else rows,T,T+dt.timedelta(seconds=299),m.ident,m.row_hash,m.normalize,m.digest,self.audit)
    def test_window_inclusive_overlap(self):
        a=self.s['api']; now=T+dt.timedelta(hours=1)
        self.assertEqual(api.window(a,None,now),(T,T+dt.timedelta(seconds=299)))
        self.assertEqual(api.window(a,T+dt.timedelta(seconds=300),now),(T+dt.timedelta(seconds=270),T+dt.timedelta(seconds=599)))
    def test_caught_up(self): self.assertIsNone(api.window(self.s['api'],T+dt.timedelta(seconds=300),T+dt.timedelta(seconds=303)))
    def test_fixed_end(self):
        a=cfg(end_time='2026-11-24 00:02:00')['api']
        self.assertEqual(api.window(a,None,T+dt.timedelta(hours=1)),(T,T+dt.timedelta(seconds=120)))
        self.assertIsNone(api.window(a,T+dt.timedelta(seconds=121),T+dt.timedelta(hours=1)))
    def test_commit_and_null_optional_fields(self):
        self.assertEqual(self.ingest(),(1,1));self.db.commit.assert_called_once()
        row=self.c.executemany.call_args.args[1][0];self.assertIsNone(row[-1]);self.assertIsNone(row[6]);self.assertEqual(row[5],'10491')
        self.assertEqual(self.c.execute.call_args.args[1][1],T+dt.timedelta(seconds=300))
        self.assertEqual(self.audit.record.call_args.kwargs['seen'],1)
    def test_duplicate_known(self):
        self.ingest();h=self.c.executemany.call_args.args[1][0][0]
        self.c.fetchall.return_value=[(h,)];self.ingest();counts=self.audit.record.call_args.args[3];self.assertEqual((counts.new,counts.known),(0,1))
    def test_db_rollback(self):
        self.c.executemany.side_effect=RuntimeError('db')
        with self.assertRaises(RuntimeError): self.ingest()
        self.db.rollback.assert_called_once();self.db.commit.assert_not_called()
    def test_audit_rollback(self):
        self.audit.record.side_effect=RuntimeError('audit')
        with self.assertRaises(RuntimeError): self.ingest()
        self.db.rollback.assert_called_once();self.db.commit.assert_not_called()
    def test_bad_timestamp_rollback(self):
        with self.assertRaisesRegex(ValueError,'outside requested'): self.ingest([dict(ROW,time='2026-11-25 00:00:00')])
        self.db.rollback.assert_called_once();self.c.executemany.assert_not_called()
    def test_missing_required(self):
        with self.assertRaisesRegex(ValueError,'required API field'): self.ingest([{'time':ROW['time']}])
        self.db.commit.assert_not_called()
    def test_blank_employee_partial_import(self):
        self.assertEqual(self.ingest([dict(ROW,personId=''),ROW]),(1,1))
        self.assertEqual(self.audit.failure.call_args.args[4],1)
        self.assertEqual(self.audit.record.call_args.kwargs['rejected'],1)
        self.assertEqual(self.audit.record.call_args.kwargs['seen'],2)
        self.db.commit.assert_called_once()
    def test_blank_employee_no_audit_rolls_back(self):
        self.audit=None
        with self.assertRaisesRegex(ValueError,'without audit'): self.ingest([dict(ROW,personId='')])
        self.db.rollback.assert_called_once();self.db.commit.assert_not_called()
    def test_blank_employee_strict_default(self):
        self.s['api']['reject_blank_fields']=[]
        with self.assertRaisesRegex(ValueError,'required API value missing'): self.ingest([dict(ROW,personId='')])
        self.db.commit.assert_not_called()
    def test_blank_ledger_failure_rolls_back(self):
        self.audit.failure.side_effect=RuntimeError('ledger')
        with self.assertRaisesRegex(RuntimeError,'ledger'): self.ingest([dict(ROW,personId=''),ROW])
        self.db.rollback.assert_called_once();self.db.commit.assert_not_called()
    def test_blank_employee_with_bad_timestamp_still_rolls_back(self):
        with self.assertRaisesRegex(ValueError,'Invalid API timestamp'): self.ingest([dict(ROW,personId='',time='bad')])
        self.db.commit.assert_not_called()
    def test_empty_checkpoint(self):
        self.assertEqual(self.ingest([]),(0,0));self.db.commit.assert_called_once();self.assertEqual(self.audit.record.call_args.kwargs['seen'],0)
    def test_date_filter(self):
        self.s['date_filter']={'source':'column','field':'punch_time','from_date':'2026-11-25','timezone':'Asia/Kolkata'}
        self.assertEqual(self.ingest(),(0,0));self.assertEqual(self.audit.record.call_args.kwargs['excluded'],1)
    def test_fingerprint_changes_not_identity(self):
        s2=cfg(start_time='2026-11-25 00:00:00');self.assertNotEqual(api.fingerprint(self.s,m.digest),api.fingerprint(s2,m.digest));self.assertEqual(m.identity_contract(self.s),m.identity_contract(s2))
    def test_config_reload(self):
        with tempfile.TemporaryDirectory() as td:
            p=Path(td)/'api.json';p.write_text(json.dumps(RAW));active,issues=m.machine_configs(td);self.assertFalse(issues);self.assertEqual(active['api.json']['type'],'api')
            raw=copy.deepcopy(RAW);raw['enabled']=False;p.write_text(json.dumps(raw));self.assertEqual(m.machine_configs(td),({},{}))
    def test_reject_invalid_overlap(self):
        with self.assertRaises(ValueError): cfg(overlap_seconds=300)
    def test_reject_plain_auth(self):
        with self.assertRaises(ValueError): cfg(headers_env={'Authorization':'API_TOKEN'})

if __name__=='__main__': unittest.main()
