import datetime as dt, json, threading, unittest
from unittest.mock import MagicMock,patch
from urllib.request import urlopen
from http.server import ThreadingHTTPServer
from cwd_importer import date_scan
from cwd_importer import pull_api
from cwd_importer import importer
from cwd_importer import web_console
from cwd_importer import journal
class DateOnly(unittest.TestCase):
    def cfg(self):
        return dict(id='M.test',source_table='boards',table='boards_copy',columns={'ID':'ID','TestTime':'TestTime'},cursor_column='ID',key_columns=['ID'],dedup_mode='content',sync_mode='full_scan',batch_size=500,date_filter={'field':'TestTime','source':'column','from_date':'2026-12-01'},connection={'database':'mes'})
    def test_query_no_id_cutoff(self):
        c=MagicMock();c.fetchall.return_value=[('ID','int'),('TestTime','datetime')]
        sql,args,field,_=date_scan.prepare_query(self.cfg(),c,100000)
        self.assertIn('WHERE src.`TestTime`>=%s',sql);self.assertNotIn('`ID`>',sql);self.assertEqual(args,('2026-12-01',500,100000));self.assertEqual(field,'TestTime')
    def test_invalid_date_type_blocks(self):
        c=MagicMock();c.fetchall.return_value=[('ID','int'),('TestTime','varchar(20)')]
        with self.assertRaises(ValueError): date_scan.prepare_query(self.cfg(),c,0)
    def test_fault_date_join(self):
        s=self.cfg();s['columns']={'ID':'ID','CWD_BoardEventTime':'CWD_BoardEventTime'};s['date_filter']['field']='CWD_BoardEventTime';s['date_join']={'table':'boards','local_key':'ID','remote_key':'ID','field':'TestTime'};s['source_table']='faults';c=MagicMock();c.fetchall.side_effect=[[('ID','int')],[('ID','int','NO'),('TestTime','datetime','YES')],[('boards',0,'PRIMARY',1,'ID',None,None,None)]]
        sql,args,_,_=date_scan.prepare_query(s,c,0);self.assertIn('LEFT JOIN `boards` AS board',sql);self.assertIn('WHERE board.`TestTime`>=%s',sql);self.assertEqual(args,('2026-12-01',500,0))
    def test_lower_id_and_reset_identity(self):
        s=self.cfg();a={'ID':'1','TestTime':'2026-12-01 10:00:00'};b=dict(a,TestTime='2026-12-05 10:00:00');args=(importer.row_hash,'boards',importer.normalize)
        h1=date_scan.event_identity(s,a,*args);h2=date_scan.event_identity(s,b,*args);self.assertEqual(h1[0],h2[0]);self.assertNotEqual(h1[1],h2[1])
        db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.fetchall.return_value=[];c.executemany.return_value=2
        self.assertEqual(date_scan.ingest(db,s,[(1000,dt.datetime(2026,12,1)),(1,dt.datetime(2026,12,5))],900,importer.ident,importer.row_hash,importer.normalize),(2,2));self.assertEqual(c.execute.call_args.args[1][1],0)
    def test_legacy_id_reused_for_same_timestamp_only(self):
        s=self.cfg();rec={'ID':'1','TestTime':'2026-12-01 00:00:00'};legacy=importer.row_hash(s,rec,'','',0);db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.fetchall.return_value=[(legacy,rec['TestTime'])];c.executemany.return_value=1
        date_scan.ingest(db,s,[(1,dt.datetime(2026,12,1))],0,importer.ident,importer.row_hash,importer.normalize);self.assertEqual(c.executemany.call_args.args[1][0][0],legacy)
    def test_migration_checkpoint(self):
        db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.fetchone.return_value=(100000,b'old');self.assertEqual(date_scan.checkpoint(db,self.cfg()),0)

class Pull(unittest.TestCase):
    def test_local_path(self):
        self.assertEqual(pull_api.path_for('http://10.0.0.5:8032/data/erp'),'/data/erp');self.assertRaises(ValueError,pull_api.path_for,'https://external/api/send')
    def test_cursor(self):
        t=pull_api.encode_cursor(1,2,'M','BACKFILL',b'a'*32,123);self.assertEqual(pull_api.decode_cursor(t,1,2,'M'),('BACKFILL',b'a'*32,123));self.assertRaises(ValueError,pull_api.decode_cursor,t,1,3,'M')
    def test_snapshot_then_live_read_only(self):
        db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.fetchone.side_effect=[(1,1,None,500,1),('M','table',json.dumps({'field':'TestTime','source':'column'})),(10,)];c.fetchall.side_effect=[[('M.test',)],[(b'a'*32,'2026-12-05')]];c.description=[('_cwd_hash',),('TestTime',)]
        with patch('cwd_importer.journal.db') as mock:
            mock.return_value.__enter__.return_value=db;page=pull_api.query('/data/erp','source=M.test')
        self.assertEqual(page['record_count'],1);self.assertTrue(page['has_more']);self.assertEqual(page['phase'],'LIVE');self.assertTrue(all(call.args[0].startswith('SELECT') for call in c.execute.call_args_list))
        c.reset_mock();c.fetchone.side_effect=[(1,1,None,500,1),('M','table','{}')];c.fetchall.side_effect=[[('M.test',)],[(11,None,json.dumps({'record_id':'a','data':{}}))]]
        with patch('cwd_importer.journal.db') as mock:
            mock.return_value.__enter__.return_value=db;page2=pull_api.query('/data/erp','source=M.test&cursor='+page['next_cursor'])
        self.assertEqual(page2['records'][0]['sequence'],11);self.assertFalse(page2['has_more'])
    def test_actual_http_get(self):
        server=ThreadingHTTPServer(('127.0.0.1',0),web_console.Handler);t=threading.Thread(target=server.serve_forever,daemon=True);t.start()
        try:
            with patch('cwd_importer.pull_api.query',return_value={'mode':'pull','sources':['M']}) as query:
                with urlopen(f'http://127.0.0.1:{server.server_port}/data/erp') as r:self.assertEqual(json.load(r)['mode'],'pull')
                query.assert_called_once_with('/data/erp','')
        finally:server.shutdown();server.server_close();t.join()
