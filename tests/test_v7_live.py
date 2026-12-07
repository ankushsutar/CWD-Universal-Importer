"""Opt-in live MySQL V7 acceptance checks, only against disposable cwd_test."""
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import cwd_importer.importer as m
import cwd_importer.audit as a
import cwd_importer.sql_source as ss
@unittest.skipUnless(os.environ.get('CWD_TEST_MYSQL')=='1','Requires disposable MySQL test service')
class LiveV7Tests(unittest.TestCase):
    def test_v7_audit_replay_and_transactions(self):
        import pymysql
        db=pymysql.connect(host=os.environ.get('MYSQL_HOST','mysql'),user=os.environ['MYSQL_USER'],password=os.environ['MYSQL_PASSWORD'],database='cwd_test',autocommit=False,binary_prefix=True,charset='utf8mb4')
        try:
            store=m.MySQLStore(db);store.init();ss.init(db);audit=a.Audit(db);audit.init();store.audit=audit
            with tempfile.TemporaryDirectory() as tmp:
                p=Path(tmp)/'day.csv'
                s=m.validate_config({'sources':[{'id':'v7_file','table':'v7_file_copy','path':tmp,'columns':{'SN':'serial','Date':'event_time'},'date_filter':{'field':'event_time','from_date':'28-11-2026'}}]},Path(tmp))['sources'][0]
                store.prepare(s)
                p.write_text('SN,Date\nA,28-11-2026\nA,28-11-2026\nB,27-11-2026\nC,bad\n')
                self.assertEqual(store.ingest(s,p,m.signature(p),2),(2,1))
                with db.cursor() as c:
                    c.execute("SELECT status,rows_seen,new_rows,known_rows,date_excluded,rejected_rows FROM _cwd_import_summary WHERE source_id='v7_file'")
                    self.assertEqual(c.fetchone(),('PENDING',4,1,1,1,1));c.execute("SELECT status FROM _cwd_failed_records WHERE source_id='v7_file'");self.assertEqual(c.fetchone()[0],'PENDING')
                db.commit()
                p.write_text('SN,Date\nA,28-11-2026\nA,28-11-2026\nB,27-11-2026\nC,28-11-2026\n')
                with patch.object(audit,'record',side_effect=RuntimeError('simulated audit failure')):
                    with self.assertRaises(RuntimeError):store.ingest(s,p,m.signature(p),2)
                with db.cursor() as c:
                    c.execute('SELECT COUNT(*) FROM v7_file_copy');self.assertEqual(c.fetchone()[0],1)
                    c.execute("SELECT COUNT(*) FROM _cwd_file_state WHERE source_id='v7_file'");self.assertEqual(c.fetchone()[0],0)
                db.commit()
                self.assertEqual(store.ingest(s,p,m.signature(p),2),(3,1));audit.status(s,'ONLINE',success=True)
                with db.cursor() as c:
                    c.execute("SELECT status FROM _cwd_failed_records WHERE source_id='v7_file'");self.assertEqual(c.fetchone()[0],'RESOLVED')
                    c.execute("SELECT new_rows,known_rows,date_excluded,rejected_rows FROM _cwd_import_daily WHERE source_id='v7_file'");self.assertEqual(c.fetchone(),(2,3,2,1))
                    c.execute("SELECT status,last_success_utc FROM _cwd_machine_status WHERE source_id='v7_file'");row=c.fetchone();self.assertEqual(row[0],'ONLINE');self.assertIsNotNone(row[1])
                db.commit()
                raw={'id':'v7_sql','connection':{'host':'mysql','database':'cwd_test','user':os.environ['MYSQL_USER'],'password_env':'MYSQL_PASSWORD'}}
                ent={'id':'log','source_table':'v7_src','table':'v7_sql_copy','cursor_column':'id','columns':{'id':'source_id','Date':'event_time'},'date_filter':{'field':'event_time','from_date':'28-11-2026'}}
                conf=ss.config(raw,ent,m.ident,m.SOURCE_ID);store.prepare(conf)
                rows=[(1,'27-11-2026'),(2,'28-11-2026')];ss.ingest(db,conf,rows,None,m.ident,m.row_hash,m.normalize,audit=audit)
                self.assertEqual(ss.checkpoint(db,conf),2)
                with self.assertRaises(ValueError):ss.ingest(db,conf,[(3,'bad')],2,m.ident,m.row_hash,m.normalize,audit=audit)
                self.assertEqual(ss.checkpoint(db,conf),2)
                ss.ingest(db,conf,[(3,'29-11-2026')],2,m.ident,m.row_hash,m.normalize,audit=audit)
                self.assertEqual(ss.checkpoint(db,conf),3)
        finally: db.close()
