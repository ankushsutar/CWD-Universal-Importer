"""Opt-in integration test. Run ONLY against the disposable cwd_test database."""
import os
import tempfile
import unittest
from pathlib import Path
import cwd_importer.importer as m
import cwd_importer.sql_source as ss
@unittest.skipUnless(os.environ.get('CWD_TEST_MYSQL') == '1', 'Requires disposable MySQL test service')
class LiveMySQLTests(unittest.TestCase):
    def test_file_and_sql_transactions(self):
        import pymysql
        host=os.environ.get('MYSQL_HOST','mysql'); password=os.environ['MYSQL_PASSWORD']; user=os.environ['MYSQL_USER']
        db=pymysql.connect(host=host,user=user,password=password,database='cwd_test',autocommit=False,binary_prefix=True,charset='utf8mb4')
        try:
            store=m.MySQLStore(db); store.init(); ss.init(db)
            with db.cursor() as c:
                c.execute('CREATE TABLE source_fixture (id BIGINT UNSIGNED PRIMARY KEY, result VARCHAR(30)) ENGINE=InnoDB')
                c.execute("INSERT INTO source_fixture VALUES (1,'OK'),(2,'NG')")
            db.commit()
            with tempfile.TemporaryDirectory() as tmp:
                s=m.validate_config({'sources':[{'id':'file_test','table':'file_copy','path':tmp,'columns':{'SN':'serial','Result':'result'}}]},Path(tmp))['sources'][0]
                store.prepare(s); f=Path(tmp)/'daily.csv'; f.write_text('SN,Result\n001,OK\n')
                self.assertEqual(store.ingest(s,f,m.signature(f),2),(1,1))
                f.write_text('SN,Result\n001,OK\n002,NG\n'); self.assertEqual(store.ingest(s,f,m.signature(f),2),(2,1))
                f.write_text('SN,Result\n003,OK\n004\n')
                with self.assertRaises(ValueError): store.ingest({**s,'tolerant':False},f,m.signature(f),1)
                with db.cursor() as c:
                    c.execute('SELECT COUNT(*) FROM file_copy'); self.assertEqual(c.fetchone()[0],2)
                db.commit()
                self.assertEqual(store.ingest(s,f,m.signature(f),1),(1,1))
                self.assertFalse(store.last_checkpoint)
                f.write_text('SN,Result\n003,OK\n004,NG\n')
                self.assertEqual(store.ingest(s,f,m.signature(f),1),(2,1))
                self.assertTrue(store.last_checkpoint)
                raw={'id':'machine','connection':{'host':host,'database':'cwd_test','user':user,'password_env':'MYSQL_PASSWORD'}}
                for mode in ('incremental','full_scan'):
                    conf=ss.config(raw,{'id':mode,'source_table':'source_fixture','table':mode+'_copy','cursor_column':'id','sync_mode':mode,'columns':{'id':'source_id','result':'result'}},m.ident,m.SOURCE_ID)
                    store.prepare(conf); last=ss.checkpoint(db,conf); self.assertIsNone(last)
                    rows=ss.page(conf,last,Path(tmp)); self.assertEqual(len(rows),2)
                    ss.ingest(db,conf,rows,last,m.ident,m.row_hash,m.normalize); self.assertEqual(ss.checkpoint(db,conf),2)
                    if mode=='full_scan':
                        ss.ingest(db,conf,[],2,m.ident,m.row_hash,m.normalize); self.assertIsNone(ss.checkpoint(db,conf))
                        with db.cursor() as c: c.execute("UPDATE source_fixture SET result='RETEST' WHERE id=1")
                        db.commit(); rows=ss.page(conf,None,Path(tmp)); ss.ingest(db,conf,rows,None,m.ident,m.row_hash,m.normalize)
                        with db.cursor() as c:
                            c.execute("SELECT result FROM full_scan_copy WHERE source_id='1'"); self.assertEqual(c.fetchone()[0],'RETEST')
                        db.commit()
                # Real MySQL date filter, cutoff replay, and checkpoint migration path.
                with db.cursor() as c:
                    c.execute("CREATE TABLE date_fixture (id BIGINT PRIMARY KEY, event_time DATETIME NOT NULL) ENGINE=InnoDB")
                    c.execute("INSERT INTO date_fixture VALUES (1,'2026-11-27 23:59:59'),(2,'2026-11-28 00:00:00'),(3,'2026-11-29 00:00:00')")
                db.commit()
                entry={'id':'date_filter','source_table':'date_fixture','table':'date_copy','cursor_column':'id','columns':{'id':'source_id','event_time':'event_time'},'date_filter':{'field':'event_time','from_date':'28-11-2026'}}
                conf=ss.config(raw,entry,m.ident,m.SOURCE_ID);store.prepare(conf)
                rows=ss.page(conf,ss.checkpoint(db,conf),Path(tmp));self.assertEqual(ss.ingest(db,conf,rows,None,m.ident,m.row_hash,m.normalize)[0],2)
                self.assertEqual(ss.checkpoint(db,conf),3)
                entry['date_filter']['from_date']='27-11-2026';conf=ss.config(raw,entry,m.ident,m.SOURCE_ID)
                self.assertIsNone(ss.checkpoint(db,conf));rows=ss.page(conf,None,Path(tmp));ss.ingest(db,conf,rows,None,m.ident,m.row_hash,m.normalize)
                with db.cursor() as c:
                    c.execute('SELECT COUNT(*) FROM date_copy');self.assertEqual(c.fetchone()[0],3)
                db.commit()
        finally: db.close()
