"""Opt-in real MySQL reset and worker acceptance, disposable cwd_test only."""
import os
import tempfile
import unittest
from pathlib import Path
import multiprocessing as mp
import time
import cwd_importer.importer as m
import cwd_importer.sql_guard as sg
import cwd_importer.sql_source as ss
import cwd_importer.supervisor as sup
from cwd_importer import audit
@unittest.skipUnless(os.environ.get('CWD_TEST_MYSQL')=='1','Requires disposable MySQL test service')
class LiveV8Tests(unittest.TestCase):
    def test_reset_reused_ids_and_atomic_generations(self):
        import pymysql
        host=os.environ.get('MYSQL_HOST','mysql');user=os.environ['MYSQL_USER'];password=os.environ['MYSQL_PASSWORD']
        db=pymysql.connect(host=host,user=user,password=password,database='cwd_test',autocommit=False,binary_prefix=True,charset='utf8mb4')
        try:
            store=m.MySQLStore(db);store.init();ss.init(db);sg.init(db);a=audit.Audit(db);a.init()
            with db.cursor() as c:
                c.execute('CREATE TABLE v8_reset_src (id BIGINT PRIMARY KEY, result VARCHAR(32)) ENGINE=InnoDB');c.execute("INSERT INTO v8_reset_src VALUES (1,'A'),(2,'B')")
            db.commit()
            raw={'id':'v8_reset','connection':{'host':host,'database':'cwd_test','user':user,'password_env':'MYSQL_PASSWORD'}}
            ent={'id':'log','source_table':'v8_reset_src','table':'v8_reset_copy','cursor_column':'id','columns':{'id':'source_id','result':'result'}}
            s=ss.config(raw,ent,m.ident,m.SOURCE_ID);store.prepare(s)
            def cycle(conf):
                last=ss.checkpoint(db,conf);g=sg.Guard(db,conf,ss.raw_checkpoint(db,conf));last=None if g.changed else last
                rows=ss.page(conf,last,Path('/nonexistent'),guard=g);return ss.ingest(db,conf,rows,last,m.ident,m.row_hash,m.normalize,audit=a,guard=g)
            self.assertEqual(cycle(s),(2,2));self.assertEqual(ss.checkpoint(db,s),2)
            with db.cursor() as c: c.execute('TRUNCATE TABLE v8_reset_src');c.execute("INSERT INTO v8_reset_src VALUES (1,'C'),(2,'D'),(3,'E')")
            db.commit()
            with self.assertRaises(sg.ResetDetected):cycle(s)
            self.assertEqual(ss.checkpoint(db,s),2)
            with self.assertRaises(sg.ResetDetected):cycle(s)
            s=ss.config(raw,dict(ent,reset_generation=1),m.ident,m.SOURCE_ID);self.assertEqual(cycle(s),(3,3));self.assertEqual(cycle(s),(0,0));self.assertEqual(ss.checkpoint(db,s),3)
            with db.cursor() as c:
                c.execute('SELECT COUNT(*), COUNT(DISTINCT `_cwd_hash`) FROM v8_reset_copy');self.assertEqual(c.fetchone(),(5,5));c.execute("SELECT COUNT(*) FROM v8_reset_copy WHERE `_cwd_file` LIKE '%#generation=1'");self.assertEqual(c.fetchone()[0],3)
                c.execute("SELECT generation,high_id,blocked_reason FROM _cwd_sql_guard WHERE source_id='v8_reset.log'");self.assertEqual(c.fetchone(),(1,3,None))
            db.commit()
        finally:db.close()
    def test_actual_supervised_workers(self):
        self.assertEqual(os.environ.get('MYSQL_DATABASE'),'cwd_test')
        coord=sup.Coordinator(); slots=[]
        try:
            coord.open()
            with tempfile.TemporaryDirectory() as tmp:
                p=Path(tmp);(p/'day.csv').write_text('SN\n1\n2\n')
                for sid,path in [('v8_parallel_good',p),('v8_parallel_bad',p/'missing')]:
                    s=m.validate_config({'sources':[{'id':sid,'path':str(path),'table':sid+'_copy','columns':{'SN':'serial'}}]},p)['sources'][0]
                    slots.append(sup.Slot(s,mp.get_context('spawn')))
                for slot in slots:slot.start(coord.owner,10)
                results={};until=time.monotonic()+30
                while time.monotonic()<until and len(results)<2:
                    for slot in slots:
                        if slot.source['id'] not in results:
                            result=slot.collect(time.monotonic())
                            if result:results[slot.source['id']]=result;slot.finish(time.monotonic(),result)
                    time.sleep(.05)
                self.assertEqual(results['v8_parallel_good']['status'],'ONLINE');self.assertEqual(results['v8_parallel_bad']['status'],'OFFLINE')
                with coord.conn.cursor() as c:c.execute('SELECT COUNT(*) FROM v8_parallel_good_copy');self.assertEqual(c.fetchone()[0],2)
                coord.conn.commit()
        finally:
            for slot in slots:slot.close()
            coord.close()
