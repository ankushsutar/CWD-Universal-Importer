import unittest, sqlite3
from unittest.mock import MagicMock
import cwd_importer.importer as m
import cwd_importer.sql_source as ss
from test_sql_source import raw, cfg

def group_config():
    r=raw('full_scan');e=r['tables'][0];e.update(source_type='view',cursor_validation='grouped_integer',batch_size=2,max_group_rows=5)
    return ss.config(r,e,m.ident,m.SOURCE_ID)

class GroupTests(unittest.TestCase):
    def test_identity(self):
        s=group_config();self.assertEqual(s['key_columns'],[]);self.assertNotEqual(ss.contract(s,m.digest),ss.contract(cfg('full_scan'),m.digest))
    def test_requires_full_scan(self):
        r=raw();e=r['tables'][0];e.update(source_type='view',cursor_validation='grouped_integer')
        with self.assertRaisesRegex(ValueError,'requires full_scan'):ss.config(r,e,m.ident,m.SOURCE_ID)
    def test_cut_before_group(self):
        c=MagicMock();self.assertEqual(ss.grouped_page(c,'t','id','id,x',[(1,'a'),(2,'b'),(2,'c')],0,None,2,5),[(1,'a')]);c.execute.assert_not_called()
    def test_expand_group(self):
        c=MagicMock();rows=[(2,'a'),(2,'b'),(2,'c'),(2,'d')];c.fetchall.return_value=rows
        self.assertEqual(ss.grouped_page(c,'t','id','id,x',rows[:3],0,1,2,5),rows);self.assertEqual(c.execute.call_args.args[1],(2,6))
    def test_group_overflow(self):
        c=MagicMock();c.fetchall.return_value=[(2,x) for x in range(6)]
        with self.assertRaisesRegex(ValueError,'exceeds'):ss.grouped_page(c,'t','id','id,x',[(2,0),(2,1),(2,2)],0,1,2,5)
    def test_invalid_cursors(self):
        for rows in ([(None,)],[(2,),(1,)],[(1,),(1,)]):
            with self.assertRaises(ValueError):ss.validate_group_rows(rows,0,1)
    def test_hash_and_rescan(self):
        s=group_config();db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.executemany.return_value=3
        ss.ingest(db,s,[(1,'R1','NG'),(1,'R2','NG'),(1,'R1','NG')],None,m.ident,m.row_hash,m.normalize)
        hashes=[r[0] for r in c.executemany.call_args.args[1]];self.assertNotEqual(hashes[0],hashes[1]);self.assertEqual(hashes[0],hashes[2]);self.assertEqual(c.execute.call_args.args[1],('M.log',1))
        ss.ingest(db,s,[],1,m.ident,m.row_hash,m.normalize);self.assertEqual(c.execute.call_args.args[1],('M.log',None))
    def test_rollback(self):
        db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.execute.side_effect=RuntimeError('checkpoint')
        with self.assertRaises(RuntimeError):ss.ingest(db,group_config(),[(1,'R1','NG'),(1,'R2','NG')],None,m.ident,m.row_hash,m.normalize)
        db.rollback.assert_called_once();db.commit.assert_not_called()
    def test_sql_paging(self):
        conn=sqlite3.connect(':memory:');conn.execute('create table t (id integer,x text)');data=[(1,'a'),(2,'b'),(2,'c'),(2,'d'),(3,'e'),(3,'f'),(4,'g')];conn.executemany('insert into t values (?,?)',data)
        class Cursor:
            def execute(self,sql,params):self.c=conn.execute(sql.replace('%s','?'),params)
            def fetchall(self):return self.c.fetchall()
        c=Cursor();last=0;received=[]
        while True:
            rows=conn.execute('select id,x from t where id>? order by id limit 3',(last,)).fetchall()
            if not rows:break
            page=ss.grouped_page(c,'t','id','id,x',rows,0,last,2,5);received.extend(page);last=page[-1][0]
        self.assertCountEqual(received,data);conn.close()
