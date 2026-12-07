import json, sys, tempfile, unittest
from pathlib import Path
from unittest.mock import MagicMock,patch
import cwd_importer.importer as m
import cwd_importer.sql_source as ss
from test_v92_views import FAKE

RAW={'id':'AUTO','type':'mysql','connection':{'host':'machine','database':'db','user':'reader','password_env':'PW'}}
COLS=[('DBBoardID','bigint unsigned','NO'),('Board Name','varchar(50)','YES'),('Image','longblob','YES'),('TestTime','datetime','YES')]
def ix(col='DBBoardID',name='PRIMARY',unique=0,seq=1):return ('t',unique,name,seq,col,'A',1,None)
def cfg(entry='t_boards'):return ss.config(RAW,entry,m.ident,m.SOURCE_ID)
def resolve(entry='t_boards',cols=COLS,indexes=None):
    db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.fetchone.return_value=('BASE TABLE',);c.fetchall.side_effect=[cols,indexes if indexes is not None else [ix()]]
    with patch.dict(sys.modules,{'pymysql':FAKE}),patch.object(ss,'connect',return_value=db):
        return ss.resolve_auto(cfg(entry),Path('.'),m.ident,m.SOURCE_ID)
class AutoTests(unittest.TestCase):
    def test_name_only_config(self):
        s=cfg();self.assertEqual((s['id'],s['table'],s['source_table'],s['sync_mode']),('AUTO.t_boards','t_boards','t_boards','full_scan'));self.assertTrue(s['auto_schema'])
    def test_config_load_and_duplicate_dest(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'Auto.json';p.write_text(json.dumps(dict(RAW,tables=['t_boards','t_faults'])));a,e=m.machine_configs(d);self.assertFalse(e);self.assertEqual(len(a),2)
            p.write_text(json.dumps(dict(RAW,tables=['t_boards','t_boards'])));a,e=m.machine_configs(d);self.assertFalse(a);self.assertEqual(len(e),2)
    def test_discovery_names_binary_key(self):
        s=resolve();self.assertEqual(s['columns'],{r[0]:r[0] for r in COLS});self.assertEqual(s['cursor_column'],'DBBoardID');self.assertEqual(s['binary_columns'],['Image']);self.assertEqual(ss.column_type(s,'Image'),'LONGBLOB');self.assertEqual(ss.column_ident(s,'Board Name',m.ident),'`Board Name`')
    def test_unique_index_fallback(self):
        s=resolve(indexes=[ix('DBBoardID','UQ')]);self.assertEqual(s['key_columns'],['DBBoardID'])
    def test_nonunique_composite_nullable_rejected(self):
        for cols,indexes in [(COLS,[ix(unique=1)]),(COLS,[ix(),ix('Board Name',seq=2)]),([('DBBoardID','int','YES')]+COLS[1:],[ix(name='UQ')])]:
            with self.assertRaisesRegex(ValueError,'no safe cursor'):resolve(cols=cols,indexes=indexes)
    def test_date_policy_after_discovery(self):
        s=resolve({'source_table':'t_boards','date_filter':{'field':'TestTime','from_date':'2025-11-01'}});self.assertEqual(s['date_filter']['from_date'],'2025-11-01')
        with self.assertRaisesRegex(ValueError,'mapped destination'):resolve({'source_table':'t_boards','date_filter':{'field':'missing','from_date':'2025-11-01'}})
    def test_reserved_name_rejected(self):
        with self.assertRaisesRegex(ValueError,'reserved'):resolve(cols=COLS+[('_cwd_hash','blob','YES')])
    def test_identity_stable_on_added_field(self):
        s=resolve();t=resolve(cols=COLS+[('new_field','text','YES')]);self.assertEqual(m.identity_contract(s),m.identity_contract(t))
    def test_auto_page_all_fields(self):
        s=resolve();db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.fetchall.side_effect=[COLS,[ix()],[(1,'A',b'\xff','2025-11-01 01:44:44')]]
        with patch.dict(sys.modules,{'pymysql':FAKE}),patch.object(ss,'connect',return_value=db): rows=ss.page(s,None,Path('.'))
        self.assertEqual(len(rows),1);self.assertIn('`Board Name`,`Image`,`TestTime`',c.execute.call_args.args[0]);db.close.assert_called_once()
    def test_schema_race_rejected(self):
        s=resolve();db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.fetchall.return_value=COLS[:-1]
        with patch.dict(sys.modules,{'pymysql':FAKE}),patch.object(ss,'connect',return_value=db):
            with self.assertRaisesRegex(ValueError,'schema changed'):ss.page(s,None,Path('.'))
    def test_ingest_bytes_and_rollback(self):
        s=resolve();db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.executemany.return_value=1
        rows=[(1,'A',b'\x00\xff','2025-11-01 01:44:44')]
        self.assertEqual(ss.ingest(db,s,rows,None,m.ident,m.row_hash,m.normalize),(1,1));self.assertIn(b'\x00\xff',c.executemany.call_args.args[1][0]);self.assertIn('`Board Name`',c.executemany.call_args.args[0]);db.commit.assert_called_once()
        db.reset_mock();c.execute.side_effect=RuntimeError('checkpoint error')
        with self.assertRaises(RuntimeError):ss.ingest(db,s,rows,None,m.ident,m.row_hash,m.normalize)
        db.rollback.assert_called_once();db.commit.assert_not_called()
    def test_create_auto_schema(self):
        s=resolve();db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.fetchone.side_effect=[None,None,None]
        c.fetchall.return_value=[('_cwd_hash','binary(32)','NO','PRI'),*[(k,'longtext','YES','') for k in ('_cwd_file','_cwd_sheet','_cwd_row','_cwd_imported_utc','DBBoardID','Board Name','TestTime')],('Image','longblob','YES','')]
        m.MySQLStore(db).prepare(s);q='\n'.join(x.args[0] for x in c.execute.call_args_list);self.assertIn('`Image` LONGBLOB NULL',q);self.assertIn('`Board Name` LONGTEXT NULL',q)
    def test_old_mapping_contract_unchanged(self):
        from test_sql_source import cfg as old
        s=old();self.assertFalse(s.get('auto_schema'));self.assertEqual(s['columns']['Serial No'],'serial')

import os
@unittest.skipUnless(os.environ.get('CWD_TEST_MYSQL')=='1','Requires disposable MySQL test service')
class AutoLiveTests(unittest.TestCase):
    def test_auto_copy_native_values_and_added_columns(self):
        import pymysql
        host=os.environ.get('MYSQL_HOST','mysql'); user=os.environ['MYSQL_USER']; password=os.environ['MYSQL_PASSWORD']
        db=pymysql.connect(host=host,user=user,password=password,database='cwd_test',autocommit=False,binary_prefix=True,charset='utf8mb4')
        try:
            with db.cursor() as c:
                c.execute('CREATE TABLE v96_auto_src (id BIGINT PRIMARY KEY, `Board Name` VARCHAR(50), image BLOB, TestTime DATETIME) ENGINE=InnoDB')
                c.execute('INSERT INTO v96_auto_src VALUES (%s,%s,%s,%s)',(1,'test',b'\x00\xff','2025-11-01 01:44:44'))
            db.commit(); store=m.MySQLStore(db);store.init();ss.init(db)
            raw={'id':'V96LIVE','connection':{'host':host,'database':'cwd_test','user':user,'password_env':'MYSQL_PASSWORD'}}
            entry={'source_table':'v96_auto_src','table':'v96_auto_copy'}
            def cycle():
                s=ss.resolve_auto(ss.config(raw,entry,m.ident,m.SOURCE_ID),Path('/nonexistent'),m.ident,m.SOURCE_ID)
                store.prepare(s); last=ss.checkpoint(db,s); rows=ss.page(s,last,Path('/nonexistent'))
                return ss.ingest(db,s,rows,last,m.ident,m.row_hash,m.normalize)
            self.assertEqual(cycle(),(1,1));self.assertEqual(cycle(),(0,0));self.assertEqual(cycle(),(1,0))
            with db.cursor() as c:
                c.execute('ALTER TABLE v96_auto_src ADD COLUMN Extra INT');c.execute('UPDATE v96_auto_src SET Extra=17 WHERE id=1')
            db.commit();cycle();cycle()
            with db.cursor() as c:
                c.execute('SELECT id,`Board Name`,image,TestTime,Extra FROM v96_auto_copy');self.assertEqual(c.fetchall(),(('1','test',b'\x00\xff','2025-11-01 01:44:44','17'),))
        finally: db.close()
