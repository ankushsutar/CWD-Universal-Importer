import json, tempfile, unittest, sys, types
from pathlib import Path
from unittest.mock import MagicMock,patch
import cwd_importer.importer as m
import cwd_importer.sql_source as ss
def raw(mode='incremental'):
    return {'id':'M','type':'mysql','connection':{'host':'machine','database':'mes','user':'reader','password_env':'PW'},'tables':[{'id':'log','table':'log_copy','source_table':'Log','cursor_column':'ID','sync_mode':mode,'columns':{'ID':'source_id','Serial No':'serial','Result':'result'}},{'id':'master','table':'master_copy','source_table':'Master','cursor_column':'ID','columns':{'ID':'source_id','Name':'name'}}]}
def cfg(mode='incremental'):
    r=raw(mode);return ss.config(r,r['tables'][0],m.ident,m.SOURCE_ID)
def write(db,s,rows,last): return ss.ingest(db,s,rows,last,m.ident,m.row_hash,m.normalize)
class Tests(unittest.TestCase):
    def test_multiple_tables_and_bad_table_isolated(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'machine.json';r=raw();p.write_text(json.dumps(r));a,e=m.machine_configs(d);self.assertEqual(len(a),2);self.assertFalse(e)
            r['tables'][0]['columns']['Result']='serial';p.write_text(json.dumps(r));a,e=m.machine_configs(d);self.assertEqual(len(a),1);self.assertEqual(len(e),1)
    def test_checkpoint_atomic(self):
        db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.executemany.return_value=2;s=cfg()
        self.assertEqual(write(db,s,[(11,'001','OK'),(15,'','NG')],10),(2,2));self.assertEqual(c.execute.call_args.args[1],('M.log',15));self.assertEqual(c.executemany.call_args.args[1][1][-2],'');db.commit.assert_called_once()
    def test_rollback(self):
        db=MagicMock();db.cursor.return_value.__enter__.return_value.execute.side_effect=RuntimeError('checkpoint failure')
        with self.assertRaises(RuntimeError):write(db,cfg(),[(1,'a','OK')],None)
        db.rollback.assert_called_once();db.commit.assert_not_called()
    def test_bad_cursor(self):
        db=MagicMock()
        with self.assertRaisesRegex(ValueError,'strictly increasing'):write(db,cfg(),[(1,'a','OK')],1)
        db.commit.assert_not_called()
    def test_full_scan_upsert_and_reset(self):
        db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.executemany.return_value=2;s=cfg('full_scan');write(db,s,[(1,'a','OK')],None);self.assertIn('`result`=VALUES(`result`)',c.executemany.call_args.args[0]);write(db,s,[],1);self.assertEqual(c.execute.call_args.args[1],('M.log',None))
    def test_selected_fields_query(self):
        db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.fetchall.side_effect=[[(None,None,'PRIMARY',1,'ID')],[('ID','bigint unsigned'),('Serial No','varchar(20)'),('Result','varchar(20)'),('Unused','text')],[(5,'x','OK')]]
        fake=types.SimpleNamespace(err=types.SimpleNamespace(OperationalError=type('Op',(Exception,),{}),InterfaceError=type('Int',(Exception,),{})))
        with patch.dict(sys.modules,{'pymysql':fake}),patch.object(ss,'connect',return_value=db):self.assertEqual(ss.page(cfg(),4,Path('.')),[(5,'x','OK')])
        self.assertEqual(c.execute.call_args.args,('SELECT `ID`,`Serial No`,`Result` FROM `Log` WHERE `ID`>%s ORDER BY `ID` LIMIT %s',(4,500)));db.close.assert_called_once()
    def test_hourly_warning(self):
        log=MagicMock();w=ss.SourceWarnings(log)
        with patch.object(ss.time,'monotonic') as t:
            t.return_value=100;w.warn('offline','x');self.assertFalse(w.ready('offline'));self.assertTrue(w.ready('other'));t.return_value=160;self.assertTrue(w.ready('offline'));w.warn('offline','y');t.return_value=3699;w.warn('offline','z');self.assertEqual(log.call_count,1);t.return_value=3700;w.warn('offline','z');self.assertEqual(log.call_count,2);w.recovered('offline');self.assertTrue(w.ready('offline'))
    def test_offline_share_next_machine_continues(self):
        db=MagicMock();db.cursor.return_value.__enter__.return_value.fetchone.return_value=(1,);s=cfg();w=ss.SourceWarnings(MagicMock())
        with patch.object(m,'connect',return_value=(db,'lock')),patch.object(m,'MySQLStore'),patch.object(m,'files_for',side_effect=OSError('offline')),patch.object(ss,'init'),patch.object(ss,'checkpoint',return_value=None),patch.object(ss,'page',return_value=[]),patch.object(ss,'ingest',return_value=(0,0)) as ingest:
            m.poll({'sources':[{'id':'offline'},s]}, {}, w);ingest.assert_called_once();self.assertFalse(w.ready('offline'))
    def test_identity_and_required_cursor(self):
        self.assertNotEqual(m.identity_contract(cfg()),m.identity_contract(cfg('full_scan')));r=raw();del r['tables'][0]['columns']['ID']
        with self.assertRaisesRegex(ValueError,'Map cursor'):ss.config(r,r['tables'][0],m.ident,m.SOURCE_ID)
