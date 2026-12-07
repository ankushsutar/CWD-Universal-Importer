import json
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch
import cwd_importer.importer as m
import cwd_importer.sql_source as ss
import cwd_importer.sql_guard as sg
from test_sql_source import raw,cfg

class ProgrammingError(Exception): pass
class OperationalError(Exception): pass
class InterfaceError(Exception): pass
FAKE=types.SimpleNamespace(err=types.SimpleNamespace(ProgrammingError=ProgrammingError,OperationalError=OperationalError,InterfaceError=InterfaceError))

def view_config():
    r=raw(); e=r['tables'][0]; e.update(source_type='view',cursor_validation='unique_integer',batch_size=2)
    return ss.config(r,e,m.ident,m.SOURCE_ID)

class ViewTests(unittest.TestCase):
    def test_view_explicit_opt_in(self):
        r=raw();e=r['tables'][0];e['source_type']='view'
        with self.assertRaisesRegex(ValueError,'explicit'): ss.config(r,e,m.ident,m.SOURCE_ID)
        self.assertEqual(view_config()['source_type'],'view')
    def test_existing_identity_stays_compatible(self):
        s=cfg();self.assertEqual(ss.contract(s,m.digest),ss.contract(dict(s,source_type='view'),m.digest))
    def test_legacy_snapshot_fallback(self):
        c=MagicMock();c.execute.side_effect=[None,ProgrammingError(1064,'READ ONLY'),None,None]
        ss.start_snapshot(c,FAKE)
        self.assertEqual(c.execute.call_args.args[0],'START TRANSACTION WITH CONSISTENT SNAPSHOT')
    def test_non_syntax_error_not_hidden(self):
        c=MagicMock();c.execute.side_effect=[None,ProgrammingError(1142,'permission')]
        with self.assertRaises(ProgrammingError):ss.start_snapshot(c,FAKE)
        self.assertEqual(c.execute.call_count,2)
    def test_page_view_validates_lookahead(self):
        db=MagicMock();c=db.cursor.return_value.__enter__.return_value
        c.fetchone.side_effect=[('VIEW',),None]
        c.fetchall.side_effect=[[('ID','bigint'),('Serial No','text'),('Result','text')],[(1,'a','OK'),(2,'b','NG'),(3,'c','OK')]]
        with patch.dict(sys.modules,{'pymysql':FAKE}),patch.object(ss,'connect',return_value=db):
            self.assertEqual(ss.page(view_config(),None,Path('.')),[(1,'a','OK'),(2,'b','NG')])
        self.assertEqual(c.execute.call_args.args[1],(3,));db.close.assert_called_once()
        self.assertFalse(any('SHOW INDEX' in x.args[0] for x in c.execute.call_args_list))
    def test_duplicate_at_page_boundary_not_skipped(self):
        with self.assertRaisesRegex(ValueError,'non-unique'):
            ss.validate_view_page([(1,),(2,),(2,)],0,None,2)
    def test_non_integer_null_and_repeated_ids_rejected(self):
        for rows in ([(None,)], [('1',)],[(2,),(2,)],[(1,)],[ (True,) ]):
            with self.assertRaises(ValueError):ss.validate_view_page(rows,0,1,2)
    def test_view_config_requires_real_view(self):
        db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.fetchone.return_value=('BASE TABLE',)
        with patch.dict(sys.modules,{'pymysql':FAKE}),patch.object(ss,'connect',return_value=db):
            with self.assertRaisesRegex(ValueError,'real MySQL view'):ss.page(view_config(),None,Path('.'))
    def test_view_null_check(self):
        db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.fetchone.side_effect=[('VIEW',),(None,)];c.fetchall.return_value=[('ID','bigint'),('Serial No','text'),('Result','text')]
        with patch.dict(sys.modules,{'pymysql':FAKE}),patch.object(ss,'connect',return_value=db):
            with self.assertRaisesRegex(ValueError,'contains NULL'):ss.page(view_config(),None,Path('.'))
    def test_duplicate_at_checkpoint(self):
        db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.fetchone.return_value=('VIEW',);c.fetchall.side_effect=[[('ID','bigint'),('Serial No','text'),('Result','text')],[(5,),(5,)]]
        with patch.dict(sys.modules,{'pymysql':FAKE}),patch.object(ss,'connect',return_value=db):
            with self.assertRaisesRegex(ValueError,'no longer unique'):ss.page(view_config(),5,Path('.'))
    def test_view_duplicate_anchor_persists_reset_latch(self):
        s=view_config();db=MagicMock();dest=db.cursor.return_value.__enter__.return_value;dest.fetchone.return_value=None;g=sg.Guard(db,s,5)
        source=MagicMock();source.fetchone.return_value=(7,);source.fetchall.return_value=[(5,'a','OK'),(5,'b','NG')]
        with self.assertRaisesRegex(sg.ResetDetected,'no longer unique'):g.inspect(source,'`Log`','`ID`',ss.quote)
        self.assertTrue(g.blocked);self.assertIn('LIMIT 2',source.execute.call_args.args[0])
    def test_bundled_configs(self):
        root=Path(__file__).resolve().parents[1]/'Machine_config';a=json.loads((root/'AOI.json').read_text());self.assertTrue(a['enabled']);self.assertTrue(a['tables'][1]['enabled']);self.assertEqual(a['tables'][0]['source_table'],'selectedboardview')
        for e in a['tables']: ss.config(a,e,m.ident,m.SOURCE_ID)
        f=json.loads((root/'FACEGATE_API.json').read_text());self.assertTrue(f['enabled']);self.assertIsNone(f['api']['end_time']);self.assertEqual(f['api']['window_seconds'],3600)
