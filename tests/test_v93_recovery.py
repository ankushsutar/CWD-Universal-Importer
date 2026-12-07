import unittest
from pathlib import Path
from unittest.mock import MagicMock,patch
import sys
import cwd_importer.importer as m
import cwd_importer.sql_source as ss
import cwd_importer.date_filter as df
from test_sql_source import raw,cfg
from test_v92_views import FAKE,OperationalError,view_config

class RecoveryTests(unittest.TestCase):
    def test_optional_null_with_anchor_required(self):
        s=view_config();s.update(missing_column_policy='null',reset_anchor_fields=['ID'])
        fields,missing=ss.select_fields(s,{'ID':'int','Result':'text'})
        self.assertEqual(missing,['Serial No']);self.assertIn('NULL AS `Serial No`',fields)
        with self.assertRaisesRegex(ValueError,'ID'):ss.select_fields(s,{'Result':'text'})
    def test_active_guard_anchor_cannot_be_null(self):
        s=view_config();s.update(missing_column_policy='null',reset_anchor_fields=['ID']);g=MagicMock();g.fields=['ID','Serial No']
        with self.assertRaisesRegex(ValueError,'Serial No'):ss.select_fields(s,{'ID':'int','Result':'text'},g)
    def test_date_field_required_when_enabled(self):
        s=view_config();s.update(missing_column_policy='null',reset_anchor_fields=['ID'],date_filter={'field':'serial'})
        with self.assertRaisesRegex(ValueError,'Serial No'):ss.select_fields(s,{'ID':'int','Result':'text'})
    def test_replay_preserves_identity_and_default_hash(self):
        s=cfg();self.assertEqual(ss.checkpoint_fingerprint(s),df.fingerprint(s['date_filter']))
        old=m.identity_contract(s);s['replay_token']='new';self.assertEqual(old,m.identity_contract(s))
        db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.fetchone.return_value=(50,None)
        self.assertIsNone(ss.checkpoint(db,s));self.assertEqual(ss.raw_checkpoint(db,s),50)
        c.fetchone.return_value=(50,ss.checkpoint_fingerprint(s));self.assertEqual(ss.checkpoint(db,s),50)
    def test_replay_transaction_writes_hash(self):
        db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.executemany.return_value=1;s=cfg();s['replay_token']='new'
        ss.ingest(db,s,[(1,'A','OK')],None,m.ident,m.row_hash,m.normalize)
        self.assertEqual(c.execute.call_args.args[1],('M.log',1,ss.checkpoint_fingerprint(s)))
    def test_source_timeout_at_query_stage(self):
        db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.execute.side_effect=OperationalError(2013,'lost')
        with patch.dict(sys.modules,{'pymysql':FAKE}),patch.object(ss,'connect',return_value=db):
            with self.assertRaisesRegex(ss.SourceUnavailable,'start snapshot'):ss.page(view_config(),None,Path('.'))
        db.close.assert_called_once()
    def test_config_validation(self):
        r=raw();e=r['tables'][0];e.update(read_timeout_seconds=60,log_progress=True,replay_token='one',missing_column_policy='null',required_columns=['ID'])
        s=ss.config(r,e,m.ident,m.SOURCE_ID);self.assertEqual(s['read_timeout_seconds'],60);self.assertTrue(s['log_progress'])
        e['read_timeout_seconds']=0
        with self.assertRaisesRegex(ValueError,'read_timeout_seconds'):ss.config(r,e,m.ident,m.SOURCE_ID)
    def test_page_optional_field_null_projection(self):
        s=view_config();s.update(missing_column_policy='null',reset_anchor_fields=['ID']);db=MagicMock();c=db.cursor.return_value.__enter__.return_value
        c.fetchone.side_effect=[('VIEW',),None];c.fetchall.side_effect=[[('ID','int'),('Result','text')],[(1,None,'OK')]];d={}
        with patch.dict(sys.modules,{'pymysql':FAKE}),patch.object(ss,'connect',return_value=db):self.assertEqual(ss.page(s,None,Path('.'),diagnostic=d),[(1,None,'OK')])
        self.assertEqual(d['missing_optional_fields'],['Serial No']);self.assertIn('NULL AS `Serial No`',c.execute.call_args.args[0])
