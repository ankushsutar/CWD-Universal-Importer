import unittest, sqlite3, sys
from pathlib import Path
from unittest.mock import MagicMock, patch
import cwd_importer.importer as m
import cwd_importer.sql_source as ss
from test_v96_auto import resolve, ix
from test_v92_views import FAKE

COLS=[('DBBoardID','int(11)','NO'),('SubBoardID','int(11)','NO'),('ComponentID','int(11)','NO'),('ReportResult','int(11)','NO'),('ConfirmResultStr','varchar(64)','NO')]
IX=[ix('DBBoardID'),ix('SubBoardID',seq=2),ix('ComponentID',seq=3),ix('DBBoardID','fault_date_prj',unique=1)]
def config(**kw):
    return resolve({'source_table':'t_faults','batch_size':2,**kw},cols=COLS,indexes=IX)

class CompositeTests(unittest.TestCase):
    def test_discovery(self):
        s=config();self.assertEqual(s['key_columns'],['DBBoardID','SubBoardID','ComponentID']);self.assertEqual(s['cursor_column'],'DBBoardID');self.assertEqual(s['cursor_validation'],'grouped_integer');self.assertEqual(s['columns'],{c[0]:c[0] for c in COLS})
    def test_index_order_and_bad_index(self):
        schema={r[0]:r for r in COLS}; self.assertEqual(ss.composite_integer_keys(schema,list(reversed(IX))),[('DBBoardID','SubBoardID','ComponentID')]);self.assertFalse(ss.composite_integer_keys(schema,[ix('DBBoardID'),ix('SubBoardID',seq=3)]));self.assertFalse(ss.composite_integer_keys(schema,[ix('DBBoardID',unique=1),ix('SubBoardID',unique=1,seq=2)]))
    def test_incremental_blocked(self):
        with self.assertRaisesRegex(ValueError,'require full_scan'):config(sync_mode='incremental')
    def test_hashes_distinct_and_updates_stable(self):
        s=config(); db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.executemany.return_value=3
        rows=[(6608,1,101,1,'NG'),(6608,1,102,1,'NG'),(6608,2,101,1,'NG')]
        ss.ingest(db,s,rows,None,m.ident,m.row_hash,m.normalize)
        hashes=[r[0] for r in c.executemany.call_args.args[1]];self.assertEqual(len(set(hashes)),3)
        ss.ingest(db,s,[(6608,1,101,0,'OK')],None,m.ident,m.row_hash,m.normalize)
        self.assertEqual(c.executemany.call_args.args[1][0][0],hashes[0]);self.assertIn('`ConfirmResultStr`=VALUES',c.executemany.call_args.args[0])
    def test_duplicate_composite_rollback(self):
        s=config();db=MagicMock();row=(6608,1,101,1,'NG')
        with self.assertRaisesRegex(ValueError,'repeated composite'):ss.ingest(db,s,[row,row],None,m.ident,m.row_hash,m.normalize)
        db.rollback.assert_called_once();db.commit.assert_not_called()
    def test_checkpoint_rollback(self):
        db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.execute.side_effect=RuntimeError('failure')
        with self.assertRaises(RuntimeError):ss.ingest(db,config(),[(1,1,1,0,'OK')],None,m.ident,m.row_hash,m.normalize)
        db.rollback.assert_called_once();db.commit.assert_not_called()
    def test_grouped_page_auto(self):
        s=config();db=MagicMock();c=db.cursor.return_value.__enter__.return_value
        rows=[(6608,1,101,1,'NG'),(6608,1,102,1,'NG'),(6608,2,101,1,'NG'),(6608,2,102,1,'NG')]
        c.fetchall.side_effect=[COLS,IX,rows[:3],rows]
        with patch.dict(sys.modules,{'pymysql':FAKE}),patch.object(ss,'connect',return_value=db): self.assertEqual(ss.page(s,None,Path('.')),rows)
        self.assertEqual(c.execute.call_args.args[1],(6608,5001));self.assertTrue(any('CONSISTENT SNAPSHOT' in a.args[0] for a in c.execute.call_args_list))
    def test_index_removed_blocks_page(self):
        db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.fetchall.side_effect=[COLS,[IX[-1]]]
        with patch.dict(sys.modules,{'pymysql':FAKE}),patch.object(ss,'connect',return_value=db):
            with self.assertRaisesRegex(ValueError,'no longer uniquely indexed'):ss.page(config(),None,Path('.'))
    def test_schema_add_identity_stable(self):
        s=config(); t=resolve({'source_table':'t_faults'},cols=COLS+[('NewField','int','YES')],indexes=IX);self.assertEqual(m.identity_contract(s),m.identity_contract(t))
