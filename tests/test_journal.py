import copy, datetime as dt, json, tempfile, threading, unittest
from pathlib import Path
from unittest.mock import patch, MagicMock
from cwd_importer import importer
from cwd_importer import journal
from cwd_importer import web_console
class V10Tests(unittest.TestCase):
    def test_date_override_preserves_identity(self):
        with patch.dict('os.environ',{'CWD_CONTAINER':'1'}):
            sources,errors=importer.machine_configs(Path('Machine_config'))
            self.assertFalse(errors)
            originals={s['id']:s for s in sources.values()}
            active,errors=importer.machine_configs(Path('Machine_config'),{}, {'AOI-01.production':('2026-12-01','TestTime')})
            self.assertFalse(errors)
            s=next(s for s in active.values() if s['id']=='AOI-01.production')
            self.assertEqual(s['date_filter']['from_date'],'2026-12-01')
            self.assertEqual(importer.identity_contract(s),importer.identity_contract(originals[s['id']]))
            self.assertFalse(journal.df.accepts(s['date_filter'],{'TestTime':'2026-11-30 23:59:59'}))
            self.assertTrue(journal.df.accepts(s['date_filter'],{'TestTime':'2026-12-01 00:00:00'}))
    def test_stop_override(self):
        with patch.dict('os.environ',{'CWD_CONTAINER':'1'}):
            active,issues=importer.machine_configs(Path('Machine_config'),{'AOI-01':False})
        self.assertFalse(issues); self.assertFalse(any(s['id'].startswith('AOI-01.') for s in active.values()))
    def test_api_backfill_date(self):
        sources,_=importer.machine_configs(Path('Machine_config'),{'LESER-02':False})
        s=next(s for s in sources.values() if s['id']=='FACEGATE-01')
        journal.apply_date(s,('2026-11-01','punch_time'))
        self.assertEqual(s['api']['start_time_utc'],'2026-10-31 18:30:00')
    def test_row_payload_binary(self):
        rid,day,p=journal.row_payload([b'a'*32,'file','2026-12-05 12:00:00',b'abc'],['_cwd_hash','_cwd_file','TestTime','blob'],{'field':'TestTime','source':'column','timezone':'Asia/Kolkata'})
        self.assertEqual(day,'2026-12-05'); self.assertEqual(json.loads(json.dumps(p,default=journal.json_value))['data']['blob']['value'],'YWJj')
    def test_journal_only_changes(self):
        s={'id':'source','columns':{'time':'TestTime'},'_v10':True}
        c=MagicMock(); before={}; after={b'a'*32:((b'a'*32,'2026-12-05'),['_cwd_hash','TestTime'])}
        with patch('cwd_importer.journal.rows_for',side_effect=[before,after]),patch('cwd_importer.audit.Counts.write',return_value=1):
            journal.JournalCounts(s).write(c,'`table`','INSERT',[(b'a'*32,)])
        self.assertIn('_cwd_v10_events',c.executemany.call_args.args[0])
        c.reset_mock()
        with patch('cwd_importer.journal.rows_for',side_effect=[after,after]),patch('cwd_importer.audit.Counts.write',return_value=1):
            journal.JournalCounts(s).write(c,'`table`','INSERT',[(b'a'*32,)])
        c.executemany.assert_not_called()
if __name__=='__main__': unittest.main()
