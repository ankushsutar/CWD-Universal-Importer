import datetime as dt
import os
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch
from cwd_importer import audit
import cwd_importer.importer as m
import cwd_importer.sql_source as ss
class ReleaseTests(unittest.TestCase):
    def test_bundled_both_aoi_workers_enabled(self):
        with patch.dict(os.environ,{'CWD_CONTAINER':'1'}):
            active,issues=m.machine_configs(Path(m.ROOT)/'Machine_config')
        self.assertFalse(issues)
        sources={s['id']:s for s in active.values()}
        for sid in ('AOI-01.production','AOI-01.master_v2'):
            s=sources[sid]; self.assertEqual(s['sync_mode'],'full_scan'); self.assertFalse(s['date_filter'])
        self.assertEqual(sources['AOI-01.master_v2']['cursor_validation'],'grouped_integer')
        self.assertIn('FACEGATE-01',sources)
    def test_new_worker_waiting_status(self):
        db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.fetchall.return_value=[('prod','AOI','AOI.json#1','ONLINE')]
        a=audit.Audit(db)
        with patch.object(a,'status') as status:
            a.config_states([{'id':'prod'},{'id':'fault'}],{})
            status.assert_called_once_with({'id':'fault'},'WAITING','Enabled; waiting for first worker cycle',attempt=False)
    def test_paused_worker_waiting_on_reenable(self):
        db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.fetchall.return_value=[('fault','AOI','AOI.json#2','PAUSED')]
        a=audit.Audit(db)
        with patch.object(a,'status') as status:
            a.config_states([{'id':'fault'}],{})
            self.assertEqual(status.call_args.args[1],'WAITING')
    def test_progress_throttle(self):
        w=ss.SourceWarnings(MagicMock());w.warning_interval=3600
        with patch.object(ss.time,'monotonic',return_value=1) as clock:
            self.assertTrue(w.progress_due('s',(109,6608),0));self.assertFalse(w.progress_due('s',(109,6608),0))
            self.assertTrue(w.progress_due('s',(109,6608),1));self.assertTrue(w.progress_due('s',(110,6609),0))
            clock.return_value=3602;self.assertTrue(w.progress_due('s',(110,6609),0))
    def test_2025_timestamp_preserved(self):
        self.assertEqual(m.normalize(dt.datetime(2025,11,1,1,44,44),False),'2025-11-01 01:44:44')
        self.assertTrue(m.df.accepts(None,{'TestTime':'2025-11-01 01:44:44'}))
