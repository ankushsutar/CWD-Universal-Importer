import json
import multiprocessing as mp
import tempfile
import time
import unittest
from pathlib import Path
from threading import Event
from unittest.mock import MagicMock, patch
from cwd_importer import controls
import cwd_importer.importer as m
import cwd_importer.sql_source as ss
import cwd_importer.supervisor as sup
from test_v8 import test_worker_fixture
from test_v96_auto import RAW, cfg


def slot(mid, table='', window=60, cool=300):
    sid=mid+'.'+table if table else mid
    return sup.Slot({'id':sid,'machine_id':mid,'processing':{'window_seconds':window,'cool_seconds':cool}},None)


def mapping(root, name, machine, tablemap):
    path=Path(root)/name
    path.write_text(json.dumps(dict(RAW,id=machine,tables=tablemap)))
    return path


class V98Tests(unittest.TestCase):
    def test_mapping_two_machines_same_table_distinct_destinations(self):
        with tempfile.TemporaryDirectory() as d:
            mapping(d,'a.json','AOI1',{'t_boards':'AOI_MAIN','t_faults':'AOI_FAULTS'})
            mapping(d,'b.json','AOI2',{'t_boards':'AOI2_MAIN','t_faults':'AOI2_FAULTS'})
            active,issues=m.machine_configs(d)
            self.assertFalse(issues); self.assertEqual(len(active),4)
            a=active['a.json#1']; b=active['b.json#1']
            self.assertEqual((a['source_table'],b['source_table']),('t_boards','t_boards'))
            self.assertEqual((a['id'],a['table'],b['id'],b['table']),('AOI1.AOI_MAIN','AOI_MAIN','AOI2.AOI2_MAIN','AOI2_MAIN'))
            self.assertTrue(a['auto_schema'] and b['auto_schema'])
    def test_same_name_retains_original_id_and_conflicts_blocked(self):
        with tempfile.TemporaryDirectory() as d:
            mapping(d,'a.json','AUTO',{'t_boards':'t_boards'})
            active,issues=m.machine_configs(d)
            self.assertFalse(issues); self.assertEqual(active['a.json#1']['id'],cfg()['id'])
            mapping(d,'b.json','OTHER',{'t_boards':'t_boards'})
            active,issues=m.machine_configs(d); self.assertFalse(active); self.assertEqual(len(issues),2)
    def test_validation(self):
        for bad in ({'cool_seconds':5},{'window_seconds':True},{'window_seconds':-1},{'window_seconds':60,'cool_seconds':86401}):
            with self.assertRaises(ValueError):controls.validate(bad)
        self.assertEqual(controls.validate({})['window_seconds'],0)
        self.assertEqual(controls.validate({'window_seconds':60,'cool_seconds':300})['cool_seconds'],300)
        with self.assertRaisesRegex(ValueError,'machine-level'):
            ss.config(RAW,{'source_table':'t_boards','processing':{'window_seconds':60}},m.ident,m.SOURCE_ID)
    def test_timing_does_not_change_identity(self):
        old=cfg(); new=ss.config(dict(RAW,processing={'window_seconds':60,'cool_seconds':300}),'t_boards',m.ident,m.SOURCE_ID)
        self.assertEqual(m.identity_contract(old),m.identity_contract(new))
        self.assertEqual(ss.checkpoint_fingerprint(old),ss.checkpoint_fingerprint(new))
    def test_queue_three_machines_and_drain_then_cooldown(self):
        q=sup.MachineQueue(); slots={x:slot(x) for x in 'ABCDE'}
        jobs=q.plan(100,slots,3); self.assertEqual([s.source['id'] for s,_ in jobs],list('ABC'))
        for s,deadline in jobs: self.assertEqual(deadline,160); s.started=100
        self.assertFalse(q.plan(161,slots,3)); self.assertEqual(q.state(slots['A'],161)['scheduler_phase'],'DRAINING')
        slots['A'].finish(170,{'status':'ONLINE','success':True,'delay':0})
        jobs=q.plan(170,slots,3); self.assertEqual([s.source['id'] for s,_ in jobs],['D'])
        self.assertEqual(q.state(slots['A'],170)['cool_remaining_seconds'],300)
        self.assertEqual(q.state(slots['A'],469)['scheduler_phase'],'COOLDOWN')
    def test_two_tables_share_window_and_round_robin(self):
        q=sup.MachineQueue(); slots={'A.boards':slot('A','boards'),'A.faults':slot('A','faults'),'B':slot('B')}
        jobs=q.plan(100,slots,1); a,deadline=jobs[0];self.assertEqual(a.source['id'],'A.boards');a.started=100
        self.assertFalse(q.plan(105,slots,1))
        a.finish(110,{'status':'ONLINE','delay':1})
        b,dl=q.plan(110,slots,1)[0];self.assertEqual(b.source['id'],'A.faults');self.assertEqual(dl,deadline);b.started=110
        b.finish(160,{'status':'ONLINE','delay':0});job,dl=q.plan(160,slots,1)[0]
        self.assertEqual(job.source['id'],'B');self.assertEqual(q.state(a,160)['scheduler_phase'],'COOLDOWN');self.assertEqual(q.state(b,160)['scheduler_phase'],'COOLDOWN')
    def test_cooldown_expiry_and_queue_fairness(self):
        q=sup.MachineQueue(); a=slot('A',window=10,cool=20); b=slot('B',window=10,cool=20); slots={'A':a,'B':b}
        self.assertEqual(q.plan(100,slots,1)[0][0],a); a.started=100; a.finish(105,{'status':'ONLINE','delay':0})
        self.assertEqual(q.plan(110,slots,1)[0][0],b); b.started=110;b.finish(120,{'status':'ONLINE','delay':0})
        self.assertFalse(q.plan(129,slots,1)); self.assertEqual(q.plan(130,slots,1)[0][0],a)
    def test_legacy_no_window_releases_after_one_cycle(self):
        q=sup.MachineQueue(); a=slot('A',window=0,cool=0); b=slot('B',window=0,cool=0); slots={'A':a,'B':b}
        self.assertEqual(q.plan(100,slots,1),[(a,None)]);a.started=100;a.finish(101,{'status':'ONLINE','delay':0})
        self.assertEqual(q.plan(101,slots,1),[(b,None)])
    def test_real_spawn_pool_reuses_only_three_processes(self):
        ctx=mp.get_context('spawn'); slots={str(i):sup.Slot({'id':str(i)},ctx,test_worker_fixture) for i in range(7)}
        pids=set()
        try:
            for k,s in slots.items():
                sup.assign_process(s,slots,3); s.start(1,10);pids.add(s.proc.pid)
                self.assertLessEqual(sum(t.proc is not None for t in slots.values()),3)
                until=time.monotonic()+10
                result=None
                while time.monotonic()<until:
                    result=s.collect(time.monotonic())
                    if result is not None:break
                    time.sleep(.01)
                self.assertIsNotNone(result);self.assertEqual(result['status'],'ONLINE');s.finish(time.monotonic(),result)
            self.assertEqual(len(pids),3)
        finally:
            for s in slots.values():s.close()
    def test_deadline_is_cooperative(self):
        with patch.object(sup.time,'monotonic',return_value=60):
            self.assertTrue(sup.Deadline(60).is_set());self.assertFalse(sup.Deadline(61).is_set());self.assertFalse(sup.Deadline(None).is_set())
    def test_fetched_batch_commits_even_if_window_expires(self):
        from test_sql_source import cfg as mapped
        s=mapped(); db=MagicMock();db.cursor.return_value.__enter__.return_value.fetchone.return_value=(1,)
        stop=Event()
        def fetched(*a,**kw):stop.set();return [(1,'A','OK')]
        with patch.object(m,'connect',return_value=(db,'lock')),patch.object(m.MySQLStore,'init'),patch.object(m.MySQLStore,'prepare'),patch.object(ss,'init'),patch.object(ss,'checkpoint',return_value=None),patch.object(ss,'page',side_effect=fetched),patch.object(ss,'ingest',return_value=(1,1)) as ingest:
            self.assertTrue(m.poll({'sources':[s]}, {}, stop=stop)); ingest.assert_called_once()
    def test_window_expires_before_fetch_does_not_start_page(self):
        from test_sql_source import cfg as mapped
        s=mapped(); db=MagicMock();db.cursor.return_value.__enter__.return_value.fetchone.return_value=(1,)
        stop=Event()
        with patch.object(m,'connect',return_value=(db,'lock')),patch.object(m.MySQLStore,'init'),patch.object(m.MySQLStore,'prepare',side_effect=lambda _:stop.set()),patch.object(ss,'init'),patch.object(ss,'page') as page:
            self.assertTrue(m.poll({'sources':[s]}, {}, stop=stop));page.assert_not_called()
