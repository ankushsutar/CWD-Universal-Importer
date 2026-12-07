import hashlib
import json
import multiprocessing as mp
import os
from pathlib import Path
import tempfile
import subprocess
import sys
import time
import unittest
from unittest.mock import MagicMock,patch

import cwd_importer.importer as m
import cwd_importer.sql_source as ss
import cwd_importer.sql_guard as sg
import cwd_importer.supervisor as sup
from cwd_importer import healthcheck
from cwd_importer import controls
from test_sql_source import cfg,raw


def test_worker_fixture(pipe):
    """Real spawned process with a controlled block/crash, no DB dependency."""
    while True:
        job=pipe.recv()
        if job is None: return
        source,_,_=job
        if source['id']=='hang': time.sleep(60)
        if source['id']=='crash': os._exit(5)
        pipe.send({'status':'ONLINE','success':True,'delay':1})


def db_guard(s, row=None, legacy=None):
    db=MagicMock(); c=db.cursor.return_value.__enter__.return_value;c.fetchone.return_value=row
    return db,c,sg.Guard(db,s,legacy)


class ResetTests(unittest.TestCase):
    def setUp(self):
        self.s=cfg(); self.fields=self.s['reset_anchor_fields']; self.fields_json=json.dumps(self.fields,ensure_ascii=False,separators=(',',':'))
    def test_legacy_hash_unchanged_and_highwater_migration(self):
        db,c,g=db_guard(self.s,legacy=4000000); self.assertEqual(g.high,4000000)
        h=b'a'*32; self.assertEqual(g.hash(h),h); source=MagicMock(); source.fetchone.side_effect=[(4000005,),(4000000,'OK','x')]
        g.inspect(source,'`Log`','`ID`',ss.quote)
        self.assertEqual(len(source.execute.call_args_list),2); self.assertTrue(all('COUNT' not in call.args[0] for call in source.execute.call_args_list)); self.assertIsNotNone(g.anchor)
    def test_reset_max_below_highwater_persists_latch(self):
        db,c,g=db_guard(self.s,legacy=4000000); source=MagicMock();source.fetchone.return_value=(12,)
        with self.assertRaisesRegex(sg.ResetDetected,'maximum ID'):g.inspect(source,'`Log`','`ID`',ss.quote)
        self.assertIn('blocked_reason',c.execute.call_args.args[0]); self.assertEqual(c.execute.call_args.args[1][2],4000000);self.assertTrue(c.execute.call_args.args[1][-1]);self.assertEqual(db.commit.call_count,2)
        with self.assertRaises(sg.ResetDetected):db_guard(self.s,(0,4000000,None,self.fields_json,g.blocked))
    def test_empty_table_blocks(self):
        _,_,g=db_guard(self.s,legacy=1); source=MagicMock();source.fetchone.return_value=None
        with self.assertRaises(sg.ResetDetected):g.inspect(source,'`Log`','`ID`',ss.quote)
    def test_reset_regrown_past_highwater_anchor_changed(self):
        _,_,g=db_guard(self.s,(0,4000000,sg.fingerprint((4000000,'old','old')),self.fields_json,None)); source=MagicMock();source.fetchone.side_effect=[(4000005,),(4000000,'new','new')]
        with self.assertRaisesRegex(sg.ResetDetected,'anchor content changed'):g.inspect(source,'`Log`','`ID`',ss.quote)
    def test_missing_anchor_blocks_even_when_max_high(self):
        _,_,g=db_guard(self.s,legacy=4000000);source=MagicMock();source.fetchone.side_effect=[(5000000,),None]
        with self.assertRaisesRegex(sg.ResetDetected,'anchor ID missing'):g.inspect(source,'`Log`','`ID`',ss.quote)
    def test_normal_purge_of_older_rows_allowed(self):
        anchor=(4000000,'OK','x');_,_,g=db_guard(self.s,(0,4000000,sg.fingerprint(anchor),self.fields_json,None));source=MagicMock();source.fetchone.side_effect=[(5000000,),anchor];g.inspect(source,'`Log`','`ID`',ss.quote); self.assertFalse(g.dirty)
    def test_generation_change_uses_separate_namespace(self):
        s=dict(self.s,reset_generation=1);_,_,g=db_guard(s,(0,4000000,None,self.fields_json,'reset'));self.assertTrue(g.changed);self.assertIsNone(g.high);self.assertNotEqual(g.hash(b'a'*32),b'a'*32)
        _,_,same=db_guard(s,(1,2,None,self.fields_json,None));self.assertEqual(g.hash(b'a'*32),same.hash(b'a'*32))
        with self.assertRaises(ValueError):db_guard(dict(s,reset_generation=0),(1,2,None,self.fields_json,None))
        with self.assertRaises(ValueError):db_guard(dict(s,reset_generation=3),(1,2,None,self.fields_json,None))
    def test_new_generation_state_and_checkpoint_atomic(self):
        s=dict(self.s,reset_generation=1);db,c,g=db_guard(s,(0,4000000,None,self.fields_json,'reset'));db.reset_mock();c.executemany.return_value=1
        ss.ingest(db,s,[(1,'a','OK')],None,m.ident,m.row_hash,m.normalize,guard=g)
        calls=c.execute.call_args_list;self.assertTrue(any(sg.TABLE in a.args[0] for a in calls));self.assertTrue(any(ss.STATE in a.args[0] for a in calls));db.commit.assert_called_once();self.assertEqual(g.high,1)
        self.assertEqual(c.executemany.call_args.args[1][0][0],g.hash(m.row_hash(s,{'source_id':'1'},'','',0)));self.assertIn('#generation=1',c.executemany.call_args.args[1][0][1])
    def test_guard_write_failure_rolls_back(self):
        s=dict(self.s,reset_generation=1);db,c,g=db_guard(s,(0,100,None,self.fields_json,'reset'));db.reset_mock();c.executemany.return_value=1
        def execute(q,*args):
            if sg.TABLE in q: raise RuntimeError('guard failed')
        c.execute.side_effect=execute
        with self.assertRaises(RuntimeError):ss.ingest(db,s,[(1,'a','OK')],None,m.ident,m.row_hash,m.normalize,guard=g)
        db.rollback.assert_called_once();db.commit.assert_not_called()
    def test_date_replay_never_decreases_high_water(self):
        _,_,g=db_guard(self.s,(0,4000000,b'x'*32,self.fields_json,None));g.observe([(1,'a','OK')]);self.assertEqual(g.high,4000000);self.assertEqual(g.anchor,b'x'*32)
    def test_full_scan_keeps_update_semantics(self):
        s=cfg('full_scan');_,_,g=db_guard(s,legacy=100);source=MagicMock();g.inspect(source,'`Log`','`ID`',ss.quote);source.execute.assert_not_called()
    def test_anchor_fields_validation(self):
        for bad in ([],['ID','bad'],['ID','ID']):
            r=raw();e=r['tables'][0];e['reset_anchor_fields']=bad
            with self.assertRaises(ValueError):ss.config(r,e,m.ident,m.SOURCE_ID)
    def test_adding_mapped_column_keeps_saved_default_anchor(self):
        s=dict(self.s,columns={**self.s['columns'],'New':'new'},reset_anchor_fields=[*self.fields,'New'])
        _,_,g=db_guard(s,(0,10,b'x'*32,self.fields_json,None));self.assertEqual(g.fields,self.fields)
        with self.assertRaises(ValueError):db_guard(dict(s,reset_anchor_explicit=True),(0,10,b'x'*32,self.fields_json,None))
    def test_guard_configuration_does_not_change_v7_identity(self):
        self.assertEqual(m.identity_contract(self.s),m.identity_contract(dict(self.s,reset_generation=3)))
    def test_empty_generation_transition_persisted(self):
        s=dict(self.s,reset_generation=1);db,c,g=db_guard(s,(0,100,None,self.fields_json,'reset'));db.reset_mock();ss.ingest(db,s,[],None,m.ident,m.row_hash,m.normalize,guard=g);db.commit.assert_called_once();self.assertTrue(any(sg.TABLE in a.args[0] for a in c.execute.call_args_list))


class SupervisorTests(unittest.TestCase):
    def wait_result(self,slot,timeout=8):
        until=time.monotonic()+timeout
        while time.monotonic()<until:
            result=slot.collect(time.monotonic())
            if result is not None:return result
            time.sleep(.02)
        self.fail('No worker response')
    def test_real_spawn_hung_worker_isolated_and_restarted(self):
        ctx=mp.get_context('spawn');hung=sup.Slot({'id':'hang','processing':{'timeout_seconds':10}},ctx,test_worker_fixture);good=sup.Slot({'id':'good'},ctx,test_worker_fixture)
        try:
            hung.start(1,10);good.start(1,10)
            result=self.wait_result(good);self.assertEqual(result['status'],'ONLINE');good.finish(time.monotonic(),result)
            self.assertTrue(hung.proc.is_alive());result=self.wait_result(hung,timeout=12);self.assertEqual(result['status'],'TIMEOUT');pid=hung.proc.pid;scratch=Path(hung.scratch);(scratch/'partial.tmp').write_text('unfinished');hung.close();self.assertIsNone(hung.proc);self.assertFalse(scratch.exists())
            hung.source={'id':'good'};hung.start(1,10);self.assertNotEqual(hung.proc.pid,pid);self.assertEqual(self.wait_result(hung)['status'],'ONLINE')
        finally:hung.close();good.close()
    def test_real_worker_crash_detected(self):
        slot=sup.Slot({'id':'crash'},mp.get_context('spawn'),test_worker_fixture)
        try:slot.start(1,10);self.assertEqual(self.wait_result(slot)['status'],'WORKER_CRASH')
        finally:slot.close()
    def test_health_degraded_not_service_down(self):
        with tempfile.TemporaryDirectory() as tmp,patch.dict(os.environ,{'CWD_HEALTH_FILE':str(Path(tmp)/'health.json')}):
            sup.publish({'ok':True,'full_ok':False,'status':'DEGRADED','sources':{'A':{'status':'OFFLINE'}}});self.assertTrue(healthcheck.healthy());self.assertFalse(healthcheck.healthy(True));self.assertEqual(healthcheck.read_health()['sources']['A']['status'],'OFFLINE')
            sup.publish({'ok':False,'full_ok':False,'status':'UNHEALTHY'});self.assertFalse(healthcheck.healthy());sup.publish({'ok':True,'full_ok':True,'status':'HEALTHY'});self.assertTrue(healthcheck.healthy(True))
    def test_timeout_bounds_and_defaults(self):
        self.assertEqual(controls.validate({})['timeout_seconds'],600)
        for val in (0,True,86401):
            with self.assertRaises(ValueError):controls.validate({'timeout_seconds':val})
    def test_global_lock_owner_verified(self):
        db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.fetchone.return_value=(123,)
        with patch.object(m,'connect',return_value=(db,'lock')):
            with self.assertRaisesRegex(RuntimeError,'Supervisor database lock lost'):m.poll({'sources':[{'id':'source'}]}, {},worker_owner=456)
        db.close.assert_called_once()
    def test_coordinator_checks_global_lock(self):
        coord=sup.Coordinator();coord.conn=MagicMock();coord.lock='lock';coord.owner=9;c=coord.conn.cursor.return_value.__enter__.return_value;c.fetchone.return_value=(9,);coord.check();c.fetchone.return_value=(None,)
        with self.assertRaises(RuntimeError):coord.check()

    def test_supervisor_real_destination_connection_refused_health(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp); folder=root/'Machine_config';folder.mkdir(); health=root/'health.json'
            (root/'.env').write_text('MYSQL_HOST=127.0.0.1\nMYSQL_PORT=1\nMYSQL_USER=test\nMYSQL_PASSWORD=x\nMYSQL_DATABASE=mes\n')
            (folder/'machine.json').write_text(json.dumps({'id':'test','table':'test_table','path':str(root),'columns':{'SN':'serial'}}))
            env={**os.environ,'CWD_CONFIG_ROOT':str(root),'CWD_CONTAINER':'0','CWD_HEALTH_FILE':str(health)}
            proc=subprocess.Popen([sys.executable,str(m.ROOT/'importer.py')],env=env,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
            try:
                until=time.monotonic()+8
                while time.monotonic()<until and not health.exists():time.sleep(.05)
                state=json.loads(health.read_text());self.assertFalse(state['ok']);self.assertFalse(state['destination_ok']);self.assertEqual(state['status'],'UNHEALTHY')
            finally:
                proc.terminate();proc.communicate(timeout=8)
