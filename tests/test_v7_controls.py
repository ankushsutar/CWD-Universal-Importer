"""V7 regression tests: transactional test double, no live MySQL required."""
import datetime as dt
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch
import cwd_importer.importer as m
import cwd_importer.audit as a
from cwd_importer import controls
import cwd_importer.sql_source as ss
from test_importer import FakeConnection
from test_sql_source import raw

class AuditConnection(FakeConnection):
    """Track committed/rolled back audit statements and hash lookups, not SQL syntax."""
    def __init__(self):
        super().__init__(); self.audit_rows=[]; self.pending_audit=[]; self.selected=[]; self.fail_audit=False
    def execute(self,sql,values=()):
        assert sql.count('%s')==len(values), (sql,values)
        if sql.startswith('SELECT `_cwd_hash`'):
            self.selected=[(h,) for h in values if h in self.rows or h in self.pending]
        elif any(f'`{t}`' in sql for t in (a.SUMMARY,a.FAILURES,a.DAILY,a.STATUS)):
            if self.fail_audit and a.SUMMARY in sql: raise RuntimeError('audit unavailable')
            self.pending_audit.append((sql,values))
        else: super().execute(sql,values)
    def fetchall(self): return self.selected
    def commit(self):
        super().commit(); self.audit_rows.extend(self.pending_audit); self.pending_audit.clear()
    def rollback(self):
        super().rollback();self.pending_audit.clear()
    def latest(self,table):
        return [v for q,v in self.audit_rows if q.strip().startswith('INSERT') and f'`{table}`' in q][-1]

class V7Tests(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory();self.addCleanup(tmp.cleanup);self.root=Path(tmp.name)
        self.s=m.validate_config({'sources':[{'id':'machine','table':'events','path':str(self.root),'columns':{'SN':'serial','Date':'event_time'},'required_headers':['SN'],'date_filter':{'field':'event_time','from_date':'28-11-2026'}}]},self.root)['sources'][0]
        self.db=AuditConnection();self.store=m.MySQLStore(self.db);self.audit=a.Audit(self.db);self.store.audit=self.audit
    def write(self,body,name='day.csv'):
        p=self.root/name;p.write_text(body,encoding='utf-8');return p
    def ingest(self,p): return self.store.ingest(self.s,p,m.signature(p),2)
    def test_exact_reconciliation_and_recovery(self):
        p=self.write('SN,Date\nA,28-11-2026\nA,28-11-2026\nB,27-11-2026\nC,bad\n\nSN,Date\n')
        self.assertEqual(self.ingest(p),(2,1));v=self.db.latest(a.SUMMARY)
        self.assertEqual(v[3:11],('PENDING',6,1,1,1,1,2,1));self.assertEqual(v[-1],1)
        self.assertFalse(self.store.last_checkpoint);self.assertEqual(self.db.latest(a.FAILURES)[4],1)
        examples=json.loads(self.db.latest(a.FAILURES)[5]);self.assertEqual(examples,[{'row':5,'reason':'Invalid or missing event date'}])
        p=self.write('SN,Date\nA,28-11-2026\nA,28-11-2026\nB,27-11-2026\nC,28-11-2026\n')
        self.assertEqual(self.ingest(p),(3,1));self.assertEqual(self.db.latest(a.SUMMARY)[3:11],('COMPLETE',4,1,2,1,0,0,1))
        self.assertTrue(self.store.last_checkpoint);self.assertTrue(any('RESOLVED' in q and q.startswith('UPDATE') for q,v in self.db.audit_rows));self.assertEqual(len(self.db.rows),2)
    def test_audit_failure_rolls_back_data_and_checkpoint(self):
        p=self.write('SN,Date\nA,28-11-2026\n');self.db.fail_audit=True
        with self.assertRaisesRegex(RuntimeError,'audit unavailable'): self.ingest(p)
        self.assertEqual(self.db.rows,{});self.assertEqual(self.db.state,{});self.assertEqual(self.db.audit_rows,[])
        self.db.fail_audit=False;self.assertEqual(self.ingest(p),(1,1))
    def test_unknown_tail_never_complete(self):
        p=self.write('SN,Date\nA,28-11-2026\nB,28-11-2026');self.s['require_final_newline']=True
        self.ingest(p);v=self.db.latest(a.SUMMARY);self.assertEqual(v[3:7],('PENDING',1,1,0));self.assertEqual(v[-1],0)
    def test_filename_filtered_file_no_fabricated_count(self):
        self.s['date_filter']=m.df.validate({'source':'filename','filename_regex':r'(?P<date>\d{4}_\d{2}_\d{2})','format':'%Y_%m_%d','from_date':'28-11-2026'},self.s['columns'].values())
        p=self.write('not even a readable header','2026_11_27.csv');self.assertEqual(self.ingest(p),(0,0))
        v=self.db.latest(a.SUMMARY);self.assertEqual(v[3:5],('DATE_SKIPPED',None));self.assertIsNone(v[7]);self.assertEqual(v[-1],0)
    def test_strict_mode_counts_date_and_ignored(self):
        self.s['tolerant']=False;p=self.write('SN,Date\nA,27-11-2026\nB,28-11-2026\n\n')
        self.ingest(p);self.assertEqual(self.db.latest(a.SUMMARY)[4:10],(3,1,0,1,0,1))
    def test_single_line_csv_malformed_accounted_once(self):
        self.s['multiline_csv']=False;p=self.write('SN,Date\n"oops\nB,28-11-2026\n')
        self.ingest(p);self.assertEqual(self.db.latest(a.SUMMARY)[4:10],(2,1,0,0,1,0))
    def test_count_invariant_blocks_false_success(self):
        with self.assertRaisesRegex(RuntimeError,'Reconciliation mismatch'):
            self.audit.record(self.db,self.s,'file:day.csv',a.Counts(),seen=1)
        self.assertEqual(self.db.pending_audit,[])
    def test_failure_records_only_safe_reason_and_reference(self):
        self.audit.failed(self.s,'sql:log',ValueError('Invalid event date at source ID 123; password=secret'))
        v=self.db.latest(a.FAILURES);self.assertEqual(v[3],'Invalid or missing event date');self.assertNotIn('secret',str(v));self.assertEqual(json.loads(v[5])[0]['row_or_source_id'],123)
        self.assertEqual(self.db.latest(a.SUMMARY)[3:5],('FAILED',None))
    def test_counts_known_vs_affected_update(self):
        c=MagicMock();c.fetchall.return_value=[(b'A',)];c.executemany.return_value=3
        counts=a.Counts();counts.write(c,'`table`','INSERT',[(b'A',),(b'B',),(b'B',)])
        self.assertEqual((counts.new,counts.known,counts.affected),(1,2,3))
    def test_sql_counts_and_atomic_recovery(self):
        r=raw();entry=r['tables'][0];entry['date_filter']={'field':'event_time','from_date':'28-11-2026'};entry['columns']['Date']='event_time'
        s=ss.config(r,entry,m.ident,m.SOURCE_ID)
        rows=[(1,'A','OK','27-11-2026'),(2,'B','OK','28-11-2026')]
        self.assertEqual(ss.ingest(self.db,s,rows,None,m.ident,m.row_hash,m.normalize,audit=self.audit),(1,1))
        self.assertEqual(self.db.latest(a.SUMMARY)[4:10],(2,1,0,1,0,0))
        old=list(self.db.audit_rows)
        with self.assertRaises(ValueError):ss.ingest(self.db,s,[(3,'C','OK','bad')],2,m.ident,m.row_hash,m.normalize,audit=self.audit)
        self.assertEqual(old,self.db.audit_rows);self.assertEqual(len(self.db.rows),1)
    def test_controls_validation_and_identity_preserved(self):
        s=dict(self.s,processing=controls.validate({'poll_seconds':5,'batch_size':2}))
        self.assertEqual(m.config_signature(self.s),m.config_signature(s));self.assertEqual(m.identity_contract(self.s),m.identity_contract(s))
        for bad in ({'poll_seconds':True},{'batch_size':0},{'unknown':1},{'max_files_per_cycle':10001}):
            with self.assertRaises(ValueError):controls.validate(bad)
    def test_sql_override_and_legacy_batch(self):
        r=raw();r['processing']={'poll_seconds':25,'batch_size':100};e=r['tables'][0];e['batch_size']=200;e['processing']={'batch_size':75,'retry_seconds':12}
        s=ss.config(r,e,m.ident,m.SOURCE_ID);self.assertEqual(s['batch_size'],75);self.assertEqual(s['processing']['poll_seconds'],25);self.assertEqual(s['processing']['retry_seconds'],12)
    def test_scheduler_changes_and_fair_rotation(self):
        s=controls.Scheduler()
        with patch.object(controls.time,'monotonic',return_value=100) as now:
            s.done('A','v1',10);self.assertFalse(s.ready('A','v1'));self.assertTrue(s.ready('A','v2'));self.assertTrue(s.ready('B','v1'))
            now.return_value=110;self.assertTrue(s.ready('A','v1'))
        s.advance('A',2);self.assertEqual(s.rotate('A',[1,2,3]),[3,1,2]);s.prune([]);self.assertFalse(s.offset);self.assertFalse(s.next_run)
    def test_custom_retry_and_warning_interval(self):
        w=ss.SourceWarnings(MagicMock());w.retry_seconds=5;w.warning_interval=60
        with patch.object(ss.time,'monotonic',return_value=10) as t:
            w.warn('A','offline');self.assertFalse(w.ready('A'));t.return_value=15;self.assertTrue(w.ready('A'));w.warn('A','offline');self.assertEqual(w.log.call_count,1);t.return_value=70;w.warn('A','offline');self.assertEqual(w.log.call_count,2)
    def test_windows_failure_unit_matches_checkpoint_case(self):
        with patch.dict(os.environ,{'CWD_PATH_CASE':'windows'}):self.assertEqual(a.unit_hash('file:DAY.csv'),a.unit_hash('file:day.csv'))
        with patch.dict(os.environ,{'CWD_PATH_CASE':'native'}):self.assertNotEqual(a.unit_hash('file:DAY.csv'),a.unit_hash('file:day.csv'))
    def test_config_states_pause_and_invalid(self):
        db=MagicMock();c=db.cursor.return_value.__enter__.return_value;c.fetchall.return_value=[('old','old','old.json','ONLINE'),('bad','bad','bad.json','ONLINE')]
        audit=a.Audit(db)
        with patch.object(audit,'status') as status:
            audit.config_states([],{'bad.json':'invalid'});self.assertEqual([x.args[1] for x in status.call_args_list],['PAUSED','CONFIG_ERROR','CONFIG_ERROR'])
    def test_scheduler_live_poll_file_limit_and_status(self):
        for n in range(3):self.write(f'SN,Date\n{n},28-11-2026\n',f'{n}.csv')
        self.s['processing']={'max_files_per_cycle':1,'poll_seconds':1};db=MagicMock();db.cursor.return_value.__enter__.return_value.fetchone.return_value=(1,)
        store=MagicMock();store.file_states.return_value={};store.last_issues=m.FileIssues();store.last_checkpoint=True;store.ingest.return_value=(1,1)
        audit=MagicMock();audit.pending.return_value=0;scheduler=controls.Scheduler();tracker=m.ScanTracker();w=ss.SourceWarnings(MagicMock());cfg={'sources':[self.s],'batch_size':2}
        with patch.object(m,'connect',return_value=(db,'lock')),patch.object(m,'MySQLStore',return_value=store),patch.object(a,'Audit',return_value=audit),patch.object(controls.time,'monotonic',return_value=100) as t:
            m.poll(cfg,{},w,tracker=tracker,scheduler=scheduler);self.assertEqual(store.ingest.call_count,1)
            m.poll(cfg,{},w,tracker=tracker,scheduler=scheduler);self.assertEqual(store.ingest.call_count,1)
            t.return_value=101;m.poll(cfg,{},w,tracker=tracker,scheduler=scheduler);self.assertEqual(store.ingest.call_count,2)
        self.assertEqual([x.args[1].name for x in store.ingest.call_args_list],['0.csv','1.csv']);self.assertEqual(audit.status.call_args.args[1],'ONLINE')
    def test_offline_source_status_does_not_block_next_machine(self):
        good=self.s;bad=dict(good,id='bad',table='bad',path=str(self.root/'missing'));self.write('SN,Date\nA,28-11-2026\n');db=MagicMock();db.cursor.return_value.__enter__.return_value.fetchone.return_value=(1,)
        store=MagicMock();store.file_states.return_value={};store.last_issues=m.FileIssues();store.last_checkpoint=True;store.ingest.return_value=(1,1);audit=MagicMock();audit.pending.return_value=0
        with patch.object(m,'connect',return_value=(db,'lock')),patch.object(m,'MySQLStore',return_value=store),patch.object(a,'Audit',return_value=audit):
            m.poll({'sources':[bad,good]}, {},ss.SourceWarnings(MagicMock()),scheduler=controls.Scheduler())
        self.assertEqual([x.args[1] for x in audit.status.call_args_list],['OFFLINE','ONLINE']);self.assertEqual(store.ingest.call_count,1)
