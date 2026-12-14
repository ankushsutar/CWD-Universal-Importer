"""Bounded, supervised source processes; the V7 ingest engine runs unchanged inside each."""
import json
from collections import OrderedDict
import multiprocessing as mp
import os
from pathlib import Path
import signal
import shutil
import tempfile
import threading
import time
from . import controls
from . import audit
from . import sql_guard
from . import sql_source
from . import erp_push


def health_path():
    return Path(os.environ.get('CWD_HEALTH_FILE', str(Path(tempfile.gettempdir())/'cwd-health.json')))


def publish(state):
    path=health_path(); tmp=path.with_name(path.name+'.tmp')
    tmp.write_text(json.dumps(dict(state,time=time.time()),ensure_ascii=False),encoding='utf-8'); tmp.replace(path)


class Deadline:
    """Cooperative fetch boundary; never interrupt an already-fetched transaction."""
    def __init__(self,until): self.until=until
    def is_set(self): return self.until is not None and time.monotonic()>=self.until


def worker(pipe):
    from . import importer as m
    signal.signal(signal.SIGINT,signal.SIG_IGN)
    # A physical worker can service different machines. Keep file caches per
    # source; warning/retry/rotation state follows the logical source in the parent.
    trackers=OrderedDict()
    try:
        while True:
            job=pipe.recv()
            if job is None: return
            source,owner,default_poll=job
            deadline=source.pop('_window_deadline',None)
            saved=source.pop('_worker_context',{})
            sid=source['id']
            tracker=trackers.pop(sid,None) or m.ScanTracker()
            trackers[sid]=tracker
            if len(trackers)>32: trackers.popitem(last=False)
            errors=saved.get('errors',{})
            warnings=sql_source.SourceWarnings(m.log)
            for key in ('last','retry','progress'):
                setattr(warnings,key,saved.get(key,{}))
            scheduler=controls.Scheduler()
            scheduler.offset[sid]=saved.get('offset',0)
            result={}
            try:
                stop=Deadline(deadline)
                if not stop.is_set():
                    ok=m.poll({'sources':[source],'poll_seconds':default_poll,'settle_seconds':5,'batch_size':500},errors,warnings,stop=stop,tracker=tracker,scheduler=scheduler,worker_owner=owner,outcome=result)
                    result['cycle_ok']=ok
                if 'status' not in result: result['_skipped']=True
            except Exception as e:
                result={'status':'ERROR','detail':audit.safe_reason(e),'cycle_ok':False,'exception':True}
            next_run=scheduler.next_run.get(sid,(None,0))[1]
            result['delay']=max(0,next_run-time.monotonic())
            result['_worker_context']={'errors':errors,'last':warnings.last,'retry':warnings.retry,'progress':warnings.progress,'offset':scheduler.offset.get(sid,0)}
            pipe.send(result)
    except (EOFError,BrokenPipeError,OSError): pass
    finally: pipe.close()


def worker_entry(pipe,target,scratch):
    # Force all worker snapshots into an owned directory, removed after timeout/exit.
    tempfile.tempdir=scratch
    target(pipe)


class Slot:
    def __init__(self,source,ctx,target=worker):
        self.source=source; self.ctx=ctx; self.target=target; self.proc=None; self.pipe=None; self.scratch=None
        self.due=0; self.started=None; self.state={'status':'WAITING'}; self.warning_at=None; self.context={}
    def borrow(self,donor):
        if self.proc is not None or donor.started is not None or donor.proc is None:
            raise RuntimeError('Only idle worker processes can be reassigned')
        self.proc,self.pipe,self.scratch=donor.proc,donor.pipe,donor.scratch
        donor.proc=donor.pipe=donor.scratch=None
    def start(self,owner,poll,deadline=None):
        if self.proc is not None and not self.proc.is_alive(): self.close()
        if self.proc is None:
            self.scratch=tempfile.mkdtemp(prefix='cwd-worker-')
            parent,child=self.ctx.Pipe(); self.proc=self.ctx.Process(target=worker_entry,args=(child,self.target,self.scratch),daemon=True)
            try: self.proc.start()
            except BaseException:
                parent.close(); child.close(); self.proc=None; shutil.rmtree(self.scratch,ignore_errors=True); self.scratch=None; raise
            child.close(); self.pipe=parent
        self.started=time.monotonic(); self.pipe.send((dict(self.source,_window_deadline=deadline,_worker_context=self.context),owner,poll))
    def finish(self,now,result):
        self.started=None
        self.context=result.pop('_worker_context',self.context)
        skipped=result.pop('_skipped',False)
        if not skipped:
            previous_success=self.state.get('last_success_utc'); self.state=result; self.state['last_completed_utc']=time.time()
            self.state['last_success_utc']=time.time() if result.get('success') else previous_success
        p=controls.validate(self.source.get('processing',{}))
        self.due=now+max(0,result.get('delay',0))
        if result.get('exception'): self.due=now+p['retry_seconds']
    def collect(self,now):
        if self.started is None: return None
        p=controls.validate(self.source.get('processing',{}))
        try:
            if self.pipe.poll(): return self.pipe.recv()
            if not self.proc.is_alive(): return {'status':'WORKER_CRASH','detail':'Worker exited unexpectedly','exception':True}
            if now-self.started>=p['timeout_seconds']: return {'status':'TIMEOUT','detail':'Cycle exceeded hard timeout','exception':True}
        except (EOFError,OSError): return {'status':'WORKER_CRASH','detail':'Worker connection lost','exception':True}
        return None
    def close(self,grace=0):
        if self.proc is None: return
        if self.proc.is_alive() and self.started is None:
            try: self.pipe.send(None)
            except (OSError,EOFError): pass
            self.proc.join(.25)
        elif grace: self.proc.join(grace)
        if self.proc.is_alive(): self.proc.terminate(); self.proc.join(2)
        if self.proc.is_alive(): self.proc.kill(); self.proc.join(2)
        if self.proc.is_alive(): raise RuntimeError('Worker could not be stopped')
        self.pipe.close(); self.proc.close(); self.proc=None; self.pipe=None; self.started=None
        if self.scratch is not None:
            shutil.rmtree(self.scratch,ignore_errors=True); self.scratch=None


class MachineQueue:
    """FIFO-by-ready-time machine leases, one in-flight table per machine.

    A timed lease ends at its fetch deadline, then drains the in-flight unit.
    Cooldown starts after drain; a zero window preserves one-cycle scheduling.
    No cursor or ingestion state is changed by scheduling.
    """
    def __init__(self): self.active={}; self.cool_until={}
    @staticmethod
    def machine(slot): return slot.source.get('machine_id',slot.source['id']).casefold()
    @staticmethod
    def policy(slot):
        p=controls.validate(slot.source.get('processing',{}))
        return p['window_seconds'],p['cool_seconds']
    def plan(self,now,slots,limit):
        groups={}
        for slot in slots.values(): groups.setdefault(self.machine(slot),[]).append(slot)
        for mid in list(self.cool_until):
            if mid not in groups: self.cool_until.pop(mid)
        for mid,deadline in list(self.active.items()):
            members=groups.get(mid,[])
            if not members:
                self.active.pop(mid); continue
            if not any(s.started is not None for s in members) and (deadline is None or now>=deadline):
                self.active.pop(mid)
                if deadline is not None: self.cool_until[mid]=now+self.policy(members[0])[1]
        # A running cycle is never displaced, even when the fetch window expired.
        ready=[]
        for mid,members in groups.items():
            if mid in self.active: continue
            due=max(self.cool_until.get(mid,0),min(s.due for s in members))
            if due<=now: ready.append((due,mid))
        for _,mid in sorted(ready)[:max(0,limit-len(self.active))]:
            window,_=self.policy(groups[mid][0]); self.active[mid]=now+window if window else None
            self.cool_until.pop(mid,None)
        jobs=[]
        for mid,deadline in self.active.items():
            members=groups[mid]
            if deadline is not None and now>=deadline or any(s.started is not None for s in members): continue
            due=[s for s in members if s.due<=now]
            if due: jobs.append((min(due,key=lambda s:(s.due,s.source['id'])),deadline))
        return jobs
    def state(self,slot,now):
        mid=self.machine(slot); deadline=self.active.get(mid); cool=max(0,self.cool_until.get(mid,0)-now)
        if mid in self.active:
            phase='DRAINING' if deadline is not None and now>=deadline else 'SYNC_WINDOW' if deadline is not None else 'RUNNING'
        else: phase='COOLDOWN' if cool else 'QUEUED' if slot.due<=now else 'WAITING'
        return dict(scheduler_phase=phase,window_remaining_seconds=round(max(0,deadline-now),1) if deadline is not None else None,cool_remaining_seconds=round(cool,1))


def assign_process(slot,slots,limit):
    """Reuse an idle process rather than creating one for every source."""
    if slot.proc is not None: return
    live=[s for s in slots.values() if s.proc is not None]
    if len(live)<limit: return
    donors=[s for s in live if s.started is None]
    if not donors: raise RuntimeError('No idle worker process available')
    slot.borrow(min(donors,key=lambda s:s.due))


class Coordinator:
    """Hold V7's global lock for the whole supervised session; no worker shares a connection."""
    def __init__(self): self.conn=None; self.owner=None; self.lock=None
    def open(self):
        from . import importer as m
        conn,lock=m.connect(timeout=8)
        try:
            with conn.cursor() as c:
                c.execute('SELECT GET_LOCK(%s,0), CONNECTION_ID()', (lock,)); acquired,owner=c.fetchone()
                if acquired!=1: raise RuntimeError('Another importer is running for this database')
            m.MySQLStore(conn).init(); audit.Audit(conn).init(); sql_source.init(conn); sql_guard.init(conn); m.api.init(conn); erp_push.init(conn)
            if os.environ.get("CWD_V10")=="1":
                from . import journal
                journal.init(conn)
            self.conn,self.owner,self.lock=conn,owner,lock
        except BaseException: conn.close(); raise
    def check(self):
        with self.conn.cursor() as c:
            c.execute('SELECT IS_USED_LOCK(%s)',(self.lock,))
            if c.fetchone()[0]!=self.owner: raise RuntimeError('Supervisor database lock lost')
        self.conn.commit()
    def close(self):
        if self.conn is not None: self.conn.close()
        self.conn=None; self.owner=None


def run(folder,default_poll):
    from . import importer as m
    ctx=mp.get_context('spawn'); stop=threading.Event(); slots={}; coordinator=Coordinator()
    monitor=m.ConfigMonitor(folder); erp=erp_push.ERPPusher(folder.parent/'ERP_config', m.log); max_parallel=min(3,int(m.settings().get('CWD_MAX_WORKERS','3'))); queue=MachineQueue()
    if max_parallel<1: raise ValueError('CWD_MAX_WORKERS must be positive (maximum 3)')
    watchdog_limit=int(m.settings().get('CWD_WATCHDOG_SECONDS','180'))
    if not 30<=watchdog_limit<=3600: raise ValueError('CWD_WATCHDOG_SECONDS must be 30–3600')
    signal.signal(signal.SIGTERM,lambda *_:stop.set()); signal.signal(signal.SIGINT,lambda *_:stop.set())
    next_reload=next_db=next_prune=0; cfg={'sources':[]}; previous=None; error=None; db_ok=False
    last_tick=[time.monotonic()]
    managed=os.environ.get("CWD_V10")=="1"
    machine_overrides,date_overrides={},{}
    active={}
    # Docker restart policy acts on process exit, not an unhealthy label.
    # A stalled supervisor exits; container teardown kills its worker processes.
    def watchdog():
        limit=watchdog_limit
        while not stop.wait(2):
            if time.monotonic()-last_tick[0]>limit:
                print('FATAL supervisor heartbeat stalled; exiting for Docker restart',flush=True); os._exit(1)
    if os.environ.get('CWD_CONTAINER')=='1': threading.Thread(target=watchdog,daemon=True).start()
    m.log(f'Importer started | V9.8 queued machine windows | max active={max_parallel} | Ctrl+C to stop')
    try:
        while not stop.is_set():
            now=time.monotonic(); last_tick[0]=now
            if now>=next_reload:
                if managed and coordinator.conn is not None:
                    try:
                        from . import journal
                        machine_overrides,date_overrides=journal.overrides(coordinator.conn)
                    except Exception:
                        db_ok=False; next_db=0
                cfg=monitor.reload(machine_overrides,date_overrides) if managed else monitor.reload()
                if managed:
                    for source in cfg['sources']: source['_v10']=True
                erp.reload(); next_reload=now+min(default_poll,2)
                active={s['id']:s for s in cfg['sources']}
                # Changes in source credentials take effect each cycle; central settings require reconnect.
                env=m.settings(); dest=tuple(env.get(k) for k in ('MYSQL_HOST','MYSQL_PORT','MYSQL_USER','MYSQL_PASSWORD','MYSQL_DATABASE','MYSQL_SSL_CA','CWD_DOCKER_MYSQL_HOST'))
                if previous is not None and dest!=previous:
                    for slot in slots.values():
                        slot.close(); slot.state={'status':'WAITING'}; slot.due=0
                    coordinator.close(); db_ok=False; next_db=0
                previous=dest
                for sid in list(slots):
                    if sid not in active or slots[sid].source!=active[sid]:
                        if managed and slots[sid].started is not None: continue
                        slots.pop(sid).close(); next_db=0
                for sid,source in active.items():
                    if sid not in slots: slots[sid]=Slot(source,ctx); next_db=0
            need_db=bool(slots or cfg.get('config_issues') or any(folder.glob('*.json')) or erp.targets or erp.issues or coordinator.conn)
            if need_db and now>=next_db:
                try:
                    if coordinator.conn is None:
                        coordinator.open()
                        if managed:
                            from . import journal
                            machine_overrides,date_overrides=journal.overrides(coordinator.conn)
                            next_reload=0
                    coordinator.check(); a=audit.Audit(coordinator.conn)
                    a.config_states(cfg['sources'],cfg.get('config_issues',{}))
                    if now>=next_prune: a.prune(); next_prune=now+3600
                    if error: m.log('RECOVERED destination database/supervisor lock')
                    error=None; db_ok=True; next_db=now+10
                except Exception as exc:
                    message=audit.safe_reason(exc)
                    if error!=message: m.log(f'ERROR destination database/supervisor | {message}')
                    error=message; db_ok=False; next_db=now+10
                    for slot in slots.values(): slot.close(); slot.state={'status':'DESTINATION_UNAVAILABLE'}
                    coordinator.close()
            for slot in slots.values():
                if slot.started is None: continue
                p=controls.validate(slot.source.get('processing',{})); result=slot.collect(now)
                if result is not None:
                    if result.get('exception'):
                        slot.close()
                        if slot.warning_at is None or now-slot.warning_at>=p['warning_interval_seconds']:
                            m.log(f'WARNING {slot.source["id"]} | {result["detail"]}'); slot.warning_at=now
                        if db_ok:
                            try: audit.Audit(coordinator.conn).status(slot.source,result['status'],result['detail'])
                            except Exception: next_db=0
                    elif result.get('status')=='ONLINE': slot.warning_at=None
                    slot.finish(now,result)
            if db_ok and (not managed or next_reload>0):
                eligible={sid:slot for sid,slot in slots.items() if not managed or slot.started is not None or active.get(sid)==slot.source}
                for slot,deadline in queue.plan(time.monotonic(),eligible,max_parallel):
                    if managed and active.get(slot.source['id'])!=slot.source: continue
                    try:
                        assign_process(slot,slots,max_parallel)
                        slot.start(coordinator.owner,default_poll,deadline)
                    except Exception as exc:
                        slot.close(); result={'status':'WORKER_CRASH','detail':audit.safe_reason(exc),'exception':True}; slot.finish(time.monotonic(),result)
                        try: audit.Audit(coordinator.conn).status(slot.source,result['status'],result['detail'])
                        except Exception: next_db=0
                erp.step(coordinator.conn)
            states={}
            for sid,slot in slots.items():
                p=controls.validate({'poll_seconds':default_poll},slot.source.get('processing',{}))
                state=dict(slot.state,running=slot.started is not None,running_seconds=round(max(0,time.monotonic()-slot.started),1) if slot.started is not None else None,**queue.state(slot,now))
                state['queued']=state['scheduler_phase']=='QUEUED'
                if managed and active.get(sid)!=slot.source: state['scheduler_phase']='DRAINING' if slot.started is not None else 'STOPPED'
                age=time.time()-state.get('last_completed_utc',time.time())
                if state['status']=='ONLINE' and state['scheduler_phase'] not in ('COOLDOWN','SYNC_WINDOW','DRAINING') and age>p['poll_seconds']+p['retry_seconds']+p['timeout_seconds']+p['window_seconds']+p['cool_seconds']:
                    state['status']='STALE'; state['detail']='No completed cycle within configured freshness limit'
                states[sid]=state
            service_ok=db_ok if need_db else True
            full_ok=service_ok and bool(slots) and not cfg.get('config_issues') and all(s['status']=='ONLINE' for s in states.values())
            publish({'version':'10.3' if managed else '9.8','ok':service_ok,'full_ok':bool(full_ok),'status':'HEALTHY' if full_ok else 'DEGRADED' if service_ok and (slots or cfg.get('config_issues')) else 'WAITING' if service_ok else 'UNHEALTHY','destination_ok':db_ok if need_db else None,'destination_next_check_seconds':round(max(0,next_db-time.monotonic()),1) if need_db else None,'sources':states,'config_errors':list(cfg.get('config_issues',{})),'max_workers':max_parallel,'active_workers':sum(s.started is not None for s in slots.values()),'worker_processes':sum(s.proc is not None for s in slots.values()),'active_machines':len(queue.active),'error':error})
            stop.wait(.5)
    finally:
        # Stop active cycles; OS closes DB sockets and MySQL rolls back uncommitted work.
        for slot in slots.values(): slot.close()
        coordinator.close(); publish({'ok':False,'full_ok':False,'status':'STOPPED','sources':{}}); m.log('Stopped.')
    return 0
