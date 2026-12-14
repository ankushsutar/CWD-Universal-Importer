"""Local management API and browser console (no login)."""
import datetime as dt, json, re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit
from . import journal, pull_api, healthcheck, reporting_api
from .runtime import settings, CONFIG_ROOT

FOLDER=CONFIG_ROOT/'Machine_config'

def inventory():
    from . import importer as m
    raw=[]
    for path in sorted(FOLDER.glob('*.json')):
        try:
            r=m.strict_json(path); mid=r['id']; raw.append(dict(id=mid,type=r.get('type','file'),enabled=r.get('enabled',True),file=path.name))
        except Exception: raw.append(dict(id=path.name,type='invalid',enabled=False,file=path.name))
    all_sources,issues=m.machine_configs(FOLDER,{r['id']:True for r in raw})
    return raw,all_sources,issues

def day(value):
    if value in (None,''): return None
    if not isinstance(value,str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}',value): raise ValueError('Use YYYY-MM-DD date')
    return dt.date.fromisoformat(value).isoformat()

def boolean(value):
    if type(value) is not bool: raise ValueError('Expected boolean')
    return int(value)

def audit(c,action,detail):
    c.execute('INSERT INTO _cwd_v10_audit(action,detail) VALUES(%s,%s)',(action,json.dumps(detail,default=str)))

def status():
    raw,sources,issues=inventory(); health=healthcheck.read_health()
    with journal.db() as conn:
        machines,dates=journal.overrides(conn)
        with conn.cursor() as c:
            c.execute('SELECT source_id,table_name,policy FROM _cwd_v10_catalog'); catalog={r[0]:(r[1],json.loads(r[2])) for r in c.fetchall()}
            c.execute('SELECT TABLE_NAME,COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE()'); discovered={}
            for tn,cn in c.fetchall():
                if not cn.startswith('_cwd_'): discovered.setdefault(tn,[]).append(cn)
            c.execute('SELECT source_id,status,detail,last_success_utc FROM _cwd_machine_status'); stats={r[0]:r[1:] for r in c.fetchall()}
            c.execute('SELECT source_id,COALESCE(SUM(new_rows),0) FROM _cwd_import_daily GROUP BY source_id'); totals=dict(c.fetchall())
            c.execute("SELECT source_id,COUNT(*) FROM _cwd_failed_records WHERE status='PENDING' GROUP BY source_id"); failed=dict(c.fetchall())
            dests=[d for d in pull_api.list_endpoints(c) if d['url']!=reporting_api.LOCAL_PATH]
            reporting=reporting_api.config(c)
    for m in raw:
        m['enabled']=machines.get(m['id'],m['enabled']); m['issues']=[v for k,v in issues.items() if k.split('#')[0]==m['file']]; m['sources']=[]
        for s in sources.values():
            if s.get('machine_id',s['id'])!=m['id']: continue
            sid=s['id']; policy=s.get('date_filter') or {}; ep=catalog.get(sid,(None,journal.event_policy(s)))[1]
            configured_day,field=dates.get(sid,(policy.get('from_date'),policy.get('field') or ep.get('field')))
            live=health.get('sources',{}).get(sid,{}) if health.get('status')!='STALE' else {}
            st=stats.get(sid,('WAITING','',None)); phase=live.get('scheduler_phase','WAITING') if m['enabled'] else 'DRAINING' if live.get('running') else 'STOPPED'
            m['sources'].append(dict(id=sid,table=s['table'],auto=bool(s.get('auto_schema')),fields=list(dict.fromkeys(discovered.get(s['table'],[])+([policy['field']] if policy.get('field') else []))) if s.get('auto_schema') else list(s.get('columns',{}).values()),from_date=configured_day,event_field=field or ep.get('field'),api_start=s.get('api',{}).get('start_time'),phase=phase,status=live.get('status',st[0]) if m['enabled'] else phase,detail=st[1],last_success=st[2],new_rows=totals.get(sid,0),failed=failed.get(sid,0),cool_remaining_seconds=live.get('cool_remaining_seconds'),window_remaining_seconds=live.get('window_remaining_seconds')))
    return dict(machines=raw,destinations=dests,reporting=reporting,reporting_status=reporting_api.status(),health={k:health.get(k) for k in ('status','active_workers','max_workers','age_seconds')})

def mutate(path,p):
    raw,sources,_=inventory(); by_id={s['id']:s for s in sources.values()}; mids={m['id'] for m in raw if m['type']!='invalid'}
    with journal.db() as conn,conn.cursor() as c:
        if path=='/api/machine':
            mid=p.get('machine_id'); enabled=boolean(p.get('enabled'))
            if mid not in mids and mid!='*': raise ValueError('Unknown machine')
            if enabled and any(x['id']==mid and x['file']=='MYSQL_MACHINE.json' for x in raw): raise ValueError('Edit or rename the template JSON before enabling it')
            ids=sorted(mids) if mid=='*' else [mid]
            if enabled and mid=='*': ids=[m for m in ids if any(s.get('machine_id',s['id'])==m for s in by_id.values()) and not any(x['id']==m and x['file']=='MYSQL_MACHINE.json' for x in raw)]
            c.executemany('INSERT INTO _cwd_v10_machine(machine_id,enabled) VALUES(%s,%s) ON DUPLICATE KEY UPDATE enabled=VALUES(enabled)',[(m,enabled) for m in ids]); audit(c,'machine',{'machine_id':mid,'enabled':enabled})
        elif path in ('/api/date','/api/machine-date'):
            if path=='/api/date': requests=[p]
            else:
                mid=p.get('machine_id'); selected=[s for s in by_id.values() if s.get('machine_id',s['id'])==mid]
                if not selected: raise ValueError('Unknown machine or no valid sources')
                fields=p.get('fields') or {}
                if not isinstance(fields,dict): raise ValueError('Invalid date fields')
                requests=[{'source_id':s['id'],'from_date':p.get('from_date'),'field':fields.get(s['id']) or (s.get('date_filter') or {}).get('field') or journal.event_policy(s).get('field')} for s in selected]
            for req in requests:
                sid=req.get('source_id'); s=by_id.get(sid)
                if not s: raise ValueError('Unknown source')
                cap=day(req.get('from_date')); field=req.get('field') or None
                if field and (not isinstance(field,str) or len(field)>64): raise ValueError('Invalid field')
                if cap and not field: raise ValueError('Choose the event date column')
                if field and not s.get('auto_schema') and field not in s['columns'].values(): raise ValueError('Unknown mapped date column')
                if s.get('auto_schema') and field:
                    c.execute('SELECT table_name FROM _cwd_v10_catalog WHERE source_id=%s',(sid,)); registered=c.fetchone()
                    if not registered and field!=(s.get('date_filter') or {}).get('field'): raise ValueError('Use configured event field until schema discovery completes')
                    if registered:
                        c.execute('SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s',(registered[0],)); fields={r[0] for r in c.fetchall()}
                        if field not in fields or field.startswith('_cwd_'): raise ValueError('Unknown discovered date column')
                journal.apply_date(s,(cap,field))
                c.execute('INSERT INTO _cwd_v10_date(source_id,from_date,field) VALUES(%s,%s,%s) ON DUPLICATE KEY UPDATE from_date=VALUES(from_date),field=VALUES(field)',(sid,cap,field)); audit(c,'date',{'source_id':sid,'from_date':cap,'field':field})
        elif path=='/api/reporting-save':
            reporting_api.save(c,p,by_id,day,boolean); audit(c,'reporting-save',{'sources':p.get('sources')})
        elif path=='/api/reporting-control':
            reporting_api.control(c,boolean(p.get('enabled')));audit(c,'reporting-control',{'enabled':p.get('enabled')})
        elif path=='/api/reporting-test':
            cfg=reporting_api.config(c,True)
            if not cfg:raise ValueError('Save Reporting API first.')
            return reporting_api.request(cfg['url'],cfg['api_key'],{'action':'test'})
        elif path=='/api/destination':
            if pull_api.path_for(p.get('url',''))==reporting_api.LOCAL_PATH or any(d['id']==p.get('id') and d['url']==reporting_api.LOCAL_PATH for d in pull_api.list_endpoints(c)):raise ValueError('Reserved internal export path.')
            eid=pull_api.save(c,p,by_id,day,boolean); audit(c,'pull-url',{'id':eid,'sources':p.get('sources')})
        elif path=='/api/destination-control':
            did=p.get('id'); enabled=boolean(p.get('enabled'))
            if any(d['id']==did and d['url']==reporting_api.LOCAL_PATH for d in pull_api.list_endpoints(c)):raise ValueError('Reserved internal export path.')
            c.execute('UPDATE _cwd_pull_endpoints SET enabled=%s WHERE id=%s',(enabled,did)); audit(c,'pull-control',{'id':did,'enabled':enabled})
        else: raise ValueError('Unknown action')
    return {'success':True}

class Handler(BaseHTTPRequestHandler):
    def log_message(self,*args): pass
    def respond(self,code,body,ctype='application/json; charset=utf-8'):
        if not isinstance(body,bytes): body=json.dumps(body,default=journal.json_value,ensure_ascii=False).encode()
        self.send_response(code); self.send_header('Content-Type',ctype); self.send_header('Content-Length',str(len(body))); self.send_header('Cache-Control','no-store'); self.send_header('X-Content-Type-Options','nosniff'); self.send_header('X-Frame-Options','DENY'); self.end_headers(); self.wfile.write(body)
    def do_GET(self):
        url=urlsplit(self.path); path=url.path
        try:
            if path=='/': self.respond(200,Path(__file__).with_name('console.html').read_bytes(),'text/html; charset=utf-8')
            elif path=='/api/status': self.respond(200,status())
            elif path==reporting_api.LOCAL_PATH: self.respond(404,{'error':'Not found'})
            elif path.startswith('/data/'): self.respond(200,pull_api.query(path,url.query))
            else: self.respond(404,{'error':'Not found'})
        except LookupError as e: self.respond(404,{'error':str(e)})
        except PermissionError as e: self.respond(403,{'error':str(e)})
        except ValueError as e: self.respond(400,{'error':str(e)})
        except Exception: self.respond(503,{'error':'Database or importer not ready; check .env and service logs'})
    def do_POST(self):
        if self.headers.get('X-CWD-Control')!='1' or self.headers.get_content_type()!='application/json': self.respond(403,{'error':'Invalid management request'}); return
        try:
            n=int(self.headers.get('Content-Length','0'))
            if not 0<n<=65536: raise ValueError('Invalid request length')
            p=json.loads(self.rfile.read(n)); self.respond(200,mutate(urlsplit(self.path).path,p))
        except ValueError as e: self.respond(400,{'error':str(e)})
        except Exception: self.respond(503,{'error':'Operation not saved; check database/configuration'})

def server():
    env=settings(); return ThreadingHTTPServer((env.get('CWD_WEB_BIND','127.0.0.1'),8032),Handler)
