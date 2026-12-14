"""V10 database controls and durable per-source change journal. No source writes."""
import base64, datetime as dt, hashlib, json, os
from contextlib import contextmanager
from . import date_filter as df
from . import sql_source as ss
from .runtime import settings

DDL = [
'''CREATE TABLE IF NOT EXISTS _cwd_v10_machine (machine_id VARCHAR(64) PRIMARY KEY, enabled TINYINT NOT NULL) ENGINE=InnoDB''',
'''CREATE TABLE IF NOT EXISTS _cwd_v10_date (source_id VARCHAR(64) PRIMARY KEY, from_date DATE NULL, field VARCHAR(64) NULL) ENGINE=InnoDB''',
'''CREATE TABLE IF NOT EXISTS _cwd_v10_catalog (source_id VARCHAR(64) PRIMARY KEY, machine_id VARCHAR(64) NOT NULL, table_name VARCHAR(64) NOT NULL, policy TEXT NULL) ENGINE=InnoDB''',
'''CREATE TABLE IF NOT EXISTS _cwd_v10_events (seq BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, source_id VARCHAR(64) NOT NULL, record_id CHAR(64) NOT NULL, event_day DATE NULL, payload LONGTEXT NOT NULL, KEY source_seq(source_id,seq)) ENGINE=InnoDB''',
'''CREATE TABLE IF NOT EXISTS _cwd_v10_audit (id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, action VARCHAR(40) NOT NULL, detail TEXT NOT NULL, created_utc DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP) ENGINE=InnoDB'''
]

def init(conn):
    with conn.cursor() as c:
        from .pull_api import DDL as pull_ddl
        from .reporting_api import DDL as reporting_ddl
        for sql in DDL+pull_ddl+reporting_ddl: c.execute(sql)
    conn.commit()

@contextmanager
def db():
    from . import importer
    conn,_=importer.connect(timeout=30)
    try:
        yield conn
        conn.commit()
    except BaseException:
        conn.rollback(); raise
    finally: conn.close()

def overrides(conn):
    with conn.cursor() as c:
        c.execute('SELECT machine_id,enabled FROM _cwd_v10_machine'); machines={k:bool(v) for k,v in c.fetchall()}
        c.execute('SELECT source_id,from_date,field FROM _cwd_v10_date'); dates={k:(str(d) if d else None,f) for k,d,f in c.fetchall()}
    conn.commit()
    return machines,dates

def date_policy(s, day, field):
    old=s.get('date_filter') or {}
    if not day: return None
    if not field: field=old.get('field') or s.get('api',{}).get('event_time_field')
    if not field: raise ValueError('Select a real event date column before enabling date capping')
    p={**old,'enabled':True,'source':'column','field':field,'from_date':day,'to_date':None}
    p.pop('filename_regex',None)
    return p

def apply_date(s, override):
    day,field=override
    p=date_policy(s,day,field)
    if s.get('auto_schema'):
        s['auto_entry']=dict(s['auto_entry'],date_filter=p or {'enabled':False})
    else:
        s['date_filter']=df.validate(p,s['columns'].values(),allow_filename=False)
    if s.get('type')=='api' and day:
        from . import api_source
        a=s['api']=dict(s['api']); a['start_time']=day+' 00:00:00'
        a['start_time_utc']=api_source.stamp(a['start_time'],a['timezone']).isoformat(sep=' ')
    # Preserve event-date field for distribution even when import capping disabled.
    if field: s['_v10_event_field']=field
    if s.get('auto_schema'): s['date_filter']=p
    return s

def event_policy(s):
    p=s.get('date_filter') or {}
    if p.get('source')=='filename': return p
    cols=list(s.get('columns',{}).values())
    field=s.get('_v10_event_field') or p.get('field') or s.get('api',{}).get('event_time_field')
    if not field:
        candidates=['testtime','event_time','punch_time','start_time','test_time','rectime','timestamp','datetime','testdate']
        field=next((k for n in candidates for k in cols if k.casefold()==n),None)
    return {'field':field,'source':'column','timezone':p.get('timezone',s.get('api',{}).get('timezone','Asia/Kolkata')),'format':p.get('format') or s.get('api',{}).get('event_time_format')}

def catalog(conn,s):
    with conn.cursor() as c:
        c.execute('''INSERT INTO _cwd_v10_catalog(source_id,machine_id,table_name,policy) VALUES(%s,%s,%s,%s)
          ON DUPLICATE KEY UPDATE machine_id=VALUES(machine_id),table_name=VALUES(table_name),policy=VALUES(policy)''',
          (s['id'],s.get('machine_id',s['id']),s['table'],json.dumps(event_policy(s))))
    conn.commit()

def json_value(v):
    if isinstance(v,(bytes,bytearray,memoryview)): return {'encoding':'base64','value':base64.b64encode(v).decode('ascii')}
    if isinstance(v,(dt.date,dt.datetime)): return v.isoformat()
    return str(v)

def row_payload(row, names, policy):
    d=dict(zip(names,row)); rid=bytes(d['_cwd_hash']).hex()
    data={k:v for k,v in d.items() if not k.startswith('_cwd_')}
    value=data.get(policy.get('field')); day=None
    try:
        day=(df.filename_date(policy,d['_cwd_file']) if policy.get('source')=='filename' else df.event_date(value,policy)).isoformat()
    except (ValueError,TypeError,KeyError): pass
    return rid,day,{'record_id':rid,'event_time':value,'event_date':day,'data':data}

def rows_for(c, table, hashes):
    c.execute(f'SELECT * FROM {table} WHERE `_cwd_hash` IN ({",".join(["%s"]*len(hashes))})',tuple(hashes))
    names=[d[0] for d in c.description]
    return {bytes(row[names.index('_cwd_hash')]):(row,names) for row in c.fetchall()}

class JournalCounts:
    """Wrap V9 counts; compare committed-value candidates, not incoming data. Same transaction."""
    def __init__(self,s):
        from . import audit
        self.base=audit.Counts(); self.s=s
    def __getattr__(self,k): return getattr(self.base,k)
    def write(self,c,table,sql,batch):
        if not batch: return 0
        hashes=list(dict.fromkeys(r[0] for r in batch))
        before=rows_for(c,table,hashes)
        affected=self.base.write(c,table,sql,batch)
        if not affected: return affected
        after=rows_for(c,table,hashes); policy=event_policy(self.s); events=[]
        for h,(r,names) in after.items():
            rid,day,payload=row_payload(r,names,policy)
            if h in before and row_payload(*before[h],policy)[2]==payload: continue
            events.append((self.s['id'],rid,day,json.dumps(payload,default=json_value,ensure_ascii=False,separators=(',',':'))))
        if events: c.executemany('INSERT INTO _cwd_v10_events(source_id,record_id,event_day,payload) VALUES(%s,%s,%s,%s)',events)
        return affected

def counts(s):
    from . import audit
    return JournalCounts(s) if s.get('_v10') else audit.Counts()
