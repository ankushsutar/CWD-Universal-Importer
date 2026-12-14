"""V10.2 SQL collection. Date eligibility only; OFFSET is scan position, never source ID.
Repeated passes recover lower IDs and late rows that remain available at source.
"""
import datetime as dt, hashlib, json, re
from . import sql_source as ss
from . import date_filter as df

TEMPORAL=re.compile(r'^(date|datetime|timestamp)(?:\b|\()',re.I)
JOIN_FIELD='CWD_BoardEventTime'

def fingerprint(s):
    return hashlib.sha256(b'cwd-date-only-scan-v102\0'+(ss.checkpoint_fingerprint(s) or b'')+json.dumps(s.get('date_join'),sort_keys=True).encode()).digest()

def checkpoint(conn,s):
    with conn.cursor() as c:
        c.execute(f'SELECT last_id,date_filter_hash FROM `{ss.STATE}` WHERE source_id=%s',(s['id'],)); row=c.fetchone()
    conn.commit()
    return int(row[0]) if row and row[0] is not None and row[1]==fingerprint(s) else 0

def schema(c,table):
    c.execute(f'SHOW COLUMNS FROM {ss.quote(table)}'); return {r[0]:r for r in c.fetchall()}

def prepare_query(s,c,offset):
    table=s['source_table']; cols=s['columns']; types=schema(c,table); join=s.get('date_join'); policy=s.get('date_filter'); field=None
    if policy:
        field=next((k for k,v in cols.items() if v==policy['field']),None)
        if not field: raise ValueError('Date field is not mapped')
    elif s.get('_v10_event_field'):
        field=next((k for k,v in cols.items() if v==s['_v10_event_field']),None)
    else:
        field=next((k for k in cols if k.casefold() in ('testtime','test_time','event_time','punch_time','timestamp','rectime','start_time','testdate') and k in types and TEMPORAL.match(types[k][1])),None)
    source=f'{ss.quote(table)} AS src'; event_expr=None
    if join:
        if JOIN_FIELD not in cols or JOIN_FIELD in types: raise ValueError('Invalid virtual board date mapping')
        b=schema(c,join['table']); lk,rk=join['local_key'],join['remote_key']; jf=join['field']
        if lk not in types or rk not in b or jf not in b or not TEMPORAL.match(b[jf][1]) or not ss.INTEGER.match(types[lk][1]) or not ss.INTEGER.match(b[rk][1]):
            raise ValueError('Cannot verify fault-to-board date relationship; check source schema')
        c.execute(f'SHOW INDEX FROM {ss.quote(join["table"])}')
        if rk not in ss.unique_integer_keys(b,c.fetchall()): raise ValueError('Board join requires a unique non-null integer board key')
        source+=f' LEFT JOIN {ss.quote(join["table"])} AS board ON src.{ss.quote(lk)}=board.{ss.quote(rk)}'
        event_expr='board.'+ss.quote(jf)
        if field is None: field=JOIN_FIELD
    if field!=JOIN_FIELD:
        if field is not None and (field not in types or not TEMPORAL.match(types[field][1])):
            if policy: raise ValueError('Date cap requires a native MySQL DATE/DATETIME/TIMESTAMP field; no unfiltered fallback')
            field=None
        event_expr='src.'+ss.quote(field) if field else None
    elif not join: raise ValueError('Virtual date requires verified board join')
    required={s['cursor_column'],*s.get('required_columns',[])}
    missing=set(cols)-set(types)-({JOIN_FIELD} if join else set())
    if missing and (s.get('missing_column_policy','error')=='error' or missing & required): raise ValueError('Missing source fields: '+str(sorted(missing)))
    fields=','.join((('board.'+ss.quote(join['field'])+' AS '+ss.quote(k)) if join and k==JOIN_FIELD else 'src.'+ss.quote(k) if k in types else 'NULL AS '+ss.quote(k)) for k in cols)
    where=[]; params=[]
    if policy:
        if not event_expr: raise ValueError('No verified source date; collection blocked')
        # Date values interpreted in configured local timezone, including TIMESTAMP session conversion.
        where.append(event_expr+'>=%s'); params.append(policy['from_date'])
        if policy.get('to_date'):
            where.append(event_expr+'<%s'); params.append((dt.date.fromisoformat(policy['to_date'])+dt.timedelta(days=1)).isoformat())
    # Sort by real source keys for deterministic pages; no source-ID cutoff.
    keys=s.get('auto_composite_key') or [s['cursor_column']]
    if s.get('cursor_validation')=='grouped_integer' and not s.get('auto_composite_key'):
        keys=list(dict.fromkeys(keys+[k for k in cols if k in types]))
    order=','.join(dict.fromkeys(([event_expr] if event_expr else [])+['src.'+ss.quote(k) for k in keys]))
    sql=f'SELECT {fields} FROM {source}'+(' WHERE '+' AND '.join(where) if where else '')+f' ORDER BY {order} LIMIT %s OFFSET %s'
    return sql,tuple(params+[s['batch_size'],offset]),field,sorted(missing)

def page(s,offset,root,diagnostic=None):
    import pymysql
    conn=ss.connect(s,root)
    try:
        with conn.cursor() as c:
            # India factory dates; DATETIME is already local. TIMESTAMP is returned in IST.
            p=s.get('date_filter') or {}; zone=p.get('timezone','Asia/Kolkata')
            if zone!='Asia/Kolkata': raise ValueError('V10.2 SQL date scanning currently supports Asia/Kolkata only')
            c.execute("SET time_zone = '+05:30'")
            sql,params,field,missing=prepare_query(s,c,offset)
            if field: s['_v10_event_field']=s['columns'][field]
            if diagnostic is not None: diagnostic.update(missing_optional_fields=missing)
            c.execute(sql,params); return c.fetchall()
    except (OSError,pymysql.err.OperationalError,pymysql.err.InterfaceError) as exc:
        raise ss.SourceUnavailable('MySQL date scan unavailable; check source schema/network') from exc
    finally: conn.close()

def event_identity(s,record,row_hash,label,normalize):
    field=s.get('_v10_event_field') or (s.get('date_filter') or {}).get('field')
    event=record.get(field) if field else None
    if s.get('key_columns') and event is not None:
        # Use legacy identity for lookup; new identity is stable across scans and includes event timestamp.
        legacy=row_hash(s,record,label,'',0)
        new=hashlib.sha256(b'cwd-date-event-v1\0'+legacy+b'\0'+str(event).encode()+b'\0'+str(s.get('reset_generation',0)).encode()).digest()
        return legacy,new,field,event
    # Without a verified event time, preserve distinct content instead of overwriting reused IDs.
    identity_source=dict(s,key_columns=[],dedup_mode='content')
    from .journal import json_value
    serializable={k:json_value(v) if isinstance(v,(bytes,bytearray,memoryview)) else v for k,v in record.items()}
    legacy=row_hash(identity_source,{k:v for k,v in serializable.items() if not(s.get('date_join') and k==JOIN_FIELD)},label,'',0)
    new=row_hash(identity_source,serializable,label,'',0)
    return legacy,new,field,event

def ingest(conn,s,rows,offset,ident,row_hash,normalize,audit=None):
    from .journal import counts
    cols=list(s['columns'].values()); label=s['connection']['database']+'.'+s['source_table']; table=ident(s['table']); q=lambda k:ss.column_ident(s,k,ident)
    policy=s.get('date_filter'); field=s.get('_v10_event_field') or (policy or {}).get('field')
    now=dt.datetime.now(dt.timezone.utc).replace(tzinfo=None); items=[]
    try:
        for row in rows:
            if len(row)!=len(cols): raise ValueError('Unexpected source row width')
            raw=dict(zip(cols,row))
            if policy and not df.accepts(policy,raw): raise ValueError('Source date predicate disagrees with event date')
            rec={k:bytes(v) if isinstance(v,(bytes,bytearray,memoryview)) else v if isinstance(v,str) else normalize(v,False) for k,v in raw.items()}
            legacy,new,_,event=event_identity(s,rec,row_hash,label,normalize)
            items.append((legacy,new,event,rec))
        with conn.cursor() as c:
            old={}
            # Reuse matching legacy keys on upgrade, without overwriting older events after a reset.
            if items and field and s.get('key_columns') and s.get('reset_generation',0)==0:
                keys=list(dict.fromkeys(x[0] for x in items))
                c.execute(f'SELECT `_cwd_hash`,{q(field)} FROM {table} WHERE `_cwd_hash` IN ({",".join(["%s"]*len(keys))})',tuple(keys)); old={bytes(h):v for h,v in c.fetchall()}
            batch=[]
            for legacy,new,event,rec in items:
                if event is not None and legacy in old and str(old[legacy])==str(event): new=legacy
                batch.append((new,label,'',0,now,*(rec[k] for k in cols)))
            names=','.join(['`_cwd_hash`','`_cwd_file`','`_cwd_sheet`','`_cwd_row`','`_cwd_imported_utc`']+[q(k) for k in cols])
            update=','.join(f'{q(k)}=VALUES({q(k)})' for k in cols)
            sql=f'INSERT INTO {table} ({names}) VALUES ({",".join(["%s"]*(5+len(cols)))}) ON DUPLICATE KEY UPDATE {update}'
            counter=counts(s) if audit is not None else None
            affected=(counter.write(c,table,sql,batch) if counter else c.executemany(sql,batch)) if batch else 0
            next_offset=offset+len(rows) if len(rows)>=s['batch_size'] else 0
            c.execute(f'INSERT INTO `{ss.STATE}` (source_id,last_id,processed_at,date_filter_hash) VALUES (%s,%s,UTC_TIMESTAMP(6),%s) ON DUPLICATE KEY UPDATE last_id=VALUES(last_id),processed_at=VALUES(processed_at),date_filter_hash=VALUES(date_filter_hash)',(s['id'],next_offset,fingerprint(s)))
            if audit is not None and rows: audit.record(c,s,'sql:'+s['source_table'],counter,seen=len(rows),excluded=0)
        conn.commit(); return len(batch),affected
    except BaseException:
        conn.rollback(); raise
