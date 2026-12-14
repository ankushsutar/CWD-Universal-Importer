"""Bounded read-only HTTP log queries with transactional time checkpoints."""
import datetime as dt
import json
import re
from urllib import request, parse, error
from . import date_filter as df
from . import controls
from . import audit as ops
from .sql_source import SourceUnavailable
from .runtime import settings

STATE = '_cwd_api_state'


def stamp(value, timezone, fmt=None):
    if not isinstance(value, str) or not value.strip():
        raise ValueError('Missing API timestamp')
    text = value.strip()
    if fmt:
        out = dt.datetime.strptime(text, fmt)
    else:
        try:
            out = dt.datetime.fromisoformat(text.replace('Z', '+00:00'))
        except ValueError:
            for f in ('%Y-%m-%d %I:%M:%S %p', '%Y-%m-%d %I:%M %p', '%d-%m-%Y %H:%M:%S', '%d/%m/%Y %H:%M:%S'):
                try:
                    out = dt.datetime.strptime(text, f)
                    break
                except ValueError:
                    continue
            else:
                raise ValueError('Invalid API timestamp') from None
    if out.tzinfo is None:
        out = out.replace(tzinfo=df.zone(timezone))
    return out.astimezone(dt.timezone.utc).replace(tzinfo=None)


def config(raw, ident, source_id):
    s = dict(raw)
    if type(s.get('enabled', True)) is not bool or not isinstance(s.get('id'), str) or not source_id.fullmatch(s['id']):
        raise ValueError('Invalid API source id or enabled flag')
    ident(s.get('table'))
    a = s.get('api')
    if not isinstance(a, dict): raise ValueError('api object required')
    a = dict(a); s['api'] = a
    u = parse.urlsplit(a.get('url', ''))
    if u.scheme not in ('http', 'https') or not u.hostname or u.username or u.password or u.fragment:
        raise ValueError('API URL must be HTTP(S), without credentials or fragment')
    a.setdefault('method', 'POST'); a.setdefault('encoding', 'form')
    if a['method'] not in ('POST', 'GET') or a['encoding'] not in ('form', 'json'):
        raise ValueError('API method must be POST/GET; encoding form/json')
    a.setdefault('params', {}); a.setdefault('start_param', 'startTime'); a.setdefault('end_param', 'endTime')
    if not isinstance(a['params'], dict) or any(not isinstance(k,str) or not k or type(v) not in (str,int,float,bool) for k,v in a['params'].items()):
        raise ValueError('API params must be scalar values')
    if any(not isinstance(a[k],str) or not a[k] for k in ('start_param','end_param')) or a['start_param']==a['end_param'] or any(a[k] in a['params'] for k in ('start_param','end_param')):
        raise ValueError('Distinct time parameters must not appear in static params')
    a.setdefault('timezone', 'Asia/Kolkata'); df.zone(a['timezone'])
    a.setdefault('time_format', '%Y-%m-%d %H:%M:%S')
    if not isinstance(a.get('start_time'), str): raise ValueError('api.start_time required')
    start=stamp(a['start_time'],a['timezone'])
    if start.microsecond: raise ValueError('api.start_time must use whole seconds')
    a['start_time_utc']=start.isoformat(sep=' ')
    a.setdefault('end_time',None)
    if a['end_time'] is not None:
        end=stamp(a['end_time'],a['timezone'])
        if end.microsecond or end<start: raise ValueError('api.end_time must be whole seconds and not precede start_time')
        a['end_time_utc']=end.isoformat(sep=' ')
    else: a['end_time_utc']=None
    if not isinstance(a['time_format'],str) or not all(x in a['time_format'] for x in ('%Y','%m','%d','%H','%M','%S')): raise ValueError('time_format must include date and seconds')
    for k, default, lo, hi in [('window_seconds',300,1,86400),('overlap_seconds',30,0,86400),('delay_seconds',5,0,86400),('timeout_seconds',20,1,120),('max_response_bytes',8388608,1024,67108864),('max_records',5000,1,100000)]:
        v=a.setdefault(k,default)
        if type(v) is not int or not lo<=v<=hi: raise ValueError(f'Invalid api.{k}')
    if a['overlap_seconds']>=a['window_seconds']: raise ValueError('overlap_seconds must be less than window_seconds')
    for k in ('records_path','success_path','total_path'):
        if k in a and not isinstance(a[k],str): raise ValueError(f'api.{k} must be a dotted path')
    if 'records_path' not in a: raise ValueError('api.records_path required; use empty string for a root array')
    if 'success_path' in a and 'success_value' not in a: raise ValueError('api.success_value required')
    # Only a documented success envelope may stand for an empty result.
    empty_keys=a.get('empty_response_keys')
    if empty_keys is not None:
        if (not isinstance(empty_keys,list) or not empty_keys or any(not isinstance(k,str) or not k or '.' in k for k in empty_keys)
                or not a.get('success_path') or a['success_path'] not in empty_keys
                or not a['records_path'] or '.' in a['records_path'] or a['records_path'] in empty_keys):
            raise ValueError('api.empty_response_keys requires a top-level success path and separate records path')
    headers=a.setdefault('headers_env',{})
    if not isinstance(headers,dict) or any(not isinstance(k,str) or not re.fullmatch(r'[A-Za-z0-9-]+',k) or k.lower() in ('host','content-length','content-type','transfer-encoding') or not isinstance(v,str) or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*',v) for k,v in headers.items()): raise ValueError('Invalid api.headers_env')
    if headers and u.scheme!='https' and a.get('allow_insecure_auth') is not True: raise ValueError('Authentication headers require HTTPS or explicit allow_insecure_auth')
    cols=s.get('columns')
    if not isinstance(cols,dict) or not 1<=len(cols)<=100 or any(not isinstance(k,str) or not k for k in cols): raise ValueError('API columns must map 1–100 response paths')
    for v in cols.values(): ident(v)
    if len({v.lower() for v in cols.values()})!=len(cols): raise ValueError('Repeated destination column')
    keys=s.setdefault('key_columns',[])
    if not isinstance(keys,list) or any(k not in cols.values() for k in keys) or len(set(keys))!=len(keys): raise ValueError('Invalid API key_columns')
    required=s.setdefault('required_headers',[])
    if not isinstance(required,list) or any(k not in cols for k in required): raise ValueError('API required_headers must be mapped response paths')
    if a.get('event_time_field') not in cols.values(): raise ValueError('api.event_time_field must name a mapped destination timestamp field')
    reject_blank=a.get('reject_blank_fields',[])
    if (not isinstance(reject_blank,list) or any(not isinstance(k,str) or k not in required for k in reject_blank)
            or any(cols[k]==a['event_time_field'] for k in reject_blank)):
        raise ValueError('api.reject_blank_fields must name required source fields other than event time')
    if a.get('event_time_format') is not None and not isinstance(a['event_time_format'],str): raise ValueError('Invalid event_time_format')
    s['date_filter']=df.validate(s.get('date_filter'),cols.values(),allow_filename=False)
    s['processing']=controls.validate(s.get('processing',{})); s['dedup_mode']='content'; s['trim_strings']=False
    return s


def contract(s,digest):
    a=s['api']; reverse={v:k for k,v in s['columns'].items()}
    fields=[[k,reverse[k]] for k in s['key_columns']] if s['key_columns'] else sorted(reverse.items())
    return digest(['api-v1',a['url'],a['method'],a['params'],a['records_path'],fields,s['key_columns']])


def fingerprint(s,digest):
    return digest([s['api'],s['columns'],s['required_headers'],s['date_filter']])


def init(conn):
    with conn.cursor() as c:
        c.execute(f'''CREATE TABLE IF NOT EXISTS `{STATE}` (
            source_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
            next_utc DATETIME NOT NULL, config_hash BINARY(32) NOT NULL,
            processed_at DATETIME(6) NOT NULL
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4''')
    conn.commit()


def window(a, next_utc, now):
    start=dt.datetime.fromisoformat(a['start_time_utc'])
    fresh=max(start,next_utc or start)
    upper=now.replace(microsecond=0)-dt.timedelta(seconds=a['delay_seconds'])
    if a.get('end_time_utc'): upper=min(upper,dt.datetime.fromisoformat(a['end_time_utc']))
    if fresh>upper: return None
    low=max(start,fresh-dt.timedelta(seconds=a['overlap_seconds']))
    end=min(upper,fresh+dt.timedelta(seconds=a['window_seconds']-1))
    return low,end


def lookup(obj,path):
    for key in path.split('.') if path else ():
        if not isinstance(obj,dict) or key not in obj: raise ValueError('Missing API response path: '+path)
        obj=obj[key]
    return obj


class NoRedirect(request.HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs): return None


def fetch(s,lo,hi,root):
    a=s['api']; zone=df.zone(a['timezone'])
    params=dict(a['params'])
    for key,val in ((a['start_param'],lo),(a['end_param'],hi)):
        params[key]=val.replace(tzinfo=dt.timezone.utc).astimezone(zone).strftime(a['time_format'])
    url=a['url']; body=None; headers={'Accept':'application/json'}
    if a['method']=='GET':
        url+=('&' if '?' in url else '?')+parse.urlencode(params)
    elif a['encoding']=='json':
        body=json.dumps(params,allow_nan=False).encode(); headers['Content-Type']='application/json'
    else:
        body=parse.urlencode(params).encode(); headers['Content-Type']='application/x-www-form-urlencoded'
    env=settings(root)
    for name,var in a['headers_env'].items():
        if not env.get(var): raise ValueError('Missing API authentication environment variable: '+var)
        headers[name]=env[var]
    req=request.Request(url,data=body,headers=headers,method=a['method'])
    try:
        # LAN endpoints must not be sent through environment-configured proxies.
        opener=request.build_opener(request.ProxyHandler({}),NoRedirect())
        with opener.open(req,timeout=a['timeout_seconds']) as resp:
            payload=resp.read(a['max_response_bytes']+1)
    except error.HTTPError as exc:
        raise SourceUnavailable(f'API HTTP status {exc.code}') from None
    except (OSError,error.URLError) as exc:
        raise SourceUnavailable('API connection or read failed') from exc
    if len(payload)>a['max_response_bytes']: raise ValueError('API response exceeds byte limit; reduce window')
    def unique(pairs):
        obj={}
        for k,v in pairs:
            if k in obj: raise ValueError('Duplicate API JSON key')
            obj[k]=v
        return obj
    obj=json.loads(payload.decode('utf-8-sig'),object_pairs_hook=unique,parse_constant=lambda v: (_ for _ in ()).throw(ValueError('Invalid JSON number')))
    if 'success_path' in a and str(lookup(obj,a['success_path']))!=str(a['success_value']): raise ValueError('API returned unsuccessful status')
    if (a.get('empty_response_keys') and isinstance(obj,dict) and a['records_path'] not in obj
            and set(obj).issubset(a['empty_response_keys'])):
        # Success was checked above. Never mask a wrong path in a nonempty payload.
        rows=[]
    else:
        rows=lookup(obj,a['records_path'])
    if not isinstance(rows,list): raise ValueError('API records path must contain an array')
    if len(rows)>=a['max_records']: raise ValueError('API response at/above record limit; reduce window or verify device limit')
    if 'total_path' in a and int(lookup(obj,a['total_path']))!=len(rows): raise ValueError('API reports incomplete results; reduce window or add pagination')
    return rows


def ingest(conn,s,rows,lo,hi,ident,row_hash,normalize,digest,audit):
    a=s['api']; cols=list(s['columns'].values()); batch=[]; excluded=0
    label='api:'+s['id']; now=dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    names=','.join(['`_cwd_hash`','`_cwd_file`','`_cwd_sheet`','`_cwd_row`','`_cwd_imported_utc`']+[ident(k) for k in cols])
    sql=f'INSERT INTO {ident(s["table"])} ({names}) VALUES ({",".join(["%s"]*(5+len(cols)))}) ON DUPLICATE KEY UPDATE `_cwd_hash`=`_cwd_hash`'
    from .journal import counts as make_counts
    counts=make_counts(s); rejected=0; examples=[]
    reject_blank=set(a.get('reject_blank_fields',[]))
    reject_unit=f'{label}:blank:{lo.isoformat()}:{hi.isoformat()}'
    try:
        for i,row in enumerate(rows,1):
            if not isinstance(row,dict): raise ValueError(f'Row {i}: expected API object')
            rec={}; blank=False
            for src,dest in s['columns'].items():
                try: val=lookup(row,src)
                except ValueError:
                    if src in s['required_headers']: raise ValueError(f'Row {i}: required API field missing') from None
                    val=None
                if isinstance(val,(dict,list)): raise ValueError(f'Row {i}: mapped API value must be scalar')
                rec[dest]=normalize(val,False)
                if src in reject_blank and (rec[dest] is None or not rec[dest].strip()):
                    blank=True
                elif src in s['required_headers'] and rec[dest] is None:
                    raise ValueError(f'Row {i}: required API value missing')
            event=stamp(rec[a['event_time_field']],a['timezone'],a.get('event_time_format'))
            if not lo<=event.replace(microsecond=0)<=hi: raise ValueError(f'Row {i}: timestamp outside requested API window')
            if not df.accepts(s.get('date_filter'),rec): excluded+=1; continue
            if blank:
                if audit is None: raise ValueError('Blank required API field cannot be rejected without audit')
                rejected+=1
                if len(examples)<20:
                    examples.append({'row':i,'event_utc':event.isoformat(),'reason':'Blank configured required API field'})
                continue
            batch.append((row_hash(s,rec,label,'',i),label,'',i,now,*(rec[k] for k in cols)))
        with conn.cursor() as c:
            size=s['processing']['batch_size']
            for i in range(0,len(batch),size): counts.write(c,ident(s['table']),sql,batch[i:i+size])
            if reject_blank and audit is not None:
                if rejected:
                    audit.failure(c,s,reject_unit,'Blank configured required API field; review source window',rejected,examples)
                else:
                    c.execute(f"UPDATE `{ops.FAILURES}` SET status='RESOLVED',resolved_utc=UTC_TIMESTAMP(6) WHERE source_id=%s AND unit_hash=%s AND status='PENDING'",(s['id'],ops.unit_hash(reject_unit)))
            c.execute(f'''INSERT INTO `{STATE}` (source_id,next_utc,config_hash,processed_at) VALUES (%s,%s,%s,UTC_TIMESTAMP(6))
                ON DUPLICATE KEY UPDATE next_utc=VALUES(next_utc),config_hash=VALUES(config_hash),processed_at=VALUES(processed_at)''',(s['id'],hi+dt.timedelta(seconds=1),fingerprint(s,digest)))
            if audit is not None: audit.record(c,s,label,counts,seen=len(rows),excluded=excluded,rejected=rejected)
        conn.commit()
        return len(batch),counts.affected
    except BaseException:
        conn.rollback(); raise


def cycle(conn,s,root,ident,row_hash,normalize,digest,audit):
    with conn.cursor() as c:
        c.execute(f'SELECT next_utc,config_hash FROM `{STATE}` WHERE source_id=%s',(s['id'],)); prev=c.fetchone()
    conn.commit()
    next_utc=prev[0] if prev and prev[1]==fingerprint(s,digest) else None
    bounds=window(s['api'],next_utc,dt.datetime.now(dt.timezone.utc).replace(tzinfo=None))
    if bounds is None: return 0,0,False
    rows=fetch(s,*bounds,root)
    total,affected=ingest(conn,s,rows,*bounds,ident,row_hash,normalize,digest,audit)
    return total,affected,True
