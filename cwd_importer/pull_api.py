"""Read-only HTTP exports. No outbound requests, no server-side consumer checkpoint."""
import base64,json,re
from urllib.parse import urlsplit,parse_qs
from . import journal
from .sql_source import quote

DDL=[ '''CREATE TABLE IF NOT EXISTS _cwd_pull_endpoints (id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, name VARCHAR(160) NOT NULL, path VARCHAR(160) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE, enabled TINYINT NOT NULL DEFAULT 1, from_date DATE NULL, batch_size INT NOT NULL DEFAULT 500, revision BIGINT NOT NULL DEFAULT 1) ENGINE=InnoDB''', '''CREATE TABLE IF NOT EXISTS _cwd_pull_sources (endpoint_id BIGINT UNSIGNED NOT NULL, source_id VARCHAR(64) NOT NULL, PRIMARY KEY(endpoint_id,source_id)) ENGINE=InnoDB''']

def path_for(value):
    if not isinstance(value,str): raise ValueError('Enter a local URL path')
    value=value.strip(); u=urlsplit(value)
    # Accept a full importer URL for convenience; only its local path is saved.
    if u.query or u.fragment or (u.scheme and (u.scheme not in ('http','https') or not u.netloc)) or u.username or u.password: raise ValueError('Use a local endpoint path without query, credentials or fragment')
    path=u.path
    if not re.fullmatch(r'/data/[A-Za-z0-9][A-Za-z0-9_-]{0,120}',path): raise ValueError('URL path must be /data/your-name')
    return path

def encode_cursor(eid,rev,sid,phase,h,seq):
    return base64.urlsafe_b64encode(json.dumps([eid,rev,sid,phase,h.hex() if h else None,int(seq)],separators=(',',':')).encode()).decode().rstrip('=')

def decode_cursor(token,eid,rev,sid):
    try:
        if not token or len(token)>1024 or not re.fullmatch(r'[A-Za-z0-9_-]+',token): raise ValueError()
        a=json.loads(base64.urlsafe_b64decode(token+'='*(-len(token)%4)))
        if len(a)!=6 or a[:3]!=[eid,rev,sid] or a[3] not in ('BACKFILL','LIVE') or type(a[5]) is not int or not 0<=a[5]<=2**64-1: raise ValueError()
        h=bytes.fromhex(a[4]) if a[4] is not None else None
        if (h is not None and len(h)!=32) or (a[3]=='LIVE' and h is not None): raise ValueError()
        return a[3],h,a[5]
    except (ValueError,TypeError,IndexError,OverflowError): raise ValueError('Invalid or expired cursor. Restart this source export without cursor.') from None

def list_endpoints(c):
    c.execute('SELECT id,name,path,enabled,from_date,batch_size,revision FROM _cwd_pull_endpoints ORDER BY id'); out=[dict(zip(('id','name','url','enabled','from_date','batch_size','revision'),r)) for r in c.fetchall()]
    c.execute('SELECT endpoint_id,source_id FROM _cwd_pull_sources ORDER BY source_id'); routes=c.fetchall()
    for d in out: d['routes']=[{'source_id':sid} for eid,sid in routes if eid==d['id']]
    return out

def save(c,p,by_id,day,boolean):
    name=str(p.get('name','')).strip(); path=path_for(p.get('url','')); cap=day(p.get('from_date')); size=p.get('batch_size',500); enabled=boolean(p.get('enabled',True)); selected=p.get('sources'); eid=p.get('id')
    if not name or len(name)>160: raise ValueError('Endpoint name required')
    if type(size) is not int or not 1<=size<=5000: raise ValueError('Batch size must be 1–5000')
    if not isinstance(selected,list) or not selected or any(not isinstance(s,str) or s not in by_id for s in selected): raise ValueError('Select at least one valid source')
    selected=set(selected)
    c.execute('SELECT id FROM _cwd_pull_endpoints WHERE path=%s',(path,)); owner=c.fetchone()
    if owner and owner[0]!=eid: raise ValueError('URL already exists')
    if eid is None:
        c.execute('INSERT INTO _cwd_pull_endpoints(name,path,enabled,from_date,batch_size) VALUES(%s,%s,%s,%s,%s)',(name,path,enabled,cap,size)); eid=c.lastrowid
    else:
        if type(eid) is not int: raise ValueError('Invalid endpoint ID')
        c.execute('SELECT id FROM _cwd_pull_endpoints WHERE id=%s FOR UPDATE',(eid,))
        if not c.fetchone(): raise ValueError('Unknown endpoint')
        c.execute('UPDATE _cwd_pull_endpoints SET name=%s,path=%s,enabled=%s,from_date=%s,batch_size=%s,revision=revision+1 WHERE id=%s',(name,path,enabled,cap,size,eid))
        c.execute('DELETE FROM _cwd_pull_sources WHERE endpoint_id=%s',(eid,))
    c.executemany('INSERT INTO _cwd_pull_sources(endpoint_id,source_id) VALUES(%s,%s)',[(eid,sid) for sid in sorted(selected)])
    return eid

def query(path,query_string):
    args=parse_qs(query_string,keep_blank_values=True)
    if set(args)-{'source','cursor','limit'} or any(len(v)!=1 for v in args.values()): raise ValueError('Use source, cursor, limit parameters')
    sid=args.get('source',[None])[0]; token=args.get('cursor',[None])[0]
    with journal.db() as conn,conn.cursor() as c:
        # A consistent read keeps snapshot watermark and current row contents coherent.
        c.execute('SELECT id,enabled,from_date,batch_size,revision FROM _cwd_pull_endpoints WHERE path=%s',(path,)); endpoint=c.fetchone()
        if not endpoint: raise LookupError('Unknown pull URL')
        eid,enabled,cap,size,rev=endpoint
        if not enabled: raise PermissionError('Pull endpoint disabled')
        c.execute('SELECT source_id FROM _cwd_pull_sources WHERE endpoint_id=%s ORDER BY source_id',(eid,)); sources=[r[0] for r in c.fetchall()]
        if sid is None:
            if token: raise ValueError('A cursor requires source')
            return {'schema_version':'1.0','mode':'pull','sources':sources,'path':path,'batch_size':size,'from_date':cap}
        if sid not in sources: raise LookupError('Source is not selected for this URL')
        if 'limit' in args:
            limit=int(args['limit'][0]);
            if not 1<=limit<=size: raise ValueError('Limit must be between 1 and endpoint batch size')
            size=limit
        c.execute('SELECT machine_id,table_name,policy FROM _cwd_v10_catalog WHERE source_id=%s',(sid,)); cat=c.fetchone()
        if not cat: raise RuntimeError('Source not initialized')
        machine,table,policy=cat; policy=json.loads(policy)
        if token: phase,h,seq=decode_cursor(token,eid,rev,sid)
        else:
            c.execute('SELECT COALESCE(MAX(seq),0) FROM _cwd_v10_events WHERE source_id=%s',(sid,)); seq=int(c.fetchone()[0]); phase,h='BACKFILL',None
        records=[]; skipped=0
        def eligible(day):
            return not cap or (day is not None and str(day)>=str(cap))
        if phase=='BACKFILL':
            c.execute(f'SELECT * FROM {quote(table)} '+('WHERE `_cwd_hash`>%s ' if h is not None else '')+'ORDER BY `_cwd_hash` LIMIT %s',((h,size) if h is not None else (size,)))
            names=[d[0] for d in c.description]; rows=c.fetchall()
            for row in rows:
                rid,day,p=journal.row_payload(row,names,policy)
                if eligible(day): records.append(dict(p,sequence=seq,snapshot=True))
                else: skipped+=1
            if rows: h=bytes(rows[-1][names.index('_cwd_hash')])
            if len(rows)<size: phase,h='LIVE',None
            more=True # client must request live events after snapshot, including empty page
        else:
            c.execute('SELECT seq,event_day,payload FROM _cwd_v10_events WHERE source_id=%s AND seq>%s ORDER BY seq LIMIT %s',(sid,seq,size)); rows=c.fetchall()
            for n,day,p in rows:
                if eligible(day): records.append(dict(json.loads(p),sequence=int(n),snapshot=False))
                else: skipped+=1
            if rows: seq=int(rows[-1][0])
            more=len(rows)==size
        return dict(schema_version='1.0',mode='pull',machine_id=machine,source_id=sid,table_name=table,record_count=len(records),records=records,filtered_count=skipped,next_cursor=encode_cursor(eid,rev,sid,phase,h,seq),has_more=more,phase=phase)
