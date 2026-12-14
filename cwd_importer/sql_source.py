"""Read selected MySQL columns with a durable per-table cursor. No source writes."""
import datetime as dt
import hashlib
import re
import time
from .runtime import settings
from . import date_filter as df
from . import controls
from . import audit as ops
from . import sql_guard

STATE = '_cwd_sql_state'

class SourceUnavailable(Exception):
    pass

class SourceWarnings:
    def __init__(self, log):
        self.log = log
        self.last = {}
        self.retry = {}
        self.progress = {}
        self.retry_seconds=60
        self.warning_interval=3600
    def ready(self, key):
        return time.monotonic() >= self.retry.get(key, 0)
    def warn(self, key, exc):
        now = time.monotonic()
        if key not in self.last or now - self.last[key] >= self.warning_interval:
            self.log(f'WARNING {key} | {exc}; retrying automatically')
            self.last[key] = now
        self.retry[key] = now + self.retry_seconds
    def progress_due(self, key, signature, affected):
        now=time.monotonic()
        previous=self.progress.get(key)
        if affected or previous is None or previous[0]!=signature or now-previous[1]>=self.warning_interval:
            self.progress[key]=(signature,now)
            return True
        return False

    def recovered(self, key):
        if key in self.retry:
            self.retry.pop(key)
            self.log(f'RECOVERED {key} | source available')

def quote(name):
    if not isinstance(name,str) or not name or len(name)>64 or any(ord(c)<32 for c in name):
        raise ValueError(f'Invalid source identifier: {name!r}')
    return '`'+name.replace('`','``')+'`'

INTEGER = re.compile(r'^(tinyint|smallint|mediumint|int|integer|bigint)(?:\b|\()', re.I)
BINARY = re.compile(r'^(binary|varbinary|tinyblob|blob|mediumblob|longblob|bit|geometry|point|linestring|polygon|multipoint|multilinestring|multipolygon|geometrycollection)(?:\b|\()', re.I)


def auto_name(name):
    if name.casefold().startswith('_cwd_'):
        raise ValueError('Source column conflicts with reserved _cwd_ metadata: '+name)
    return quote(name)


def column_ident(s, name, ident):
    return auto_name(name) if s.get('auto_schema') else ident(name)


def column_type(s, name):
    return 'LONGBLOB' if name in s.get('binary_columns',[]) else 'LONGTEXT'


def config(raw, entry, ident, source_id):
    # String shorthand is equivalent to an object without a columns mapping.
    if isinstance(entry,str): entry={'source_table':entry}
    if isinstance(entry,dict) and isinstance(raw.get('date_filter'),dict):
        entry=dict(entry,date_filter={**raw['date_filter'],**(entry.get('date_filter') or {})})
    if not isinstance(entry,dict) or 'columns' in entry:
        return _mapped_config(raw,entry,ident,source_id)
    entry=dict(entry)
    name=entry.get('source_table'); quote(name)
    entry.setdefault('id',name); entry.setdefault('table',name)
    entry.setdefault('sync_mode','full_scan')
    if entry.get('source_type','table')!='table' or entry.get('cursor_validation','unique_integer')!='unique_integer':
        raise ValueError('Automatic all-column mode requires a physical table and a unique integer cursor; use explicit columns for views')
    # Discovery is deferred until the worker connects, not performed by the supervisor.
    base={k:v for k,v in raw.items() if k in ('id','connection','processing','date_filter')}
    trial=dict(entry,cursor_column=entry.get('cursor_column','CWD_AUTO_CURSOR'),date_filter={'enabled':False})
    for k in ('required_columns','reset_anchor_fields'): trial.pop(k,None)
    trial['columns']={trial['cursor_column']:'AutoCursor'}
    out=_mapped_config(base,trial,ident,source_id)
    out.update(auto_schema=True,auto_entry=entry,auto_base=base)
    out['date_filter']=entry.get('date_filter',raw.get('date_filter')) or None
    if out['date_filter'] and not out['date_filter'].get('enabled',True): out['date_filter']=None
    return out


def unique_integer_keys(schema,indexes):
    """Prefer a declared integer PK; otherwise a single, non-null, full unique index."""
    groups={}
    for ix in indexes: groups.setdefault(ix[2],[]).append(ix)
    keys=[]
    for name,rows in groups.items():
        if len(rows)!=1: continue
        ix=rows[0]; col=ix[4]; info=schema.get(col)
        if info and int(ix[1])==0 and int(ix[3])==1 and (len(ix)<8 or ix[7] is None) and str(info[2]).upper()=='NO' and INTEGER.match(info[1]):
            keys.append((name!='PRIMARY',str(name),col))
    return list(dict.fromkeys(k[2] for k in sorted(keys)))



def composite_integer_keys(schema,indexes):
    """Verified non-null integer composite indexes, primary first, in index order."""
    groups={}
    for ix in indexes: groups.setdefault(ix[2],[]).append(ix)
    keys=[]
    for name,rows in groups.items():
        rows=sorted(rows,key=lambda ix:int(ix[3]))
        if len(rows)<2: continue
        cols=tuple(ix[4] for ix in rows)
        if len(set(cols))!=len(cols) or any(not isinstance(k,str) for k in cols): continue
        if all(int(ix[1])==0 and int(ix[3])==n and (len(ix)<8 or ix[7] is None)
               and ix[4] in schema and str(schema[ix[4]][2]).upper()=='NO'
               and INTEGER.match(schema[ix[4]][1]) for n,ix in enumerate(rows,1)):
            keys.append((name!='PRIMARY',str(name),cols))
    return list(dict.fromkeys(k[2] for k in sorted(keys)))


def resolve_auto(s, root, ident, source_id):
    if not s.get('auto_schema'): return s
    import pymysql
    conn=connect(s,root)
    try:
        with conn.cursor() as c:
            table=quote(s['source_table'])
            c.execute('SELECT TABLE_TYPE FROM information_schema.TABLES WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s',(s['connection']['database'],s['source_table']))
            meta=c.fetchone()
            if not meta or meta[0]!='BASE TABLE': raise ValueError('Automatic all-column source must be an existing physical table')
            c.execute(f'SHOW COLUMNS FROM {table}')
            schema={r[0]:r for r in c.fetchall()}
            c.execute(f'SHOW INDEX FROM {table}')
            indexes=c.fetchall()
            keys=unique_integer_keys(schema,indexes)
            entry=dict(s['auto_entry'])
            composite=None
            if keys:
                cursor=entry.get('cursor_column',keys[0])
                if cursor not in keys: raise ValueError('Requested automatic cursor is not a non-null unique integer index')
            else:
                candidates=composite_integer_keys(schema,indexes)
                if entry.get('cursor_column') is not None:
                    candidates=[k for k in candidates if k[0]==entry['cursor_column']]
                if not candidates: raise ValueError('Automatic table copy requires a non-null integer PRIMARY or UNIQUE index; no safe cursor discovered')
                composite=candidates[0]; cursor=composite[0]
                if entry['sync_mode']!='full_scan': raise ValueError('Automatic composite keys require full_scan')
                entry['cursor_validation']='grouped_integer'
            entry.update(cursor_column=cursor,columns={k:k for k in schema})
            if entry.get('date_join'):
                entry['columns']['CWD_BoardEventTime']='CWD_BoardEventTime'
            if entry.get('sync_mode')=='full_scan': entry.setdefault('reset_anchor_fields',[cursor])
            resolved=_mapped_config(s['auto_base'],entry,ident,source_id,auto=True)
            if composite:
                resolved['auto_composite_key']=list(composite)
                resolved['key_columns']=list(composite)
            resolved.update(auto_schema=True,auto_types={k:r[1] for k,r in schema.items()},binary_columns=[k for k,r in schema.items() if BINARY.match(r[1])],_config_name=s.get('_config_name',''))
            return resolved
    except (OSError,pymysql.err.OperationalError,pymysql.err.InterfaceError) as exc:
        code=exc.args[0] if exc.args else '?'
        raise SourceUnavailable(f'MySQL automatic schema discovery unavailable (code {code})') from exc
    finally: conn.close()


def _mapped_config(raw, entry, ident, source_id, auto=False):
    if not isinstance(entry,dict): raise ValueError('Each tables entry must be an object')
    if type(entry.get('enabled',True)) is not bool: raise ValueError('Table enabled must be boolean')
    machine, suffix = raw.get('id'), entry.get('id')
    if not all(isinstance(v,str) and source_id.fullmatch(v) for v in (machine,suffix)):
        raise ValueError('Invalid machine or table id')
    sid=machine+'.'+suffix
    if len(sid)>64: raise ValueError('Combined machine/table id too long')
    conn=raw.get('connection')
    if not isinstance(conn,dict): raise ValueError('connection object required')
    conn=dict(conn)
    for k in ('host','user','database','password_env'):
        if not isinstance(conn.get(k),str) or not conn[k].strip(): raise ValueError(f'connection.{k} required')
    if 'password' in conn or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*',conn['password_env']):
        raise ValueError('Use password_env with an environment variable name, never password in JSON')
    conn.setdefault('port',3306)
    if type(conn['port']) is not int or not 1<=conn['port']<=65535: raise ValueError('Invalid connection port')
    if 'ssl_ca' in conn and (not isinstance(conn['ssl_ca'],str) or not conn['ssl_ca']): raise ValueError('ssl_ca must be a CA path')
    quote(conn['database'])
    source,cursor=entry.get('source_table'),entry.get('cursor_column')
    quote(source); quote(cursor); ident(entry.get('table'))
    cols=entry.get('columns')
    if not isinstance(cols,dict) or not 1<=len(cols)<=(1000 if auto else 100): raise ValueError('columns must map 1–1000 fields in automatic mode' if auto else 'columns must map 1–100 fields')
    for k,v in cols.items(): quote(k); auto_name(v) if auto else ident(v)
    if len({k.casefold() for k in cols})!=len(cols) or len({v.casefold() for v in cols.values()})!=len(cols):
        raise ValueError('Repeated source or destination column')
    if cursor not in cols: raise ValueError('Map cursor_column in columns')
    source_type=entry.get('source_type','table')
    if source_type not in ('table','view'): raise ValueError('source_type must be table or view')
    validation=entry.get('cursor_validation','unique_integer' if source_type=='table' else None)
    grouped=validation=='grouped_integer'
    if source_type=='view' and validation not in ('unique_integer','grouped_integer'):
        raise ValueError('Views require explicit cursor_validation=unique_integer or grouped_integer')
    if grouped and source_type!='view' and not auto: raise ValueError('grouped_integer currently requires a view')
    mode=entry.get('sync_mode','incremental')
    if mode not in ('incremental','full_scan'): raise ValueError('Invalid sync_mode')
    if grouped and mode!='full_scan': raise ValueError('grouped_integer requires full_scan')
    group_cap=entry.get('max_group_rows',5000)
    if type(group_cap) is not int or not 1<=group_cap<=20000: raise ValueError('max_group_rows must be 1–20000')
    if any(k in entry.get('processing',{}) for k in ('window_seconds','cool_seconds')):
        raise ValueError('Set window_seconds and cool_seconds in machine-level processing, not table processing')
    processing=controls.validate(raw.get('processing',{}), {'batch_size':entry['batch_size']} if 'batch_size' in entry else {}, entry.get('processing',{}))
    batch=processing['batch_size']
    if type(batch) is not int or not 1<=batch<=5000: raise ValueError('batch_size must be 1–5000')
    if grouped and group_cap<batch: raise ValueError('max_group_rows must be at least batch_size')
    policy = df.validate(entry.get('date_filter',raw.get('date_filter')), cols.values(), allow_filename=False)
    date_join=entry.get('date_join')
    if date_join and (not isinstance(date_join,dict) or set(date_join)!={'table','local_key','remote_key','field'}): raise ValueError('Invalid date_join')
    if date_join:
        for v in date_join.values(): quote(v)
    missing_policy=entry.get('missing_column_policy','error')
    if missing_policy not in ('error','null'): raise ValueError('missing_column_policy must be error or null')
    required=entry.get('required_columns',[])
    if not isinstance(required,list) or any(not isinstance(k,str) or k not in cols for k in required): raise ValueError('required_columns must list mapped source fields')
    replay=entry.get('replay_token')
    if replay is not None and (not isinstance(replay,str) or not replay.strip() or len(replay)>128): raise ValueError('replay_token must be a nonempty string up to 128 characters')
    read_timeout=entry.get('read_timeout_seconds',15)
    if type(read_timeout) is not int or not 5<=read_timeout<=600: raise ValueError('read_timeout_seconds must be 5–600')
    progress=entry.get('log_progress',False)
    if type(progress) is not bool: raise ValueError('log_progress must be boolean')
    generation=entry.get('reset_generation',0)
    if type(generation) is not int or not 0<=generation<=2**63-1: raise ValueError('reset_generation must be a nonnegative integer')
    anchors=entry.get('reset_anchor_fields',[cursor] if grouped else [cursor]+sorted(k for k in cols if k!=cursor))
    if not isinstance(anchors,list) or any(not isinstance(k,str) or k not in cols for k in anchors) or cursor not in anchors or len(set(anchors))!=len(anchors): raise ValueError('reset_anchor_fields must be distinct mapped source fields including cursor_column')
    return dict(cursor_validation=validation,max_group_rows=group_cap,missing_column_policy=missing_policy,required_columns=required,replay_token=replay,read_timeout_seconds=read_timeout,log_progress=progress,source_type=source_type,reset_generation=generation,reset_anchor_fields=anchors,reset_anchor_explicit=('reset_anchor_fields' in entry),id=sid,machine_id=machine,type='mysql',connection=conn,source_table=source,cursor_column=cursor,
        table=entry['table'],columns=cols,key_columns=[] if grouped else [cols[cursor]],trim_strings=False,dedup_mode='content',sync_mode=mode,batch_size=batch,date_filter=policy,date_join=date_join,processing=processing)

def contract(s,digest):
    c=s['connection']
    identity={'type':'mysql','version':1,'location':[c['host'],c['port'],c['database'],s['source_table']],
        'cursor':s['cursor_column'],'key':s['key_columns'],'mode':s['sync_mode']}
    if s.get('auto_schema'):
        identity.update(version=3, strategy='auto-all-columns')
    if s.get('auto_composite_key'):
        identity.update(version=4, strategy='auto-composite-integer')
    elif s.get('cursor_validation')=='grouped_integer':
        identity.update(version=2, strategy='grouped-content', columns=s['columns'])
    return digest(identity)

def init(conn):
    with conn.cursor() as c:
        c.execute(f'''CREATE TABLE IF NOT EXISTS `{STATE}` (
          source_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
          last_id DECIMAL(65,0) NULL, processed_at DATETIME(6) NOT NULL,
          date_filter_hash BINARY(32) NULL
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4''')
        c.execute(f'SHOW COLUMNS FROM `{STATE}` LIKE %s', ('date_filter_hash',))
        if not c.fetchone():
            c.execute(f'ALTER TABLE `{STATE}` ADD COLUMN date_filter_hash BINARY(32) NULL')
    conn.commit()

def checkpoint_fingerprint(s):
    base=df.fingerprint(s.get('date_filter'))
    token=s.get('replay_token')
    if token is None: return base
    return hashlib.sha256(b'cwd-sql-replay-v1\0'+(base or b'')+b'\0'+token.encode()).digest()


def checkpoint(conn,s):
    with conn.cursor() as c:
        c.execute(f'SELECT last_id,date_filter_hash FROM `{STATE}` WHERE source_id=%s',(s['id'],))
        row=c.fetchone()
    conn.commit()
    return int(row[0]) if row and row[0] is not None and row[1] == checkpoint_fingerprint(s) else None

def raw_checkpoint(conn,s):
    with conn.cursor() as c:
        c.execute(f'SELECT last_id FROM `{STATE}` WHERE source_id=%s',(s['id'],)); row=c.fetchone()
    conn.commit()
    return int(row[0]) if row and row[0] is not None else None

def connect(s,root):
    import pymysql
    c=s['connection']; pw=settings(root).get(c['password_env'])
    if pw is None: raise ValueError(f'Missing {c["password_env"]} in .env')
    tls={'ssl_ca':c['ssl_ca'],'ssl_verify_cert':True,'ssl_verify_identity':True} if c.get('ssl_ca') else {}
    try:
        return pymysql.connect(host=c['host'],port=c['port'],user=c['user'],password=pw,database=c['database'],
            charset='utf8mb4',autocommit=True,connect_timeout=5,read_timeout=s.get('read_timeout_seconds',15),write_timeout=5,**tls)
    except (OSError,pymysql.err.OperationalError,pymysql.err.InterfaceError) as e:
        code=e.args[0] if e.args and isinstance(e.args[0],int) else '?'
        raise SourceUnavailable(f'MySQL connection unavailable (code {code})') from e

def start_snapshot(c, pymysql):
    c.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
    try:
        c.execute('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
    except pymysql.err.ProgrammingError as exc:
        if not exc.args or exc.args[0] not in (1064,1235): raise
        # Older MySQL supports snapshots but not the READ ONLY modifier.
        # All source queries are SELECT/SHOW; use a SELECT-only account as well.
        c.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
        c.execute('START TRANSACTION WITH CONSISTENT SNAPSHOT')

def validate_view_page(rows,index,last,batch):
    previous=last
    for row in rows:
        key=row[index]
        if type(key) is not int or (previous is not None and key<=previous):
            raise ValueError('View cursor is NULL, non-integer or non-unique; checkpoint unchanged')
        previous=key
    return rows[:batch]

def validate_group_rows(rows,index,last):
    previous=last
    for row in rows:
        key=row[index]
        if type(key) is not int or (last is not None and key<=last) or (previous is not None and key<previous):
            raise ValueError('Grouped view cursor must be non-null integer in ascending order; checkpoint unchanged')
        previous=key


def grouped_page(c,table,cursor,fields,rows,index,last,batch,cap):
    """Never commit a page that splits an equal-cursor group. Bounded overflow read."""
    validate_group_rows(rows,index,last)
    if len(rows)<=batch or rows[batch-1][index]!=rows[batch][index]:
        return rows[:batch]
    boundary=rows[batch-1][index]
    prefix=[row for row in rows[:batch] if row[index]<boundary]
    if prefix: return prefix
    c.execute(f'SELECT {fields} FROM {table} WHERE {cursor}=%s ORDER BY {cursor} LIMIT %s',(boundary,cap+1))
    complete=c.fetchall()
    if len(complete)>cap: raise ValueError(f'Board group exceeds max_group_rows={cap}; checkpoint unchanged')
    if len(complete)<len(rows) or any(row[index]!=boundary for row in complete):
        raise ValueError('Inconsistent grouped snapshot; checkpoint unchanged')
    validate_group_rows(complete,index,last)
    return complete


def select_fields(s,schema,guard=None):
    missing=set(s['columns'])-set(schema)
    required={s['cursor_column'],*s.get('required_columns',[]),*s.get('reset_anchor_fields',[])}
    if guard is not None: required.update(guard.fields)
    if s.get('date_filter'):
        required.update(k for k,v in s['columns'].items() if v==s['date_filter']['field'])
    blocked=missing if s.get('missing_column_policy','error')=='error' else missing & required
    if blocked: raise ValueError(f'Missing source fields: {sorted(blocked)}')
    return ','.join(quote(k) if k in schema else 'NULL AS '+quote(k) for k in s['columns']),sorted(missing)


def page(s,last,root,guard=None,diagnostic=None):
    import pymysql
    stage='connect'
    conn=connect(s,root)
    try:
        with conn.cursor() as c:
            table=quote(s['source_table']); cursor=quote(s['cursor_column'])
            view=s.get('source_type')=='view'
            grouped=s.get('cursor_validation')=='grouped_integer'
            stage='start snapshot'
            if guard is not None or view or grouped: start_snapshot(c,pymysql)
            stage='validate source type'
            if view:
                c.execute('SELECT TABLE_TYPE FROM information_schema.TABLES WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s',(s['connection']['database'],s['source_table']))
                meta=c.fetchone()
                if not meta or meta[0]!='VIEW': raise ValueError('source_type=view requires a real MySQL view')
            elif not s.get('auto_schema'):
                c.execute(f'SHOW INDEX FROM {table} WHERE Key_name=%s',('PRIMARY',))
                ix=c.fetchall()
                if len(ix)!=1 or ix[0][4]!=s['cursor_column']: raise ValueError('cursor_column must be the single-column PRIMARY KEY')
            stage='inspect source columns'
            c.execute(f'SHOW COLUMNS FROM {table}')
            column_rows={r[0]:r for r in c.fetchall()}
            schema={k:r[1] for k,r in column_rows.items()}
            if s.get('auto_schema'):
                if schema!=s['auto_types']: raise ValueError('Source schema changed during discovery; retrying before checkpoint')
                c.execute(f'SHOW INDEX FROM {table}')
                indexes=c.fetchall()
                if s.get('auto_composite_key'):
                    if tuple(s['auto_composite_key']) not in composite_integer_keys(column_rows,indexes): raise ValueError('Automatic composite key no longer uniquely indexed')
                elif s['cursor_column'] not in unique_integer_keys(column_rows,indexes): raise ValueError('Automatic source cursor no longer uniquely indexed')
            if not re.match(r'^(tinyint|smallint|mediumint|int|integer|bigint)(?:\b|\()',schema.get(s['cursor_column'],''),re.I):
                raise ValueError('cursor_column must be an integer PRIMARY KEY')
            fields,missing=select_fields(s,schema,guard)
            if diagnostic is not None: diagnostic.update(missing_optional_fields=missing)
            stage='check NULL view cursor'
            if view and last is None:
                c.execute(f'SELECT {cursor} FROM {table} WHERE {cursor} IS NULL LIMIT 1')
                if c.fetchone() is not None: raise ValueError('View cursor contains NULL; checkpoint unchanged')
            stage='check saved reset anchor'
            if guard is not None: guard.inspect(c,table,cursor,quote)
            stage='check checkpoint uniqueness'
            if view and not grouped and last is not None:
                c.execute(f'SELECT {cursor} FROM {table} WHERE {cursor}=%s LIMIT 2',(last,))
                if len(c.fetchall())>1: raise ValueError('View cursor is no longer unique at checkpoint; checkpoint unchanged')
            stage='fetch ordered page'
            where='' if last is None else f' WHERE {cursor}>%s'
            limit=s['batch_size']+int(view or grouped)
            params=(limit,) if last is None else (last,limit)
            c.execute(f'SELECT {fields} FROM {table}{where} ORDER BY {cursor} LIMIT %s',params)
            rows=c.fetchall()
            if grouped:
                stage='fetch complete board group'
                return grouped_page(c,table,cursor,fields,rows,list(s['columns']).index(s['cursor_column']),last,s['batch_size'],s['max_group_rows'])
            return validate_view_page(rows,list(s['columns']).index(s['cursor_column']),last,s['batch_size']) if view else rows
    except (OSError,pymysql.err.OperationalError,pymysql.err.InterfaceError) as e:
        code=e.args[0] if e.args and isinstance(e.args[0],int) else '?'
        if code in (1044,1142,1143,1227,1054,1146): raise ValueError(f'Source table/field/permission error (code {code})') from e
        raise SourceUnavailable(f'MySQL read unavailable at {stage} (code {code})') from e
    finally: conn.close()

def ingest(conn,s,rows,last,ident,row_hash,normalize,audit=None,guard=None):
    cols=list(s['columns'].values()); index=list(s['columns']).index(s['cursor_column'])
    names=','.join(['`_cwd_hash`','`_cwd_file`','`_cwd_sheet`','`_cwd_row`','`_cwd_imported_utc`']+[column_ident(s,k,ident) for k in cols])
    params=','.join(['%s']*(5+len(cols)))
    update='`_cwd_hash`=`_cwd_hash`' if s['sync_mode']=='incremental' else ','.join(f'{column_ident(s,k,ident)}=VALUES({column_ident(s,k,ident)})' for k in cols)
    sql=f'INSERT INTO {ident(s["table"])} ({names}) VALUES ({params}) ON DUPLICATE KEY UPDATE {update}'
    label=s['connection']['database']+'.'+s['source_table']
    if guard is not None and guard.generation: label+=f'#generation={guard.generation}'
    now=dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    batch=[]
    grouped=s.get('cursor_validation')=='grouped_integer'
    if grouped: validate_group_rows(rows,index,last)
    counts=ops.Counts() if audit is not None else None
    composite_indexes=[list(s['columns']).index(k) for k in s.get('auto_composite_key',[])]
    seen_keys=set()
    try:
        for row in rows:
            if len(row)!=len(cols): raise ValueError('Unexpected source row width')
            key=row[index]
            if composite_indexes:
                identity=tuple(row[i] for i in composite_indexes)
                if any(type(v) is not int for v in identity) or identity in seen_keys:
                    raise ValueError('Invalid or repeated composite key; checkpoint unchanged')
                seen_keys.add(identity)
            if type(key) is not int or (last is not None and (key<last if grouped else key<=last)): raise ValueError('Cursor must be strictly increasing integer IDs' if not grouped else 'Cursor must be ordered integer IDs')
            last=key
            rec={}
            for k,v in zip(cols,row):
                if isinstance(v,(bytes,bytearray,memoryview)):
                    if k not in s.get('binary_columns',[]): raise ValueError('Binary source fields are not supported for this mapping')
                    rec[k]=bytes(v)
                elif k in s.get('binary_columns',[]) and v is not None:
                    raise ValueError('Expected binary value for '+k)
                else: rec[k]=v if isinstance(v,str) else normalize(v,False)
            try:
                if not df.accepts(s.get('date_filter'),dict(zip(cols,row))):
                    continue
            except ValueError as exc:
                raise ValueError(f'Invalid event date at source ID {key}; checkpoint unchanged: {exc}') from exc
            h=row_hash(s,rec,label,'',0)
            batch.append((guard.hash(h) if guard is not None else h,label,'',0,now,*(rec[k] for k in cols)))
        if not rows and s['sync_mode']=='incremental' and (guard is None or not guard.dirty): return 0,0
        if not rows and s['sync_mode']!='incremental': last=None
        with conn.cursor() as c:
            affected=(counts.write(c,ident(s["table"]),sql,batch) if counts is not None else c.executemany(sql,batch)) if batch else 0
            policy_hash=checkpoint_fingerprint(s)
            args=(s['id'],last,policy_hash) if policy_hash else (s['id'],last)
            hash_value='%s' if policy_hash else 'NULL'
            c.execute(f'''INSERT INTO `{STATE}` (source_id,last_id,processed_at,date_filter_hash) VALUES (%s,%s,UTC_TIMESTAMP(6),{hash_value})
                ON DUPLICATE KEY UPDATE last_id=VALUES(last_id),processed_at=VALUES(processed_at),date_filter_hash=VALUES(date_filter_hash)''',args)
            if guard is not None:
                guard.observe(rows); guard.save(c)
            if audit is not None and rows:
                audit.record(c,s,'sql:'+s['source_table'],counts,seen=len(rows),excluded=len(rows)-len(batch))
        conn.commit()
        return len(batch),affected
    except BaseException:
        conn.rollback(); raise
