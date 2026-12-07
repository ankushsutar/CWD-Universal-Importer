"""Indexed, durable SQL generation guard. No source writes or COUNT(*) scans."""
import hashlib
import json

TABLE='_cwd_sql_guard'

class ResetDetected(ValueError): pass

def fingerprint(values):
    # repr preserves distinctions between NULL, text, numbers, bytes, datetimes.
    return hashlib.sha256(json.dumps([repr(v) for v in values],ensure_ascii=False,separators=(',',':')).encode()).digest()

def init(conn):
    with conn.cursor() as c:
        c.execute(f'''CREATE TABLE IF NOT EXISTS `{TABLE}` (
            source_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
            generation BIGINT UNSIGNED NOT NULL, high_id DECIMAL(65,0) NULL,
            anchor_hash BINARY(32) NULL, anchor_fields TEXT NOT NULL,
            blocked_reason VARCHAR(200) NULL, updated_utc DATETIME(6) NOT NULL
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4''')
    conn.commit()

class Guard:
    def __init__(self,conn,s,legacy_last=None):
        self.conn=conn; self.s=s; self.generation=s.get('reset_generation',0)
        self.fields=s.get('reset_anchor_fields',[s['cursor_column']]+sorted(k for k in s['columns'] if k!=s['cursor_column']))
        self.fields_json=json.dumps(self.fields,ensure_ascii=False,separators=(',',':'))
        self.high=None; self.anchor=None; self.blocked=None; self.changed=False; self.dirty=False
        with conn.cursor() as c:
            c.execute(f'SELECT generation,high_id,anchor_hash,anchor_fields,blocked_reason FROM `{TABLE}` WHERE source_id=%s',(s['id'],)); row=c.fetchone()
        conn.commit()
        if row:
            old,high,anchor,fields,blocked=row
            if self.generation==old:
                if fields!=self.fields_json:
                    old_fields=json.loads(fields)
                    if not s.get('reset_anchor_explicit') and set(old_fields)<=set(s['columns']):
                        self.fields=old_fields; self.fields_json=fields
                    else: raise ValueError('SQL reset anchor fields changed; restore original fields')
                self.high=int(high) if high is not None else None; self.anchor=anchor; self.blocked=blocked
            elif self.generation==old+1:
                self.changed=self.dirty=True
            else: raise ValueError('SQL reset_generation must match saved generation or increase by exactly one')
        else:
            if self.generation!=0: raise ValueError('First SQL reset_generation must be 0')
            self.high=legacy_last; self.dirty=True
        if self.blocked: raise ResetDetected(self.blocked)
    def reject(self,reason):
        self.blocked=reason; self.dirty=True
        # Persist latch before reporting. A later source recovery cannot silently clear it.
        try:
            with self.conn.cursor() as c: self.save(c)
            self.conn.commit()
        except BaseException:
            self.conn.rollback(); raise
        raise ResetDetected(reason)
    def inspect(self,c,table,key,quote):
        if self.s['sync_mode']!='incremental' or self.high is None: return
        c.execute(f'SELECT {key} FROM {table} ORDER BY {key} DESC LIMIT 1'); row=c.fetchone()
        if not row or row[0]<self.high: self.reject('SQL reset suspected: source maximum ID below committed high-water mark')
        fields=','.join(quote(k) for k in self.fields)
        if self.s.get('source_type')=='view':
            c.execute(f'SELECT {fields} FROM {table} WHERE {key}=%s LIMIT 2',(self.high,))
            matches=c.fetchall()
            if len(matches)>1: self.reject('SQL view cursor is no longer unique at committed anchor')
            anchor=matches[0] if matches else None
        else:
            c.execute(f'SELECT {fields} FROM {table} WHERE {key}=%s',(self.high,)); anchor=c.fetchone()
        if anchor is None: self.reject('SQL reset suspected: committed anchor ID missing (or source purged)')
        value=fingerprint(anchor)
        if self.anchor is not None and value!=self.anchor: self.reject('SQL reset suspected: committed anchor content changed')
        if self.anchor is None: self.anchor=value; self.dirty=True
    def observe(self,rows):
        if not rows or self.s['sync_mode']!='incremental': return
        columns=list(self.s['columns']); row=rows[-1]; key=row[columns.index(self.s['cursor_column'])]
        if self.high is None or key>=self.high:
            self.high=key; self.anchor=fingerprint([row[columns.index(k)] for k in self.fields]); self.dirty=True
    def hash(self,original):
        if not self.generation: return original
        return hashlib.sha256(b'cwd-sql-generation-v1\0'+str(self.generation).encode()+b'\0'+original).digest()
    def save(self,c):
        if not self.dirty: return
        c.execute(f'''INSERT INTO `{TABLE}` (source_id,generation,high_id,anchor_hash,anchor_fields,blocked_reason,updated_utc)
          VALUES (%s,%s,%s,%s,%s,%s,UTC_TIMESTAMP(6)) ON DUPLICATE KEY UPDATE generation=VALUES(generation),high_id=VALUES(high_id),anchor_hash=VALUES(anchor_hash),anchor_fields=VALUES(anchor_fields),blocked_reason=VALUES(blocked_reason),updated_utc=VALUES(updated_utc)''',
          (self.s['id'],self.generation,self.high,self.anchor,self.fields_json,self.blocked))
