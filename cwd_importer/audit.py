"""Persistent operational accounting; data/checkpoint/reconciliation share a transaction.
No raw failed records are copied: the original source is replayed on retry.
"""
import hashlib
import json
import re
import os

STATUS='_cwd_machine_status'
SUMMARY='_cwd_import_summary'
FAILURES='_cwd_failed_records'
DAILY='_cwd_import_daily'

def unit_hash(unit):
    if unit.startswith('file:') and os.environ.get('CWD_PATH_CASE','windows' if os.name=='nt' else 'native')=='windows':
        unit=unit.casefold()
    return hashlib.sha256(unit.encode('utf-8')).digest()
def safe_reason(value):
    # Fixed messages only; exception text may contain cell values or credentials.
    message=str(value).lower()
    for token,reason in (
        ('missing or repeated header','Required/date/key header missing or ambiguous'),
        ('no configured headers','No mapped source headers found'),
        ('header row','Configured header row missing'),
        ('invalid event date','Invalid or missing event date'),
        ('no event date found','Date missing from filename'),
        ('blank required field','Required field blank'),
        ('blank unique key','Unique key blank'),
        ('malformed record','Wrong number of fields'),
        ('malformed csv','Malformed CSV record'),
        ('invalid text encoding','Invalid text encoding'),
        ('unterminated final line','Incomplete final line'),
        ('parser stopped','Parser stopped; unread remainder'),
        ('missing source fields','Required SQL source field missing'),
        ('sql reset suspected','SQL reset suspected; operator review required'),
        ('sql reset anchor fields changed','SQL reset anchor fields changed; restore original anchor fields'),
        ('reset_generation','Invalid SQL reset generation; verify saved generation'),
        ('primary key','Invalid SQL cursor or primary key'),
        ('binary source fields','Unsupported binary source field'),
        ('source identity/table changed','Identity change blocked'),
        ('rewritten','Source changed during snapshot'),
        ('truncated','Source truncated during snapshot'),
        ('prefix changed','Source prefix changed during snapshot')):
        if token in message: return reason
    if isinstance(value,BaseException):
        code=value.args[0] if value.args and type(value.args[0]) is int else None
        return type(value).__name__+(f' (code {code})' if code is not None else '')
    return 'Source validation or read issue'

class Counts:
    def __init__(self): self.new=0; self.known=0; self.affected=0
    def write(self,c,table,sql,batch):
        if not batch: return 0
        hashes=list(dict.fromkeys(row[0] for row in batch))
        c.execute(f'SELECT `_cwd_hash` FROM {table} WHERE `_cwd_hash` IN ({",".join(["%s"]*len(hashes))}) FOR UPDATE',tuple(hashes))
        existing={r[0] for r in c.fetchall()}
        for row in batch:
            if row[0] in existing: self.known+=1
            else: self.new+=1; existing.add(row[0])
        affected=c.executemany(sql,batch); self.affected+=affected
        return affected

class Audit:
    def __init__(self,conn): self.conn=conn
    def init(self):
        with self.conn.cursor() as c:
            c.execute(f'''CREATE TABLE IF NOT EXISTS `{STATUS}` (
              source_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
              machine_id VARCHAR(64) NOT NULL, config_file VARCHAR(255) NOT NULL,
              status VARCHAR(32) NOT NULL, detail VARCHAR(200) NOT NULL,
              last_attempt_utc DATETIME(6) NULL, last_success_utc DATETIME(6) NULL,
              updated_utc DATETIME(6) NOT NULL, files_seen BIGINT NULL,
              units_processed BIGINT NOT NULL DEFAULT 0
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4''')
            c.execute(f'''CREATE TABLE IF NOT EXISTS `{SUMMARY}` (
              source_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
              unit_hash BINARY(32) NOT NULL, source_unit TEXT NOT NULL,
              status VARCHAR(32) NOT NULL, rows_seen BIGINT NULL,
              new_rows BIGINT NULL, known_rows BIGINT NULL, date_excluded BIGINT NULL,
              rejected_rows BIGINT NULL, ignored_rows BIGINT NULL,
              affected_rows BIGINT NULL, warning_count BIGINT NOT NULL,
              count_complete TINYINT NOT NULL, checked_utc DATETIME(6) NOT NULL,
              PRIMARY KEY(source_id,unit_hash)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4''')
            c.execute(f'''CREATE TABLE IF NOT EXISTS `{FAILURES}` (
              source_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
              unit_hash BINARY(32) NOT NULL, source_unit TEXT NOT NULL,
              status VARCHAR(16) NOT NULL, reason VARCHAR(200) NOT NULL,
              rejected_rows BIGINT NULL, row_examples TEXT NULL,
              attempts BIGINT NOT NULL DEFAULT 1, first_failed_utc DATETIME(6) NOT NULL,
              last_failed_utc DATETIME(6) NOT NULL, resolved_utc DATETIME(6) NULL,
              PRIMARY KEY(source_id,unit_hash), KEY(status,resolved_utc)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4''')
            c.execute(f'''CREATE TABLE IF NOT EXISTS `{DAILY}` (
              source_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
              day_utc DATE NOT NULL, scans BIGINT NOT NULL, rows_seen BIGINT NOT NULL,
              new_rows BIGINT NOT NULL, known_rows BIGINT NOT NULL, date_excluded BIGINT NOT NULL,
              rejected_rows BIGINT NOT NULL, ignored_rows BIGINT NOT NULL, incomplete_scans BIGINT NOT NULL,
              PRIMARY KEY(source_id,day_utc)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4''')
        self.conn.commit()
    def status(self,s,state,detail='',files=None,units=0,attempt=True,success=False):
        with self.conn.cursor() as c:
            c.execute(f'''INSERT INTO `{STATUS}` (source_id,machine_id,config_file,status,detail,last_attempt_utc,last_success_utc,updated_utc,files_seen,units_processed)
              VALUES (%s,%s,%s,%s,%s,IF(%s,UTC_TIMESTAMP(6),NULL),IF(%s,UTC_TIMESTAMP(6),NULL),UTC_TIMESTAMP(6),%s,%s)
              ON DUPLICATE KEY UPDATE machine_id=VALUES(machine_id),config_file=VALUES(config_file),status=VALUES(status),detail=VALUES(detail),
              last_attempt_utc=COALESCE(VALUES(last_attempt_utc),last_attempt_utc),last_success_utc=COALESCE(VALUES(last_success_utc),last_success_utc),
              updated_utc=VALUES(updated_utc),files_seen=VALUES(files_seen),units_processed=VALUES(units_processed)''',
              (s['id'],s.get('machine_id',s['id']),s.get('_config_name','')[:255],state,detail[:200],attempt,success,files,units))
        self.conn.commit()
    def config_states(self,sources,issues):
        # Existing status rows survive restart; inactive configurations are not called online.
        active={s['id'] for s in sources}
        with self.conn.cursor() as c:
            c.execute(f'SELECT source_id,machine_id,config_file,status FROM `{STATUS}`')
            existing=c.fetchall()
        self.conn.commit()
        # Register enabled sources before their first worker cycle, including queued workers.
        known={row[0]:row[3] for row in existing}
        for source in sources:
            if source['id'] not in known or known[source['id']] in ('PAUSED','CONFIG_ERROR'):
                self.status(source,'WAITING','Enabled; waiting for first worker cycle',attempt=False)
        for sid,machine,name,state in existing:
            if sid not in active:
                bad=name in issues or name.split('#')[0] in issues
                target='CONFIG_ERROR' if bad else 'PAUSED'
                if state!=target: self.status({'id':sid,'machine_id':machine,'_config_name':name},target,'Configuration invalid' if bad else 'Disabled or removed',attempt=False)
        for name in issues:
            # Synthetic ID cannot collide with valid configured machine IDs.
            sid='!'+hashlib.sha256(name.encode()).hexdigest()[:40]
            self.status({'id':sid,'machine_id':name[:64],'_config_name':name[:255]},'CONFIG_ERROR','Invalid JSON or mapping; see terminal',attempt=False)
    def pending(self,sid):
        with self.conn.cursor() as c:
            c.execute(f'SELECT COUNT(*) FROM `{FAILURES}` WHERE source_id=%s AND status=%s',(sid,'PENDING'))
            n=c.fetchone()[0]
        self.conn.commit(); return n
    def record(self,c,s,unit,counts,*,seen,excluded=0,rejected=0,ignored=0,warnings=0,complete=True,pending=False,examples=(),state=None):
        if seen is not None and counts is not None and seen != counts.new+counts.known+excluded+rejected+ignored:
            raise RuntimeError('Reconciliation mismatch; transaction rolled back')
        state=state or ('PENDING' if pending else 'COMPLETE')
        key=unit_hash(unit)
        c.execute(f'''INSERT INTO `{SUMMARY}` (source_id,unit_hash,source_unit,status,rows_seen,new_rows,known_rows,date_excluded,rejected_rows,ignored_rows,affected_rows,warning_count,count_complete,checked_utc)
          VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,UTC_TIMESTAMP(6))
          ON DUPLICATE KEY UPDATE source_unit=VALUES(source_unit),status=VALUES(status),rows_seen=VALUES(rows_seen),new_rows=VALUES(new_rows),known_rows=VALUES(known_rows),date_excluded=VALUES(date_excluded),rejected_rows=VALUES(rejected_rows),ignored_rows=VALUES(ignored_rows),affected_rows=VALUES(affected_rows),warning_count=VALUES(warning_count),count_complete=VALUES(count_complete),checked_utc=VALUES(checked_utc)''',
          (s['id'],key,unit,state,seen,counts.new if counts else None,counts.known if counts else None,excluded,rejected,ignored,counts.affected if counts else None,warnings,int(complete)))
        if counts is not None:
            c.execute(f'''INSERT INTO `{DAILY}` (source_id,day_utc,scans,rows_seen,new_rows,known_rows,date_excluded,rejected_rows,ignored_rows,incomplete_scans)
              VALUES (%s,UTC_DATE(),1,%s,%s,%s,%s,%s,%s,%s)
              ON DUPLICATE KEY UPDATE scans=scans+1,rows_seen=rows_seen+VALUES(rows_seen),new_rows=new_rows+VALUES(new_rows),
              known_rows=known_rows+VALUES(known_rows),date_excluded=date_excluded+VALUES(date_excluded),
              rejected_rows=rejected_rows+VALUES(rejected_rows),ignored_rows=ignored_rows+VALUES(ignored_rows),incomplete_scans=incomplete_scans+VALUES(incomplete_scans)''',
              (s['id'],seen or 0,counts.new,counts.known,excluded or 0,rejected or 0,ignored or 0,int(not complete)))
        if pending: self.failure(c,s,unit,'Incomplete or rejected source records',rejected,examples)
        elif complete and state=='COMPLETE':
            c.execute(f'''UPDATE `{FAILURES}` SET status='RESOLVED',resolved_utc=UTC_TIMESTAMP(6)
                WHERE source_id=%s AND unit_hash=%s AND status='PENDING' ''',(s['id'],key))
    def failure(self,c,s,unit,reason,rejected=None,examples=()):
        c.execute(f'''INSERT INTO `{FAILURES}` (source_id,unit_hash,source_unit,status,reason,rejected_rows,row_examples,attempts,first_failed_utc,last_failed_utc,resolved_utc)
          VALUES (%s,%s,%s,'PENDING',%s,%s,%s,1,UTC_TIMESTAMP(6),UTC_TIMESTAMP(6),NULL)
          ON DUPLICATE KEY UPDATE source_unit=VALUES(source_unit),status='PENDING',reason=VALUES(reason),rejected_rows=VALUES(rejected_rows),row_examples=VALUES(row_examples),attempts=attempts+1,last_failed_utc=VALUES(last_failed_utc),resolved_utc=NULL''',
          (s['id'],unit_hash(unit),unit,reason if isinstance(reason,str) else safe_reason(reason),rejected,json.dumps(list(examples))))
    def failed(self,s,unit,exc):
        # Called only after rollback. Never claim data was committed on failure.
        with self.conn.cursor() as c:
            match=re.search(r'(?:source ID|Row) (\d+)',str(exc),re.I)
            examples=[{'row_or_source_id':int(match.group(1)), 'reason':safe_reason(exc)}] if match else []
            self.failure(c,s,unit,exc,examples=examples)
            self.record(c,s,unit,None,seen=None,excluded=None,rejected=None,ignored=None,complete=False,state='FAILED')
        self.conn.commit()
    def prune(self):
        # Pending items are never deleted by retention.
        with self.conn.cursor() as c:
            c.execute(f"DELETE FROM `{FAILURES}` WHERE status='RESOLVED' AND resolved_utc < UTC_TIMESTAMP() - INTERVAL 30 DAY LIMIT 1000")
        self.conn.commit()
