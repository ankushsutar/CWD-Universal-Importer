"""Read-only diagnostics for both AOI views, from the importer host/container."""
import json
from pathlib import Path
import sys
import time
sys.path.insert(0, '/app' if Path('/app/cwd_importer').is_dir() else str(Path(__file__).resolve().parent.parent))
from cwd_importer import importer as m, sql_source as ss, date_filter as df


def inspect_destination(s):
    dest,_=m.connect(timeout=15)
    try:
        with dest.cursor() as c:
            c.execute('SELECT DATABASE()'); print('DESTINATION DATABASE',c.fetchone(),flush=True)
            c.execute('SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s',(s['table'],))
            print('DESTINATION TABLE EXISTS',bool(c.fetchone()),flush=True)
            for table,cols in [('_cwd_source_registry','source_id,table_name,provisioning'),('_cwd_sql_state','last_id,processed_at'),('_cwd_sql_guard','generation,high_id,blocked_reason'),('_cwd_machine_status','status,detail,last_success_utc'),('_cwd_import_summary','rows_seen,new_rows,known_rows,date_excluded,rejected_rows,checked_utc')]:
                c.execute(f'SELECT {cols} FROM `{table}` WHERE source_id=%s',(s['id'],))
                print(table,c.fetchall(),flush=True)
        last=ss.checkpoint(dest,s)
        print('EFFECTIVE CHECKPOINT',last,'DATE FILTER',s.get('date_filter'),flush=True)
        return last
    finally: dest.close()


def inspect_source(s,last):
    source=ss.connect(s,m.CONFIG_ROOT)
    try:
        with source.cursor() as c:
            key=ss.quote(s['cursor_column']); table=ss.quote(s['source_table'])
            c.execute('SELECT VERSION()'); print('SOURCE VERSION',c.fetchone(),flush=True)
            c.execute(f'SHOW COLUMNS FROM {table}'); schema={r[0]:r[1] for r in c.fetchall()}
            print('AVAILABLE FIELDS',sorted(schema),'MISSING MAPPED FIELDS',sorted(set(s['columns'])-set(schema)),flush=True)
            # A small first/last sample, not COUNT(*) or a full-table duplicate scan.
            dates=[ss.quote(k) for k in s['columns'] if k in schema and k.casefold()=='testtime']
            fields=','.join([key]+dates)
            for order in ('ASC','DESC'):
                c.execute(f'SELECT {fields} FROM {table} ORDER BY {key} {order} LIMIT 1')
                print('SOURCE '+('FIRST' if order=='ASC' else 'LATEST')+' CURSOR AND DATE (if mapped)',c.fetchone(),flush=True)
            if s['id'].endswith('.production'):
                c.execute('SELECT TABLE_NAME,TABLE_TYPE FROM information_schema.TABLES WHERE TABLE_SCHEMA=%s ORDER BY TABLE_NAME LIMIT 100',(s['connection']['database'],))
                print('AVAILABLE SOURCE TABLES/VIEWS (up to 100)',c.fetchall(),flush=True)
    finally: source.close()
    start=time.monotonic(); d={}
    # Full-scan end checkpoint is normal; start from beginning for diagnostic sample.
    sample_cursor=None if s['sync_mode']=='full_scan' else last
    print('Checking source sample (read only)...',flush=True)
    rows=ss.page(dict(s,batch_size=10),sample_cursor,m.CONFIG_ROOT,diagnostic=d)
    i=list(s['columns']).index(s['cursor_column'])
    print('SAMPLE',len(rows),'rows in',round(time.monotonic()-start,2),'seconds; optional fields',d.get('missing_optional_fields'),flush=True)
    if rows:
        print('CURSOR RANGE',rows[0][i],rows[-1][i],flush=True)
        print('ELIGIBLE IN SAMPLE',sum(df.accepts(s.get('date_filter'),dict(zip(s['columns'].values(),r))) for r in rows),flush=True)


def run():
    active,issues=m.machine_configs(m.CONFIG_ROOT/'Machine_config')
    print('V9.5 CONFIG VALIDATION',[(k,v['id']) for k,v in active.items()],'ERRORS',issues,flush=True)
    raw=m.strict_json(m.CONFIG_ROOT/'Machine_config'/'AOI.json')
    failed=False
    for entry in raw['tables']:
        print('\nAOI ENTRY',entry.get('id'),'MACHINE ENABLED',raw.get('enabled',True),'TABLE ENABLED',entry.get('enabled',True),flush=True)
        if not raw.get('enabled',True) or not entry.get('enabled',True): continue
        try:
            s=ss.config(raw,entry,m.ident,m.SOURCE_ID)
            print('SOURCE',s['source_table'],'DESTINATION',s['table'],'CURSOR',s['cursor_column'],flush=True)
        except Exception as exc:
            print('CONFIG DIAGNOSTIC FAILED:',m.ops.safe_reason(exc),flush=True); failed=True; continue
        last=None
        try: last=inspect_destination(s)
        except Exception as exc:
            print('DESTINATION DIAGNOSTIC FAILED:',m.ops.safe_reason(exc),flush=True); failed=True
        try: inspect_source(s,last)
        except Exception as exc:
            print('SOURCE DIAGNOSTIC FAILED:',m.ops.safe_reason(exc),flush=True); failed=True
    return int(failed or bool(issues))

if __name__=='__main__':
    try: sys.exit(run())
    except Exception as exc:
        print('DIAGNOSTIC FAILED:',m.ops.safe_reason(exc),flush=True);sys.exit(1)
