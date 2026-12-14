"""Run on the ERP side only. GET pages and commit records + cursor atomically.
Usage: python erp_pull_example.py http://IMPORTER-IP:8032/data/erp --db erp_cache.db
Run repeatedly from ERP scheduler; replace SQLite writes with your ERP transaction.
"""
import argparse,json,sqlite3,urllib.request,urllib.parse

def get(base,**params):
    url=base+('?' + urllib.parse.urlencode(params) if params else '')
    with urllib.request.urlopen(url,timeout=60) as res: return json.load(res)

def run(base,db,max_pages):
    with sqlite3.connect(db) as conn:
        conn.execute('CREATE TABLE IF NOT EXISTS records(source TEXT,record_id TEXT,sequence INTEGER,payload TEXT,PRIMARY KEY(source,record_id))')
        conn.execute('CREATE TABLE IF NOT EXISTS cursors(endpoint TEXT,source TEXT,cursor TEXT,PRIMARY KEY(endpoint,source))')
        for source in get(base)['sources']:
            state=conn.execute('SELECT cursor FROM cursors WHERE endpoint=? AND source=?',(base,source)).fetchone(); cursor=state[0] if state else None
            for _ in range(max_pages):
                page=get(base,source=source,**({'cursor':cursor} if cursor else {}))
                with conn:
                    conn.executemany('''INSERT INTO records VALUES(?,?,?,?) ON CONFLICT(source,record_id) DO UPDATE SET sequence=excluded.sequence,payload=excluded.payload WHERE excluded.sequence>=records.sequence''',[(source,r['record_id'],r['sequence'],json.dumps(r,ensure_ascii=False)) for r in page['records']])
                    cursor=page['next_cursor']; conn.execute('INSERT INTO cursors VALUES(?,?,?) ON CONFLICT(endpoint,source) DO UPDATE SET cursor=excluded.cursor',(base,source,cursor))
                print(source,page['phase'],page['record_count'])
                if not page['has_more']: break
if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('url');p.add_argument('--db',default='erp_cache.db');p.add_argument('--max-pages',type=int,default=1000);a=p.parse_args();run(a.url.rstrip('/'),a.db,a.max_pages)
