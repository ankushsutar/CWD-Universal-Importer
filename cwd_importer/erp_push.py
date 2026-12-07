"""Phase 2: Bounded, checkpointed ERP/MES REST API pusher from central MySQL tables."""
import base64
import copy
import datetime as dt
import hashlib
import json
import re
import time
import uuid
from pathlib import Path
from urllib import error, parse, request

from . import audit as ops
from . import controls
from .api_source import NoRedirect, lookup
from .runtime import CONFIG_ROOT, settings
from .sql_source import SourceUnavailable, quote

STATE = '_cwd_erp_state'
STATUS = '_cwd_erp_status'
SOURCE_ID = re.compile(r'^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$')
IDENT = re.compile(r'^[A-Za-z][A-Za-z0-9_]{0,63}$')


def _digest(value):
    return hashlib.sha256(
        json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode('utf-8')
    ).digest()


def _strict_json(path):
    def unique_pairs(pairs):
        out = {}
        for key, value in pairs:
            if key in out:
                raise ValueError(f'Duplicate JSON key: {key}')
            out[key] = value
        return out

    with open(path, encoding='utf-8-sig') as f:
        return json.load(f, object_pairs_hook=unique_pairs)


def validate_target(raw):
    if not isinstance(raw, dict):
        raise ValueError('One ERP target JSON must contain one object')
    if type(raw.get('enabled', True)) is not bool:
        raise ValueError('enabled must be boolean')
    s = dict(raw)
    tid = s.get('id', '')
    if not isinstance(tid, str) or not SOURCE_ID.fullmatch(tid):
        raise ValueError(f'Invalid ERP target id: {tid!r}')
    table = s.get('source_table', '')
    if not isinstance(table, str) or not IDENT.fullmatch(table) or table.lower().startswith('_cwd_'):
        raise ValueError(f'Invalid source_table: {table!r}')
    cols = s.get('columns', '*')
    if cols != '*':
        if not isinstance(cols, dict) or not 1 <= len(cols) <= 200:
            raise ValueError('columns must be "*" or a mapping of 1-200 columns')
        for src, dst in cols.items():
            quote(src)
            if not isinstance(dst, str) or not dst.strip():
                raise ValueError(f'Invalid destination JSON field name for {src!r}')
        if len({k.casefold() for k in cols}) != len(cols) or len({v.casefold() for v in cols.values()}) != len(cols):
            raise ValueError('Repeated source or destination field in columns')
    s['columns'] = cols

    a = s.get('api')
    if not isinstance(a, dict):
        raise ValueError('api object required')
    a = dict(a)
    s['api'] = a
    u = parse.urlsplit(a.get('url', ''))
    if u.scheme not in ('http', 'https') or not u.hostname or u.username or u.password or u.fragment:
        raise ValueError('api.url must be HTTP(S) without credentials or fragment')
    a.setdefault('method', 'POST')
    if a['method'] not in ('POST', 'PUT', 'PATCH'):
        raise ValueError('api.method must be POST, PUT or PATCH')
    a.setdefault('delivery_mode', 'batch')
    if a['delivery_mode'] not in ('batch', 'single_event'):
        raise ValueError('api.delivery_mode must be batch or single_event')
    a.setdefault('records_key', 'records')
    if not isinstance(a['records_key'], str) or not a['records_key'].strip():
        raise ValueError('api.records_key must be a nonempty string')
    a.setdefault('include_metadata', True)
    if type(a['include_metadata']) is not bool:
        raise ValueError('api.include_metadata must be boolean')
    a.setdefault('derive_production', False)
    if type(a['derive_production']) is not bool:
        raise ValueError('api.derive_production must be boolean')
    a.setdefault('pass_values', ['PASS', 'OK', '0'])
    if not isinstance(a['pass_values'], list) or not all(isinstance(v, str) for v in a['pass_values']):
        raise ValueError('api.pass_values must be a list of strings')
    a.setdefault('static_fields', {})
    if not isinstance(a['static_fields'], dict):
        raise ValueError('api.static_fields must be an object')
    for k, v in a['static_fields'].items():
        if not isinstance(k, str) or not k or isinstance(v, (dict, list)):
            raise ValueError('api.static_fields must map strings to scalar values')
    if 'success_path' in a:
        if not isinstance(a['success_path'], str) or not a['success_path'].strip():
            raise ValueError('api.success_path must be a dotted path')
        if 'success_values' in a:
            vals = a['success_values']
            if not isinstance(vals, list) or not vals:
                raise ValueError('api.success_values must be a nonempty list')
            a['success_values'] = [str(v) for v in vals]
        elif 'success_value' in a:
            a['success_values'] = [str(a['success_value'])]
        else:
            raise ValueError('api.success_value or api.success_values required when api.success_path is set')
    tpl = s.setdefault('event_template', {})
    if not isinstance(tpl, dict):
        raise ValueError('event_template must be an object')
    headers = a.setdefault('headers_env', {})
    if not isinstance(headers, dict) or any(
        not isinstance(k, str)
        or not re.fullmatch(r'[A-Za-z0-9-]+', k)
        or k.lower() in ('host', 'content-length', 'content-type', 'transfer-encoding')
        or not isinstance(v, str)
        or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', v)
        for k, v in headers.items()
    ):
        raise ValueError('Invalid api.headers_env')
    if headers and u.scheme != 'https' and a.get('allow_insecure_auth') is not True:
        raise ValueError('Authentication headers require HTTPS or explicit allow_insecure_auth')
    for k, default, lo, hi in [('timeout_seconds', 30, 1, 120), ('max_response_bytes', 1048576, 256, 16777216)]:
        v = a.setdefault(k, default)
        if type(v) is not int or not lo <= v <= hi:
            raise ValueError(f'Invalid api.{k}')
    replay = s.get('replay_token')
    if replay is not None and (not isinstance(replay, str) or not replay.strip() or len(replay) > 128):
        raise ValueError('replay_token must be a nonempty string up to 128 characters')
    s['processing'] = controls.validate(s.get('processing', {}))
    return s


def erp_configs(folder):
    """Read ERP_config/*.json independently; invalid configs never block other targets."""
    folder = Path(folder)
    if not folder.is_dir():
        return {}, {}
    active, issues = {}, {}
    for path in sorted(folder.glob('*.json'), key=lambda p: p.name.casefold()):
        try:
            raw = _strict_json(path)
            if not isinstance(raw, dict):
                raise ValueError('One ERP target JSON must contain one object')
            if raw.get('enabled', True) is False:
                continue
            target = validate_target(raw)
            target['_config_name'] = path.name
            active[path.name] = target
        except Exception as exc:
            issues[path.name] = f'{type(exc).__name__}: {exc}'
    groups = {}
    for name, s in active.items():
        groups.setdefault(s['id'].casefold(), []).append(name)
    for names in groups.values():
        if len(names) > 1:
            for name in names:
                issues[name] = f'Duplicate ERP target id: {", ".join(names)}'
                active.pop(name, None)
    return active, issues


def init(conn):
    with conn.cursor() as c:
        c.execute(f'''CREATE TABLE IF NOT EXISTS `{STATE}` (
            target_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
            last_imported_utc DATETIME(6) NULL,
            last_hash BINARY(32) NULL,
            config_hash BINARY(32) NOT NULL,
            pushed_rows BIGINT UNSIGNED NOT NULL DEFAULT 0,
            updated_utc DATETIME(6) NOT NULL
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4''')
        c.execute(f'''CREATE TABLE IF NOT EXISTS `{STATUS}` (
            target_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
            config_file VARCHAR(255) NOT NULL,
            status VARCHAR(32) NOT NULL,
            detail VARCHAR(200) NOT NULL,
            last_attempt_utc DATETIME(6) NULL,
            last_success_utc DATETIME(6) NULL,
            updated_utc DATETIME(6) NOT NULL,
            pushed_total BIGINT UNSIGNED NOT NULL DEFAULT 0
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4''')
    conn.commit()


def _config_hash(s):
    return _digest({
        'source_table': s['source_table'],
        'replay_token': s.get('replay_token'),
    })


def _set_status(conn, s, state, detail='', attempt=True, success=False, pushed_total=None):
    with conn.cursor() as c:
        c.execute(
            f'''INSERT INTO `{STATUS}` (target_id,config_file,status,detail,last_attempt_utc,last_success_utc,updated_utc,pushed_total)
            VALUES (%s,%s,%s,%s,IF(%s,UTC_TIMESTAMP(6),NULL),IF(%s,UTC_TIMESTAMP(6),NULL),UTC_TIMESTAMP(6),%s)
            ON DUPLICATE KEY UPDATE config_file=VALUES(config_file),status=VALUES(status),detail=VALUES(detail),
            last_attempt_utc=COALESCE(VALUES(last_attempt_utc),last_attempt_utc),
            last_success_utc=COALESCE(VALUES(last_success_utc),last_success_utc),
            updated_utc=VALUES(updated_utc),
            pushed_total=COALESCE(VALUES(pushed_total),pushed_total)''',
            (s['id'], s.get('_config_name', '')[:255], state, detail[:200], attempt, success, pushed_total or 0),
        )
    conn.commit()


def _serialize_value(v):
    if v is None or isinstance(v, (str, int, float, bool)):
        return v
    if isinstance(v, (bytes, bytearray, memoryview)):
        return base64.b64encode(bytes(v)).decode('ascii')
    if isinstance(v, dt.datetime):
        return v.isoformat(sep=' ')
    if isinstance(v, (dt.date, dt.time)):
        return v.isoformat()
    return str(v)


def _fetch_batch(conn, s, last_utc, last_hash):
    table = quote(s['source_table'])
    batch_size = s['processing']['batch_size']
    with conn.cursor() as c:
        c.execute('SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s', (s['source_table'],))
        if not c.fetchone():
            return None, []
        if s['columns'] == '*':
            c.execute(f'SHOW COLUMNS FROM {table}')
            src_cols = [r[0] for r in c.fetchall() if not r[0].lower().startswith('_cwd_')]
            col_map = {col: col for col in src_cols}
        else:
            col_map = s['columns']
            src_cols = list(col_map)
        select_cols = ['`_cwd_hash`', '`_cwd_imported_utc`', '`_cwd_file`'] + [quote(col) for col in src_cols]
        if last_utc is not None and last_hash is not None:
            sql = (
                f'SELECT {",".join(select_cols)} FROM {table} '
                'WHERE (`_cwd_imported_utc` > %s) OR (`_cwd_imported_utc` = %s AND `_cwd_hash` > %s) '
                'ORDER BY `_cwd_imported_utc` ASC, `_cwd_hash` ASC LIMIT %s'
            )
            c.execute(sql, (last_utc, last_utc, last_hash, batch_size))
        else:
            sql = f'SELECT {",".join(select_cols)} FROM {table} ORDER BY `_cwd_imported_utc` ASC, `_cwd_hash` ASC LIMIT %s'
            c.execute(sql, (batch_size,))
        rows = c.fetchall()
    conn.commit()
    return col_map, rows


def _build_payload(s, col_map, rows):
    a = s['api']
    records = []
    dest_keys = list(col_map.values())
    for row in rows:
        row_hash, imported_utc, source_file, *values = row
        rec = {k: _serialize_value(v) for k, v in zip(dest_keys, values)}
        if a['include_metadata']:
            rec['_cwd_record_id'] = row_hash.hex() if isinstance(row_hash, (bytes, bytearray)) else str(row_hash)
            rec['_cwd_source_file'] = source_file
            rec['_cwd_imported_utc'] = _serialize_value(imported_utc)
        records.append(rec)
    payload = dict(a['static_fields'])
    payload.setdefault('target_id', s['id'])
    payload.setdefault('source_table', s['source_table'])
    payload[a['records_key']] = records
    return payload


def _set_nested(obj, dotted_key, value):
    parts = dotted_key.split('.')
    cur = obj
    for part in parts[:-1]:
        nxt = cur.get(part)
        if not isinstance(nxt, dict):
            nxt = {}
            cur[part] = nxt
        cur = nxt
    cur[parts[-1]] = value


def _build_single_event(s, col_map, row):
    a = s['api']
    row_hash, imported_utc, source_file, *values = row
    event = copy.deepcopy(s.get('event_template', {}))
    for k, v in a['static_fields'].items():
        event.setdefault(k, v)
    for dest_key, val in zip(col_map.values(), values):
        _set_nested(event, dest_key, _serialize_value(val))
    if 'event_id' not in event or not event['event_id']:
        if isinstance(row_hash, (bytes, bytearray)) and len(row_hash) >= 16:
            event['event_id'] = str(uuid.UUID(bytes=bytes(row_hash[:16])))
        else:
            event['event_id'] = str(uuid.uuid5(uuid.NAMESPACE_OID, str(row_hash)))
    event.setdefault('event_time', _serialize_value(imported_utc))
    if a['derive_production']:
        pass_set = {v.casefold() for v in a['pass_values']}
        raw_res = event.get('quality', {}).get('result') if isinstance(event.get('quality'), dict) else None
        is_pass = raw_res is not None and str(raw_res).strip().casefold() in pass_set
        if isinstance(event.get('quality'), dict) and raw_res is not None:
            event['quality']['result'] = 'PASS' if is_pass else 'FAIL'
        prod = event.setdefault('production', {})
        if isinstance(prod, dict):
            prod.setdefault('delta_good_count', 1 if is_pass else 0)
            prod.setdefault('delta_reject_count', 0 if is_pass else 1)
    if a['include_metadata']:
        event.setdefault('_cwd_record_id', row_hash.hex() if isinstance(row_hash, (bytes, bytearray)) else str(row_hash))
        event.setdefault('_cwd_source_file', source_file)
    return event


def send_batch(s, payload, root=CONFIG_ROOT):
    a = s['api']
    headers = {'Content-Type': 'application/json', 'Accept': 'application/json'}
    env = settings(root)
    for name, var in a['headers_env'].items():
        if not env.get(var):
            raise ValueError(f'Missing ERP authentication environment variable: {var}')
        headers[name] = env[var]
    body = json.dumps(payload, allow_nan=False, ensure_ascii=False).encode('utf-8')
    req = request.Request(a['url'], data=body, headers=headers, method=a['method'])
    try:
        opener = request.build_opener(request.ProxyHandler({}), NoRedirect())
        with opener.open(req, timeout=a['timeout_seconds']) as resp:
            raw = resp.read(a['max_response_bytes'] + 1)
    except error.HTTPError as exc:
        raise SourceUnavailable(f'ERP API HTTP status {exc.code}') from None
    except (OSError, error.URLError) as exc:
        raise SourceUnavailable('ERP API connection or read failed') from exc
    if len(raw) > a['max_response_bytes']:
        raise ValueError('ERP API response exceeds byte limit')
    if 'success_path' in a:
        if not raw:
            raise ValueError('ERP API returned empty response when success_path is required')
        obj = json.loads(raw.decode('utf-8-sig'))
        if str(lookup(obj, a['success_path'])) not in a['success_values']:
            raise ValueError('ERP API returned unsuccessful status')
    return len(payload[a['records_key']]) if a['delivery_mode'] == 'batch' else 1


def _save_checkpoint(conn, target_id, new_utc, new_hash, cfg_hash, pushed_total):
    with conn.cursor() as c:
        c.execute(
            f'''INSERT INTO `{STATE}` (target_id,last_imported_utc,last_hash,config_hash,pushed_rows,updated_utc)
            VALUES (%s,%s,%s,%s,%s,UTC_TIMESTAMP(6))
            ON DUPLICATE KEY UPDATE last_imported_utc=VALUES(last_imported_utc),last_hash=VALUES(last_hash),
            config_hash=VALUES(config_hash),pushed_rows=VALUES(pushed_rows),updated_utc=VALUES(updated_utc)''',
            (target_id, new_utc, new_hash, cfg_hash, pushed_total),
        )
    conn.commit()


def push_once(conn, s, root=CONFIG_ROOT):
    """Fetch one ordered batch from central MySQL, push to ERP REST API, and commit checkpoint."""
    cfg_hash = _config_hash(s)
    with conn.cursor() as c:
        c.execute(f'SELECT last_imported_utc, last_hash, config_hash, pushed_rows FROM `{STATE}` WHERE target_id=%s', (s['id'],))
        prev = c.fetchone()
    conn.commit()
    if prev and prev[2] == cfg_hash:
        last_utc, last_hash, pushed_total = prev[0], prev[1], int(prev[3] or 0)
    else:
        last_utc, last_hash, pushed_total = None, None, int(prev[3] or 0) if prev else 0

    col_map, rows = _fetch_batch(conn, s, last_utc, last_hash)
    if col_map is None:
        _set_status(conn, s, 'WAITING', 'Waiting for source table to be created', pushed_total=pushed_total)
        return 0
    if not rows:
        _set_status(conn, s, 'ONLINE', 'ERP push caught up', success=True, pushed_total=pushed_total)
        return 0

    if s['api']['delivery_mode'] == 'single_event':
        count = 0
        for row in rows:
            event = _build_single_event(s, col_map, row)
            send_batch(s, event, root=root)
            count += 1
            pushed_total += 1
            _save_checkpoint(conn, s['id'], row[1], row[0], cfg_hash, pushed_total)
        _set_status(conn, s, 'ONLINE', f'Pushed {count} event(s)', success=True, pushed_total=pushed_total)
        return count

    payload = _build_payload(s, col_map, rows)
    count = send_batch(s, payload, root=root)
    new_hash, new_utc = rows[-1][0], rows[-1][1]
    pushed_total += count
    _save_checkpoint(conn, s['id'], new_utc, new_hash, cfg_hash, pushed_total)
    _set_status(conn, s, 'ONLINE', f'Pushed {count} record(s)', success=True, pushed_total=pushed_total)
    return count


class ERPPusher:
    """Non-blocking ERP push coordinator run alongside machine ingestion."""

    def __init__(self, folder, log_fn, root=CONFIG_ROOT):
        self.folder = Path(folder)
        self.log = log_fn
        self.root = root
        self.targets = {}
        self.issues = {}
        self.next_due = {}
        self.last_error = {}

    def reload(self):
        active, issues = erp_configs(self.folder)
        for name, msg in issues.items():
            if self.issues.get(name) != msg:
                self.log(f'ERP CONFIG ERROR {name} | {msg}')
        for name, s in active.items():
            if name not in self.targets:
                self.log(f'ERP TARGET LOADED {name} | {s["id"]} -> {s["source_table"]}')
        self.targets = active
        self.issues = issues
        active_ids = {s['id'] for s in active.values()}
        for tid in set(self.next_due) - active_ids:
            self.next_due.pop(tid, None)
            self.last_error.pop(tid, None)

    def step(self, conn):
        if not self.targets:
            return
        now = time.monotonic()
        for s in self.targets.values():
            tid = s['id']
            if now < self.next_due.get(tid, 0):
                continue
            p = s['processing']
            try:
                pushed = push_once(conn, s, root=self.root)
                self.next_due[tid] = now + (0 if pushed >= p['batch_size'] else p['poll_seconds'])
                if tid in self.last_error:
                    self.log(f'ERP RECOVERED {tid}')
                    self.last_error.pop(tid, None)
            except SourceUnavailable as exc:
                msg = str(exc)
                if self.last_error.get(tid) != msg:
                    self.log(f'ERP WARNING {tid} | {msg}; retrying')
                    self.last_error[tid] = msg
                _set_status(conn, s, 'OFFLINE', msg)
                self.next_due[tid] = now + p['retry_seconds']
            except Exception as exc:
                msg = ops.safe_reason(exc)
                if self.last_error.get(tid) != msg:
                    self.log(f'ERP ERROR {tid} | {msg}')
                    self.last_error[tid] = msg
                conn.rollback()
                _set_status(conn, s, 'ERROR', msg)
                self.next_due[tid] = now + p['retry_seconds']
