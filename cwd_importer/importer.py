#!/usr/bin/env python3
"""Configurable, read-only file ingestion into MySQL. Python 3.10+."""
import argparse
import csv
import codecs
import tempfile
import unicodedata
import datetime as dt
import hashlib
import json
import math
import os
import re
import sys
import signal
from threading import Event
import time
from pathlib import Path
from contextlib import contextmanager, ExitStack
from itertools import islice
from . import sql_source as ss
from . import api_source as api
from . import date_filter as df
from . import controls
from . import sql_guard
from . import audit as ops
from .runtime import CONFIG_ROOT, settings, destination_host

ROOT = Path(__file__).resolve().parent.parent
IDENT = re.compile(r'^[A-Za-z][A-Za-z0-9_]{0,63}$')
SOURCE_ID = re.compile(r'^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$')
csv.field_size_limit(8 * 1024 * 1024)
SUPPORTED = {'.xlsx', '.xlsm', '.xls', '.csv', '.tsv', '.txt'}
STATE = '_cwd_file_state'
REGISTRY = '_cwd_source_registry'


def digest(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True,
                                     separators=(',', ':')).encode('utf-8')).digest()


def ident(name):
    if not isinstance(name, str) or not IDENT.fullmatch(name) or name.lower().startswith('cwd_internal_'):
        raise ValueError(f'Invalid SQL name: {name!r}. Use letters, digits and underscores; start with a letter (max 64).')
    return '`' + name + '`'


def header_key(value):
    return ' '.join(unicodedata.normalize('NFKC', str(value if value is not None else '')).replace('\ufeff', '').split()).casefold()


def header_names(s, original):
    return {header_key(original), *(header_key(a) for a in s.get('header_aliases', {}).get(original, []))}


def strict_json(path):
    def unique_pairs(pairs):
        out = {}
        for key, value in pairs:
            if key in out:
                raise ValueError(f'Duplicate JSON key: {key}')
            out[key] = value
        return out
    with open(path, encoding='utf-8-sig') as f:
        return json.load(f, object_pairs_hook=unique_pairs)


def load_config(path):
    return validate_config(strict_json(path), Path(path).resolve().parent)


def validate_config(cfg, base):
    for k, default, lo, hi in [('poll_seconds', 30, 1, 86400), ('settle_seconds', 5, 0, 86400), ('batch_size', 500, 1, 5000)]:
        v = cfg.setdefault(k, default)
        if type(v) is not int or not lo <= v <= hi:
            raise ValueError(f'{k} must be an integer between {lo} and {hi}')
    if not isinstance(cfg.get('sources'), list) or not cfg['sources']:
        raise ValueError('Configure at least one source.')
    ids, tables = set(), set()
    active = []
    for raw in cfg['sources']:
        if not isinstance(raw, dict):
            raise ValueError('Each source must be an object.')
        if type(raw.get('enabled', True)) is not bool:
            raise ValueError('enabled must be true or false')
        if not raw.get('enabled', True):
            continue
        s = dict(raw)
        if 'processing' in s: s['processing'] = controls.validate(s['processing'])
        sid = s.get('id', '')
        if not isinstance(sid, str) or not SOURCE_ID.fullmatch(sid) or sid.casefold() in ids:
            raise ValueError(f'Invalid or repeated source id: {sid!r}')
        ids.add(sid.casefold())
        ident(s.get('table'))
        if s['table'].lower() in tables:
            raise ValueError('Each enabled source needs its own unique table.')
        tables.add(s['table'].lower())
        if not isinstance(s.get('path'), str) or not s['path'].strip():
            raise ValueError(f'{sid}: path is required')
        if os.environ.get('CWD_CONTAINER') == '1' and s.get('container_path'):
            s['path'] = s['container_path']
        if not isinstance(s['path'], str) or not s['path'].strip():
            raise ValueError(f'{sid}: invalid container_path')
        if os.name != 'nt' and (re.match(r'^[A-Za-z]:[\\/]', s['path']) or s['path'].startswith('\\')):
            raise ValueError(f'{sid}: Windows path needs a mounted Linux container_path')
        p = Path(os.path.expandvars(os.path.expanduser(s['path'])))
        s['path'] = str(p if p.is_absolute() else (base / p))
        s.setdefault('patterns', ['*.xlsx', '*.xlsm', '*.xls', '*.csv', '*.tsv', '*.txt'])
        s.setdefault('recursive', False)
        s.setdefault('sheet', 0)
        s.setdefault('header_row', 1)
        s.setdefault('encoding', 'utf-8-sig')
        s.setdefault('delimiter', 'auto')
        s.setdefault('trim_strings', True)
        s.setdefault('require_final_newline', False)
        s.setdefault('key_columns', [])
        s.setdefault('dedup_mode', 'content')
        s.setdefault('tolerant', True)
        s.setdefault('required_headers', [])
        s.setdefault('rescan_seconds', 3600)
        s.setdefault('encoding_fallbacks', [])
        s.setdefault('header_aliases', {})
        s.setdefault('multiline_csv', True)
        for k in ('recursive', 'trim_strings', 'require_final_newline', 'tolerant', 'multiline_csv'):
            if type(s[k]) is not bool:
                raise ValueError(f'{sid}: {k} must be true/false')
        if not isinstance(s['patterns'], list) or not s['patterns'] or any(not isinstance(x, str) or not x or '/' in x or '\\' in x for x in s['patterns']):
            raise ValueError(f'{sid}: patterns must be filename globs (e.g. *.csv)')
        if type(s['header_row']) is not int or s['header_row'] < 1:
            raise ValueError(f'{sid}: header_row must be a positive integer')
        if not (isinstance(s['sheet'], str) and s['sheet'] or type(s['sheet']) is int and s['sheet'] >= 0):
            raise ValueError(f'{sid}: sheet must be a sheet name or zero-based index')
        if s['delimiter'] not in ('auto', ',', ';', '\t', '|'):
            raise ValueError(f'{sid}: delimiter must be auto, comma, semicolon, tab or pipe')
        cols = s.get('columns')
        if not isinstance(cols, dict) or not cols or len(cols) > 100:
            raise ValueError(f'{sid}: columns must map 1–100 file headers to SQL names')
        if len({header_key(k) for k in cols}) != len(cols) or any(not header_key(k) for k in cols):
            raise ValueError(f'{sid}: blank or repeated mapped header')
        for col in cols.values():
            ident(col)
        if len({v.lower() for v in cols.values()}) != len(cols):
            raise ValueError(f'{sid}: repeated SQL column in {cols!r}; map each header to a different SQL column')
        aliases = s['header_aliases']
        if not isinstance(aliases, dict) or any(k not in cols or not isinstance(v, list) or any(not isinstance(a,str) or not header_key(a) for a in v) for k,v in aliases.items()):
            raise ValueError(f'{sid}: header_aliases must map configured headers to lists of alternatives')
        seen = {}
        for original in cols:
            for name in header_names(s, original):
                if name in seen and seen[name] != original: raise ValueError(f'{sid}: overlapping header aliases')
                seen[name] = original
        required = s['required_headers']
        if not isinstance(required, list) or any(not isinstance(k, str) or header_key(k) not in {header_key(h) for h in cols} for k in required):
            raise ValueError(f'{sid}: required_headers must list mapped file headers')
        if type(s['rescan_seconds']) is not int or not 60 <= s['rescan_seconds'] <= 86400:
            raise ValueError(f'{sid}: rescan_seconds must be 60–86400')
        if not isinstance(s['encoding_fallbacks'], list) or any(not isinstance(k, str) for k in s['encoding_fallbacks']):
            raise ValueError(f'{sid}: encoding_fallbacks must be a list of encoding names')
        for enc in [s['encoding'], *s['encoding_fallbacks']]:
            if not isinstance(enc, str): raise ValueError('encoding must be a string')
            codecs.lookup(enc)
        keys = s['key_columns']
        if not isinstance(keys, list) or any(not isinstance(k, str) or k not in cols.values() for k in keys) or len(set(keys)) != len(keys):
            raise ValueError(f'{sid}: key_columns must be distinct mapped SQL column names')
        if s['dedup_mode'] not in ('content', 'file_row') or (keys and s['dedup_mode'] != 'content'):
            raise ValueError(f'{sid}: use content (default), or file_row only when key_columns is empty')
        if "date_filter" in s:
            s["date_filter"] = df.validate(s["date_filter"], cols.values())
        active.append(s)
    if not active:
        raise ValueError('No enabled source. Edit config.json first.')
    cfg['sources'] = active
    return cfg



def machine_configs(folder, machine_overrides=None, date_overrides=None):
    """Read every JSON independently each cycle; errors never stop other sources."""
    folder = Path(folder)
    active, issues = {}, {}
    for path in sorted(folder.glob('*.json'), key=lambda p: p.name.casefold()):
        try:
            raw = strict_json(path)
            if not isinstance(raw, dict):
                raise ValueError('One machine JSON must contain one object')
            if machine_overrides and raw.get('id') in machine_overrides:
                raw['enabled']=machine_overrides[raw['id']]
            if raw.get('enabled', True) is False:
                continue
            typ=raw.get('type','file')
            if typ=='file':
                s = validate_config({'sources': [raw]}, folder.resolve().parent)['sources'][0]
                s['_config_name'] = path.name
                active[path.name] = s
            elif typ=='api':
                active[path.name]=api.config(raw,ident,SOURCE_ID)
                active[path.name]['_config_name']=path.name
            elif typ=='mysql':
                if type(raw.get('enabled',True)) is not bool: raise ValueError('enabled must be boolean')
                entries=raw.get('tables')
                if isinstance(entries,dict):
                    # Mapping shorthand: source table -> destination table. Keep the
                    # old shorthand identity when names are unchanged; a new destination
                    # gets a new ID so an existing registration cannot be overwritten.
                    entries=[{'source_table':src,'table':dst,'id':src if src==dst else dst}
                             for src,dst in entries.items()]
                if not isinstance(entries,list) or not entries: raise ValueError('tables must be a nonempty list or source-to-destination mapping')
                for n,entry in enumerate(entries,1):
                    name=f'{path.name}#{n}'
                    try:
                        if isinstance(entry,dict) and entry.get('enabled',True) is False: continue
                        active[name]=ss.config(raw,entry,ident,SOURCE_ID)
                        active[name]['_config_name']=name
                    except Exception as exc:
                        issues[name]=f'{type(exc).__name__}: {exc}'
            else: raise ValueError('type must be file, mysql or api')
        except Exception as exc:
            issues[path.name] = f'{type(exc).__name__}: {exc}'
    if date_overrides:
        from . import journal
        for name, source in active.items():
            if source['id'] in date_overrides:
                try: journal.apply_date(source,date_overrides[source['id']])
                except Exception as exc: issues[name]=str(exc)
    # Refuse all conflicting configs, rather than choosing a potentially wrong owner.
    for field in ('id', 'table'):
        groups = {}
        for name, s in active.items():
            groups.setdefault(s[field].casefold(), []).append(name)
        for names in groups.values():
            if len(names) > 1:
                for name in names:
                    issues[name] = f'Duplicate {field}: {", ".join(names)}'
    # Tables of the same machine must share one window/cooldown policy.
    machine_groups = {}
    for name, s in active.items():
        machine_groups.setdefault(s.get('machine_id',s['id']).casefold(), []).append(name)
    for names in machine_groups.values():
        policies = {(active[n].get('processing',{}).get('window_seconds',0),
                     active[n].get('processing',{}).get('cool_seconds',0)) for n in names}
        if len(policies)>1:
            for n in names: issues[n] = 'Conflicting machine window/cooldown settings; use one machine JSON'
    for name in issues:
        active.pop(name, None)
    return active, issues


class ConfigMonitor:
    def __init__(self, folder):
        self.folder = Path(folder)
        self.previous = {}
        self.issues = {}
        self.initial = True

    def reload(self, machine_overrides=None, date_overrides=None):
        active, issues = machine_configs(self.folder, machine_overrides, date_overrides)
        current = {name: (s['id'], digest([config_signature(s).hex(),s.get('processing',{})])) for name, s in active.items()}
        for name, message in issues.items():
            if self.issues.get(name) != message:
                log(f'CONFIG ERROR {name} | {message}; machine paused')
        for name, (sid, fingerprint) in current.items():
            if name not in self.previous:
                log(f'CONFIG LOADED {name} | {sid}')
            elif self.previous[name] != (sid, fingerprint):
                log(f'CONFIG UPDATED {name} | {sid}')
        for name, (sid, _) in self.previous.items():
            if name not in current:
                log(f'CONFIG PAUSED {name} | {sid}')
        if not current and (self.initial or self.previous):
            log(f'Waiting for enabled machine JSON files in {self.folder}')
        self.previous, self.issues, self.initial = current, issues, False
        return {'sources': list(active.values()), 'poll_seconds': 10,
                'settle_seconds': 5, 'batch_size': 500, 'config_issues': issues}

def files_for(s, on_issue=None):
    from fnmatch import fnmatchcase
    from stat import S_ISREG, S_ISDIR
    p = Path(s['path'])
    mode = p.stat().st_mode  # preserve permission/network failures
    if S_ISREG(mode):
        if p.suffix.lower() not in SUPPORTED:
            raise ValueError(f'Unsupported file extension: {p.suffix}')
        return [p]
    if not S_ISDIR(mode):
        raise OSError(f'Not a directory: {p}')
    def scan(folder):
        try:
            with os.scandir(folder) as entries:
                for entry in entries:
                    try:
                        if entry.is_dir(follow_symlinks=False) and s['recursive']:
                            yield from scan(entry.path)
                        elif entry.is_file() and not entry.name.startswith('~$'):
                            f = Path(entry.path)
                            if f.suffix.lower() in SUPPORTED and any(fnmatchcase(f.name.casefold(), pat.casefold()) for pat in s['patterns']):
                                yield f
                    except OSError as exc:
                        if on_issue is None: raise
                        on_issue(entry.path, exc)
        except OSError as exc:
            if on_issue is None or Path(folder) == p: raise
            on_issue(folder, exc)
    return sorted(scan(p), key=lambda x: str(x).casefold())


def file_label(s, file):
    root = Path(s['path'])
    rel = file.name if root.is_file() else file.relative_to(root).as_posix()
    return rel


def path_token(label):
    return label.casefold() if os.environ.get('CWD_PATH_CASE', 'windows' if os.name == 'nt' else 'native') == 'windows' else label


def signature(file):
    st = file.stat()
    return st.st_size, st.st_mtime_ns


def normalize(value, trim=True):
    if value is None:
        return None
    if isinstance(value, str):
        value = value.strip() if trim else value
        return value if value else None
    if isinstance(value, bool):
        return 'true' if value else 'false'
    if isinstance(value, dt.datetime):
        return value.isoformat(sep=' ')
    if isinstance(value, (dt.date, dt.time)):
        return value.isoformat()
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError('Non-finite numeric value')
        return str(int(value)) if value.is_integer() else str(value)
    return str(value)


@contextmanager
def raw_rows(file, s, tail_guard=False, issues=None):
    ext = file.suffix.lower()
    if ext in ('.xlsx', '.xlsm'):
        from openpyxl import load_workbook
        wb = load_workbook(file, read_only=True, data_only=True, keep_links=False)
        try:
            ws = wb.worksheets[s['sheet']] if isinstance(s['sheet'], int) else wb[s['sheet']]
            # Some machine exporters write incorrect worksheet dimensions.
            ws.reset_dimensions()
            yield ws.title, ws.iter_rows(values_only=True), False
        finally:
            wb.close()
    elif ext == '.xls':
        import xlrd
        wb = xlrd.open_workbook(str(file), on_demand=True)
        try:
            ws = wb.sheet_by_index(s['sheet']) if isinstance(s['sheet'], int) else wb.sheet_by_name(s['sheet'])
            def rows():
                for n in range(ws.nrows):
                    cells = ws.row(n)
                    yield [xlrd.xldate_as_datetime(c.value, wb.datemode) if c.ctype == xlrd.XL_CELL_DATE else
                           bool(c.value) if c.ctype == xlrd.XL_CELL_BOOLEAN else
                           None if c.ctype in (xlrd.XL_CELL_EMPTY, xlrd.XL_CELL_BLANK) else c.value for c in cells]
            yield ws.name, rows(), False
        finally:
            wb.release_resources()
    else:
        encoding = text_encoding(file, s) if issues is not None else s['encoding']
        with file.open('r', encoding=encoding, newline='', errors='surrogateescape' if issues is not None else 'strict') as f:
            if s['require_final_newline'] and issues is None:
                # Check decoded text (also works for UTF-16); no whole-file allocation.
                last = ''
                for chunk in iter(lambda: f.read(65536), ''):
                    last = chunk[-1:]
                if last and last not in ('\r', '\n'):
                    raise ValueError('File has no final newline; may still be written')
                f.seek(0)
            delim = s['delimiter']
            if delim == 'auto':
                if ext == '.tsv':
                    delim = '\t'
                else:
                    sample = f.read(65536)
                    f.seek(0)
                    # Prefer configured header names rather than guessing from unrelated preamble/data.
                    expected = set().union(*(header_names(s, k) for k in s['columns']))
                    candidates = []
                    for d in (',', '\t', ';', '|'):
                        try:
                            h = next(islice(csv.reader(sample.splitlines(keepends=True), delimiter=d, strict=True), s['header_row'] - 1, None))
                        except (StopIteration, csv.Error):
                            continue
                        score = len(expected & {header_key(x) for x in h})
                        if score:
                            candidates.append((score, d))
                    best = [d for score, d in candidates if score == max(x[0] for x in candidates)] if candidates else []
                    if len(best) == 1:
                        delim = best[0]
                    else:
                        try:
                            delim = csv.Sniffer().sniff(sample, delimiters=',\t;|').delimiter
                        except csv.Error:
                            delim = ','
            def complete_lines():
                for line in f:
                    if (tail_guard or s['require_final_newline']) and not line.endswith(('\r', '\n')):
                        issues.add('Unterminated final line; retrying when complete', retry=True)
                        return
                    yield line
            lines = complete_lines() if issues is not None else f
            def single_lines():
                for n, line in enumerate(lines, 1):
                    try:
                        yield next(csv.reader([line], delimiter=delim, strict=True))
                    except (csv.Error, StopIteration) as exc:
                        issues.add(f'Malformed CSV line {n}: {exc}', retry=True, row=n, rejected=True)
                        yield None  # preserve physical row numbering
            reader = single_lines() if issues is not None and not s.get('multiline_csv', True) else csv.reader(lines, delimiter=delim, strict=True)
            yield '', iter(reader), True


def row_hash(s, record, label, sheet, row_no):
    if s['key_columns']:
        values = [record[k] for k in s['key_columns']]
        if any(v is None for v in values):
            raise ValueError(f'Row {row_no}: blank unique key in {s["key_columns"]}')
        return digest(['key-v1', values])
    if s['dedup_mode'] == 'file_row':
        # Preserves identical repeated rows within a file; assumes append-only positions.
        return digest(['file-row-v1', path_token(label), sheet, row_no])
    return digest(['content-v1', record])


class FileIssues:
    """Bound warning text while preserving whether a checkpoint is safe."""
    def __init__(self):
        self.count = 0
        self.excluded = 0
        self.seen = 0
        self.rejected = 0
        self.ignored = 0
        self.incomplete = False
        self.filename_skipped = False
        self.row_examples = []
        self.examples = []
        self.retry = False
    def add(self, message, retry=False, row=None, rejected=False):
        if rejected: self.rejected += 1
        if retry and not rejected: self.incomplete = True
        if retry and len(self.row_examples) < 20:
            self.row_examples.append({"row": row, "reason": ops.safe_reason(message)})
        self.count += 1
        self.retry |= retry
        if len(self.examples) < 3:
            self.examples.append(str(message)[:400])
    def __str__(self):
        return f'{self.count} issue(s): ' + '; '.join(self.examples)


def text_encoding(file, s):
    # BOM wins over configured UTF-8; optional fallbacks must be explicitly configured.
    with file.open('rb') as f:
        bom = f.read(4)
    if bom.startswith((codecs.BOM_UTF32_LE, codecs.BOM_UTF32_BE)): return 'utf-32'
    if bom.startswith((codecs.BOM_UTF16_LE, codecs.BOM_UTF16_BE)): return 'utf-16'
    if bom.startswith(codecs.BOM_UTF8): return 'utf-8-sig'
    encodings = [s['encoding'], *s.get('encoding_fallbacks', [])]
    if len(encodings) == 1: return encodings[0]
    for encoding in encodings:
        try:
            with file.open('r', encoding=encoding, newline='') as f:
                for chunk in iter(lambda: f.read(65536), ''):
                    if '\x00' in chunk: raise ValueError('NUL bytes in text; configure correct encoding')
            return encoding
        except UnicodeDecodeError:
            if encoding == encodings[-1]: raise
    return s['encoding']


def is_text(file):
    return file.suffix.lower() in ('.csv', '.txt', '.tsv')


@contextmanager
def snapshot(file, before):
    """Capture a bounded-at-open prefix; never parse a changing workbook in place."""
    with tempfile.TemporaryDirectory(prefix='cwd-snapshot-') as tmp:
        copy = Path(tmp) / ('input' + file.suffix)
        remaining = before[0]
        h = hashlib.sha256()
        with file.open('rb') as src, copy.open('wb') as dst:
            while remaining:
                chunk = src.read(min(1024 * 1024, remaining))
                if not chunk: raise RuntimeError('File truncated during snapshot; retrying')
                dst.write(chunk); h.update(chunk); remaining -= len(chunk)
        after = signature(file)
        if after != before:
            if not is_text(file) or after[0] <= before[0]:
                raise RuntimeError('File rewritten during snapshot; retrying')
            # Append during copy is safe only if the captured prefix still matches.
            remaining = before[0]; verify = hashlib.sha256()
            with file.open('rb') as src:
                while remaining:
                    chunk = src.read(min(1024 * 1024, remaining))
                    if not chunk: raise RuntimeError('File truncated during verification; retrying')
                    verify.update(chunk); remaining -= len(chunk)
            if verify.digest() != h.digest() or signature(file)[0] < before[0]:
                raise RuntimeError('File prefix changed during snapshot; retrying')
        yield copy, after != before


def trim_text_tail(file, s, issues):
    """Discard only an unterminated physical tail in the PRIVATE snapshot, not source."""
    with file.open('r+b') as f:
        bom = f.read(4)
        enc = codecs.lookup(s['encoding']).name
        if bom.startswith(codecs.BOM_UTF8): enc = 'utf-8'
        elif bom.startswith(codecs.BOM_UTF32_LE): enc = 'utf-32-le'
        elif bom.startswith(codecs.BOM_UTF32_BE): enc = 'utf-32-be'
        elif bom.startswith(codecs.BOM_UTF16_LE): enc = 'utf-16-le'
        elif bom.startswith(codecs.BOM_UTF16_BE): enc = 'utf-16-be'
        if enc in ('utf-16-le','utf-16-be','utf-32-le','utf-32-be'):
            unit = 2 if '16' in enc else 4
        elif enc in ('utf-8','utf-8-sig','ascii','cp1252','iso8859-1','gbk','gb18030','cp936','cp950','shift_jis','cp932','big5'):
            unit = 1; enc = 'ascii'
        else:
            return  # text iterator guard handles other encodings, without guessing bytes
        newline = '\n'.encode(enc); carriage = '\r'.encode(enc)
        end = f.seek(0, 2); pos = end - end % unit
        cutoff = 0
        while pos > 0:
            start = max(0, pos - 65536)
            f.seek(start); chunk = f.read(pos-start)
            candidates = [chunk.rfind(newline),chunk.rfind(carriage)]
            # For UTF-16/32, accept only aligned code units.
            if unit > 1:
                for i, token in enumerate((newline,carriage)):
                    while candidates[i] >= 0 and candidates[i] % unit:
                        candidates[i] = chunk.rfind(token,0,candidates[i]+unit-1)
            last = max(candidates)
            if last >= 0:
                cutoff = start + last + unit; break
            pos = start
        if cutoff < end:
            f.truncate(cutoff)
            issues.add('Unterminated final line; retrying when complete', retry=True)


def invalid_text(v):
    return isinstance(v,str) and ('\x00' in v or any(0xD800 <= ord(c) <= 0xDFFF for c in v))


def records(file, s, issues=None, read_file=None, tail_guard=False, stats=None):
    stats = issues if issues is not None else stats
    label = file_label(s, file)
    policy = s.get("date_filter")
    file_date = df.filename_date(policy, label) if policy and policy["source"] == "filename" else None
    if file_date is not None and not df.accepts(policy, {}, file_date):
        if stats is not None: stats.filename_skipped = True
        return  # Entire date-labelled file is outside the configured window.
    with raw_rows(read_file or file, s, tail_guard, issues) as (sheet, rows, strict_width):
        try:
            header = next(islice(rows, s['header_row'] - 1, None))
        except StopIteration:
            raise ValueError(f'Header row {s["header_row"]} not found') from None
        if header is None or any(invalid_text(v) for v in header):
            raise ValueError('Malformed header or invalid text encoding')
        normalized = [header_key(v) for v in header]
        positions = {}
        missing = []
        required = {header_key(h) for h in s.get('required_headers', [])}
        for original, target in s['columns'].items():
            matches = [i for i, h in enumerate(normalized) if h in header_names(s, original)]
            if len(matches) != 1:
                if (issues is None or target in s['key_columns'] or header_key(original) in required
                    or (policy and policy["source"] == "column" and policy["field"] == target)):
                    raise ValueError(f'Missing or repeated header {original!r}; found headers: {list(header)!r}')
                missing.append(original)
                positions[target] = None
            else:
                positions[target] = matches[0]
        if all(i is None for i in positions.values()):
            raise ValueError('No configured headers found; file not imported')
        if missing:
            issues.add(f'Missing/ambiguous optional headers stored as NULL: {missing}')
        n = s['header_row']
        while True:
            try:
                row = next(rows)
            except StopIteration:
                break
            except (csv.Error, UnicodeDecodeError) as exc:
                if issues is None: raise
                issues.add(f'Parser stopped near row {n+1}: {exc}', retry=True)
                break  # quoting errors can consume subsequent lines; do not guess boundaries
            n += 1
            if stats is not None: stats.seen += 1
            if row is None: continue  # already counted as malformed by raw_rows
            if not any(v is not None and str(v).strip() for v in row):
                if stats is not None: stats.ignored += 1
                continue
            if [header_key(v) for v in row] == normalized:
                if stats is not None: stats.ignored += 1
                continue  # repeated header in concatenated daily logs
            try:
                if issues is not None and strict_width and len(row) > len(header) and not any(str(v).strip() for v in row[len(header):]):
                    row = row[:len(header)]  # harmless trailing separators
                if strict_width and len(row) != len(header):
                    raise ValueError(f'Row {n}: expected {len(header)} fields, found {len(row)}; incomplete or malformed record')
                if any(invalid_text(v) for v in row):
                    raise ValueError(f'Row {n}: invalid text encoding; check encoding setting')
                record = {k: normalize(row[i] if i is not None and i < len(row) else None, s['trim_strings']) for k, i in positions.items()}
                if all(v is None for v in record.values()):
                    if stats is not None: stats.ignored += 1
                    continue
                # Filter using original date cell so native Excel dates also work with custom text formats.
                date_record = record
                if policy and policy['source'] == 'column':
                    i = positions[policy['field']]
                    date_record = {policy['field']: row[i] if i < len(row) else None}
                try:
                    include = df.accepts(policy, date_record, file_date)
                except ValueError as exc:
                    raise ValueError(f'Row {n}: invalid event date: {exc}') from exc
                if not include:
                    if stats is not None: stats.excluded += 1
                    continue
                if any(record[target] is None for original,target in s['columns'].items() if header_key(original) in required):
                    raise ValueError(f'Row {n}: blank required field')
                yield row_hash(s, record, label, sheet, n), label, sheet, n, record
            except ValueError as exc:
                if issues is None: raise
                issues.add(exc, retry=True, row=n, rejected=True)


def identity_contract(s):
    if s.get("type")=="mysql": return ss.contract(s,digest)
    if s.get("type")=="api": return api.contract(s,digest)
    reverse = {v: str(k).strip().lstrip('\ufeff').strip().casefold() for k, v in s['columns'].items()}
    fields = [[k, reverse[k]] for k in s['key_columns']] if s['key_columns'] else (sorted(reverse.items()) if s['dedup_mode'] == 'content' else [])
    return digest({'version': 1, 'mode': 'key' if s['key_columns'] else s['dedup_mode'], 'fields': fields, 'trim': s['trim_strings']})


def config_signature(s):
    return digest({k: v for k, v in s.items() if k not in ('enabled','processing','_config_name','_v10','_v10_event_field')})


class MySQLStore:
    def __init__(self, conn):
        self.conn = conn
        self.audit = None

    def init(self):
        with self.conn.cursor() as c:
            c.execute(f'''CREATE TABLE IF NOT EXISTS `{REGISTRY}` (
                source_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
                table_name VARCHAR(64) CHARACTER SET ascii COLLATE ascii_general_ci NOT NULL UNIQUE,
                identity_hash BINARY(32) NOT NULL,
                provisioning TINYINT NOT NULL DEFAULT 0
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4''')
            c.execute(f'SHOW COLUMNS FROM `{REGISTRY}` LIKE %s', ('provisioning',))
            if not c.fetchone():
                c.execute(f'ALTER TABLE `{REGISTRY}` ADD COLUMN provisioning TINYINT NOT NULL DEFAULT 0')
            c.execute(f'''CREATE TABLE IF NOT EXISTS `{STATE}` (
                source_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
                path_hash BINARY(32) NOT NULL, file_path TEXT NOT NULL,
                file_size BIGINT NOT NULL, mtime_ns BIGINT NOT NULL,
                config_hash BINARY(32) NOT NULL, processed_at DATETIME(6) NOT NULL,
                PRIMARY KEY (source_id, path_hash)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4''')
        self.conn.commit()

    def prepare(self, s):
        table = ident(s['table'])
        contract = identity_contract(s)
        with self.conn.cursor() as c:
            c.execute(f'SELECT table_name, identity_hash, provisioning FROM `{REGISTRY}` WHERE source_id=%s', (s['id'],))
            old = c.fetchone()
            if old and (old[0] != s['table'] or old[1] != contract):
                raise ValueError('Source identity/table changed. Use a new source ID and new table, or restore the original identity settings.')
            c.execute(f'SELECT source_id FROM `{REGISTRY}` WHERE table_name=%s', (s['table'],))
            owner = c.fetchone()
            if owner and owner[0] != s['id']:
                raise ValueError(f'Table already belongs to source {owner[0]}')
            c.execute('SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s', (s['table'],))
            existing = c.fetchone()
            if existing and not old:
                raise ValueError('Destination table already exists but is not registered. Choose a new table name; existing tables are never taken over.')
            if existing and str(existing[0]).lower() != 'innodb':
                raise ValueError('Destination table must use InnoDB for transactional safety')
            pending = bool(old and old[2])
            if old and not existing and not pending:
                raise ValueError('Registered destination table is missing. Restore it; existing checkpoints cannot safely be reused.')
            if not old:
                c.execute(f'INSERT INTO `{REGISTRY}` (source_id,table_name,identity_hash,provisioning) VALUES (%s,%s,%s,1)', (s['id'], s['table'], contract))
                self.conn.commit()
                pending = True
            if not existing:
                # Pending registration survives a lost connection during DDL. Retry on next cycle.
                cols = ', '.join(f'{ss.column_ident(s,v,ident)} {ss.column_type(s,v)} NULL' for v in s['columns'].values())
                c.execute(f'''CREATE TABLE {table} (
                    `_cwd_hash` BINARY(32) PRIMARY KEY,
                    `_cwd_file` TEXT NOT NULL, `_cwd_sheet` VARCHAR(255) NOT NULL,
                    `_cwd_row` BIGINT NOT NULL, `_cwd_imported_utc` DATETIME(6) NOT NULL,
                    {cols}
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4''')
            c.execute(f'SHOW COLUMNS FROM {table}')
            schema = {r[0].lower(): r for r in c.fetchall()}
            present = set(schema)
            required = {'_cwd_hash','_cwd_file','_cwd_sheet','_cwd_row','_cwd_imported_utc'}
            if not required <= present or schema['_cwd_hash'][1].lower() != 'binary(32)' or [k for k,r in schema.items() if r[3] == 'PRI'] != ['_cwd_hash']:
                raise ValueError('Destination table metadata/hash primary key is invalid; restore the registered table')
            for v in s['columns'].values():
                if v.lower() not in present:
                    c.execute(f'ALTER TABLE {table} ADD COLUMN {ss.column_ident(s,v,ident)} {ss.column_type(s,v)} NULL')
                elif s.get('auto_schema') and schema[v.lower()][1].lower()!=ss.column_type(s,v).lower():
                    raise ValueError(f'Destination column storage type changed for {v}; review before migration')
            if pending:
                c.execute(f'UPDATE `{REGISTRY}` SET provisioning=0 WHERE source_id=%s', (s['id'],))
        self.conn.commit()

    def file_states(self, s):
        with self.conn.cursor() as c:
            c.execute(f'SELECT path_hash,file_size,mtime_ns,config_hash FROM `{STATE}` WHERE source_id=%s', (s['id'],))
            states = {r[0]: tuple(r[1:]) for r in c.fetchall()}
        self.conn.commit()
        return states

    def ingest(self, s, file, before, batch_size):
        label = file_label(s, file)
        cols = list(s['columns'].values())
        names = ','.join(['`_cwd_hash`','`_cwd_file`','`_cwd_sheet`','`_cwd_row`','`_cwd_imported_utc`'] + [ident(k) for k in cols])
        placeholders = ','.join(['%s'] * (5 + len(cols)))
        imported_utc = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
        # Keep V4 hashes. In stable-key/row mode, enrich NULLs without overwriting existing values.
        update = '`_cwd_hash`=`_cwd_hash`'
        if s.get('tolerant') and (s['key_columns'] or s['dedup_mode'] == 'file_row'):
            update = ','.join(f'{ident(k)}=COALESCE({ident(k)},VALUES({ident(k)}))' for k in cols)
        sql = f'INSERT INTO {ident(s["table"])} ({names}) VALUES ({placeholders}) ON DUPLICATE KEY UPDATE {update}'
        inserted = total = 0
        from .journal import counts as make_counts
        counts = make_counts(s) if self.audit is not None else None
        self.last_issues = FileIssues()
        self.last_checkpoint = False
        try:
            with ExitStack() as stack:
                if s.get('tolerant'):
                    read_file, growing = stack.enter_context(snapshot(file, before))
                    tail_guard = growing or 0 <= time.time_ns() - before[1] < 5_000_000_000
                    if is_text(file) and (tail_guard or s['require_final_newline']):
                        trim_text_tail(read_file, s, self.last_issues)
                    stream = records(file, s, self.last_issues, read_file, tail_guard)
                else:
                    stream = records(file, s, stats=self.last_issues)
                stack.callback(stream.close)
                c = stack.enter_context(self.conn.cursor())
                batch = []
                for h, path, sheet, n, record in stream:
                    total += 1
                    batch.append((h, path, sheet, n, imported_utc, *(record[k] for k in cols)))
                    if len(batch) >= batch_size:
                        inserted += counts.write(c, ident(s["table"]), sql, batch) if counts is not None else c.executemany(sql, batch)
                        batch.clear()
                if batch:
                    inserted += counts.write(c, ident(s["table"]), sql, batch) if counts is not None else c.executemany(sql, batch)
                if not s.get('tolerant') and signature(file) != before:
                    raise RuntimeError('File changed while being read; retry next poll')
                if not self.last_issues.retry:
                    c.execute(f'''INSERT INTO `{STATE}` (source_id,path_hash,file_path,file_size,mtime_ns,config_hash,processed_at)
                    VALUES (%s,%s,%s,%s,%s,%s,UTC_TIMESTAMP(6))
                    ON DUPLICATE KEY UPDATE file_path=VALUES(file_path),file_size=VALUES(file_size),
                    mtime_ns=VALUES(mtime_ns),config_hash=VALUES(config_hash),processed_at=VALUES(processed_at)''',
                    (s['id'],digest(path_token(label)),label,*before,config_signature(s)))
                if self.audit is not None:
                    i = self.last_issues
                    self.audit.record(c,s,'file:'+label,counts,
                        seen=None if i.filename_skipped else i.seen,
                        excluded=None if i.filename_skipped else i.excluded,
                        rejected=i.rejected,ignored=i.ignored,warnings=i.count,
                        complete=not (i.incomplete or i.filename_skipped),pending=i.retry,
                        examples=i.row_examples,state='DATE_SKIPPED' if i.filename_skipped else None)
            self.conn.commit()
            self.last_checkpoint = not self.last_issues.retry
            return total, inserted
        except BaseException:
            self.conn.rollback()
            raise


def connect(timeout=120):
    import pymysql
    env = settings()
    required = ('MYSQL_HOST','MYSQL_USER','MYSQL_DATABASE')
    missing = [k for k in required if not env.get(k)]
    if missing:
        raise ValueError('Set in .env: ' + ', '.join(missing))
    db = env['MYSQL_DATABASE']
    ssl_ca = env.get('MYSQL_SSL_CA')
    tls = {'ssl_ca': ssl_ca, 'ssl_verify_cert': True, 'ssl_verify_identity': True} if ssl_ca else {}
    conn = pymysql.connect(host=destination_host(env), port=int(env.get('MYSQL_PORT','3306')),
        user=env['MYSQL_USER'], password=env.get('MYSQL_PASSWORD') or '', database=db,
        charset='utf8mb4', binary_prefix=True, autocommit=False, sql_mode='STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION', connect_timeout=8, read_timeout=timeout, write_timeout=timeout, **tls)
    return conn, 'cwd-import-' + hashlib.sha256(db.lower().encode()).hexdigest()[:48]


def log(msg):
    print(dt.datetime.now().strftime('%Y-%m-%d %H:%M:%S') + ' | ' + msg, flush=True)


class ScanTracker:
    def __init__(self):
        self.checked = {}
        self.deferred = {}
    def due(self, key, signature, unchanged, seconds):
        now = time.monotonic()
        pending = self.deferred.get(key)
        if pending:
            return pending[0] != signature or now >= pending[1]
        return not unchanged or now - self.checked.get(key, -float('inf')) >= seconds
    def done(self, key, signature, retry=False, retry_seconds=60):
        now = time.monotonic()
        self.checked[key] = now
        if retry: self.deferred[key] = (signature, now + retry_seconds)
        else: self.deferred.pop(key, None)


def poll(cfg, errors, warnings=None, stop=None, tracker=None, scheduler=None, worker_owner=None, outcome=None):
    warnings = warnings if warnings is not None else ss.SourceWarnings(log)
    tracker = tracker if tracker is not None else ScanTracker()
    failed = False
    conn, lock = connect()
    try:
        with conn.cursor() as c:
            if worker_owner is not None:
                c.execute('SELECT IS_USED_LOCK(%s)', (lock,))
                if c.fetchone()[0] != worker_owner: raise RuntimeError('Supervisor database lock lost')
                lock = 'cwd-worker-' + hashlib.sha256((lock+':'+cfg['sources'][0]['id']).encode()).hexdigest()[:48]
            c.execute('SELECT GET_LOCK(%s,0)', (lock,))
            if c.fetchone()[0] != 1:
                raise RuntimeError('Another importer is running for this database')
        store = MySQLStore(conn)
        if worker_owner is None: store.init()
        audit = ops.Audit(conn) if scheduler is not None else None
        if audit is not None:
            if worker_owner is None: audit.init()
            store.audit = audit
            if worker_owner is None: audit.config_states(cfg["sources"],cfg.get("config_issues",{}))
            if outcome is not None:
                original_status=audit.status
                def status(source,state,detail="",**kwargs):
                    original_status(source,state,detail,**kwargs)
                    outcome.update(status=state,detail=detail,**kwargs)
                audit.status=status
            scheduler.prune([s["id"] for s in cfg["sources"]])
            if worker_owner is None and time.monotonic() >= getattr(scheduler,"prune_at",0):
                audit.prune(); scheduler.prune_at=time.monotonic()+3600
        if worker_owner is None and any(s.get("type")=="mysql" for s in cfg["sources"]): ss.init(conn)
        if worker_owner is None and any(s.get("type")=="api" for s in cfg["sources"]): api.init(conn)
        def report(key, exc):
            nonlocal failed
            failed = True
            conn.rollback()
            message = f'{type(exc).__name__}: {exc}'
            if errors.get(key) != message:
                log(f'ERROR {key} | {message}')
            errors[key] = message
        for s in cfg['sources']:
            if stop is not None and stop.is_set(): break
            sid = s['id']
            machine=s.get('machine_id',sid)
            processing=controls.validate({'batch_size':cfg.get('batch_size',500),'poll_seconds':cfg.get('poll_seconds',10)},s.get('processing',{}))
            sched_version = digest([config_signature(s).hex(),processing]) if scheduler is not None else None
            if scheduler is not None and not scheduler.ready(sid,sched_version): continue
            # SQL tables retry separately; a failing table does not suppress sibling tables.
            warning_key = sid if scheduler is not None else machine
            if not warnings.ready(warning_key) and (scheduler is None or scheduler.next_run.get(sid,(None,))[0]==sched_version): continue
            warnings.retry_seconds=processing['retry_seconds']; warnings.warning_interval=processing['warning_interval_seconds']
            if scheduler is not None: scheduler.done(sid,sched_version,processing['poll_seconds'])
            unit='sql:'+s.get('source_table','') if s.get('type')=='mysql' else None
            if s.get('type')=='api': unit='api:'+sid
            source_warning=False; processed=0
            try:
                if s.get("auto_schema"):
                    original=s
                    s=ss.resolve_auto(s,CONFIG_ROOT,ident,SOURCE_ID)
                    for k in ('_v10','_v10_event_field'):
                        if k in original: s[k]=original[k]
                if stop is not None and stop.is_set(): break
                store.prepare(s)
                if s.get('_v10'):
                    from . import journal
                    journal.catalog(conn,s)
                if stop is not None and stop.is_set(): break
                if s.get('type')=='api':
                    total,affected,queried=api.cycle(conn,s,CONFIG_ROOT,ident,row_hash,normalize,digest,audit)
                    warnings.recovered(warning_key)
                    if audit is not None:
                        pending=audit.pending(sid)
                        audit.status(s,'WARNING' if pending else 'ONLINE',f'{pending} pending unit(s)' if pending else 'API read successful' if queried else 'API checkpoint caught up',units=int(queried),success=queried and not pending)
                    if sid in errors: log(f'RECOVERED {sid}'); errors.pop(sid,None)
                    if affected: log(f'{sid} | read={total} affected={affected}')
                    continue
                if s.get('type')=='mysql':
                    if s.get('_v10'):
                        from . import date_scan
                        last=date_scan.checkpoint(conn,s)
                    else: last=ss.checkpoint(conn,s)
                    diagnostics={}
                    page_options={'diagnostic':diagnostics} if s.get('log_progress') or s.get('missing_column_policy')=='null' else {}
                    if s.get('_v10'):
                        if stop is not None and stop.is_set(): break
                        rows=date_scan.page(s,last,CONFIG_ROOT,**page_options)
                        total,affected=date_scan.ingest(conn,s,rows,last,ident,row_hash,normalize,audit=audit)
                    elif worker_owner is not None:
                        guard=sql_guard.Guard(conn,s,ss.raw_checkpoint(conn,s))
                        if guard.changed: last=None
                        if stop is not None and stop.is_set(): break
                        rows=ss.page(s,last,CONFIG_ROOT,guard=guard,**page_options)
                        total,affected=ss.ingest(conn,s,rows,last,ident,row_hash,normalize,audit=audit,guard=guard)
                    else:
                        if stop is not None and stop.is_set(): break
                        rows=ss.page(s,last,CONFIG_ROOT,**page_options)
                        total,affected=ss.ingest(conn,s,rows,last,ident,row_hash,normalize, audit=audit) if audit is not None else ss.ingest(conn,s,rows,last,ident,row_hash,normalize)
                    warnings.recovered(warning_key)
                    cursor_index=list(s['columns']).index(s['cursor_column']) if s.get('log_progress') else None
                    high=rows[-1][cursor_index] if rows and cursor_index is not None else last
                    detail=f'SQL fetched={len(rows)}, eligible={total}, excluded={len(rows)-total}, cursor={high}' if s.get('log_progress') else 'SQL read successful'
                    missing=diagnostics.get('missing_optional_fields',[])
                    if missing: detail+='; optional NULL: '+','.join(missing)
                    if audit is not None:
                        pending=audit.pending(sid)
                        audit.status(s,'WARNING' if pending or missing else 'ONLINE',f'{pending} pending unit(s)' if pending else detail,units=int(bool(rows)),success=not pending)
                    if s.get('log_progress'):
                        # Identical full-scan pages are not useful repeated console output.
                        # Empty wraparound pages do not erase the last nonempty signature.
                        marker='sql-progress:'+sid
                        if rows or marker not in warnings.progress:
                            if warnings.progress_due(marker,(len(rows),total,high,tuple(missing)),affected):
                                log(f'{sid} | {detail} | affected={affected}')
                    if sid in errors:
                        log(f'RECOVERED {sid}'); errors.pop(sid,None)
                    if affected and not s.get('log_progress'): log(f'{sid} | read={total} affected={affected}')
                    continue
                if stop is not None and stop.is_set(): break
                try:
                    def scan_issue(path,exc):
                        nonlocal source_warning
                        source_warning=True
                        warnings.warn(f'{sid}/{path}',exc)
                    files=files_for(s, scan_issue)
                except OSError as e:
                    raise ss.SourceUnavailable(str(e)) from e
                if not files:
                    warnings.warn(f'{sid}/files', 'No matching files found; check folder, patterns and recursive setting')
                else:
                    warnings.recovered(f'{sid}/files')
                states = store.file_states(s)
                conf_hash = config_signature(s)
                if sid in errors:
                    log(f'RECOVERED {sid}')
                    errors.pop(sid, None)
            except sql_guard.ResetDetected as e:
                report(sid,e)
                if scheduler is not None: scheduler.done(sid,sched_version,processing['retry_seconds'])
                if audit is not None:
                    audit.failed(s,unit,e); audit.status(s,'RESET_BLOCKED',str(e))
                continue
            except ss.SourceUnavailable as e:
                warnings.warn(warning_key,e)
                if scheduler is not None: scheduler.done(sid,sched_version,processing['retry_seconds'])
                if audit is not None:
                    if s.get('type')=='api':
                        conn.rollback(); audit.failed(s,unit,e)
                    audit.status(s,'OFFLINE',str(e) if s.get('type')=='mysql' and isinstance(e,ss.SourceUnavailable) else ops.safe_reason(e))
                continue
            except Exception as e:
                report(sid, e)
                if scheduler is not None: scheduler.done(sid,sched_version,processing['retry_seconds'])
                if audit is not None:
                    if unit: audit.failed(s,unit,e)
                    audit.status(s,'ERROR',ops.safe_reason(e))
                continue
            candidates=scheduler.rotate(sid,files) if scheduler is not None else files
            visited=0
            for file in candidates:
                if scheduler is not None and processed>=processing['max_files_per_cycle']: break
                visited+=1
                if stop is not None and stop.is_set(): break
                key=f'{sid}/{file.name}'
                before = None
                unit=None
                try:
                    label=file_label(s,file)
                    key=f'{sid}/{label}'
                    unit='file:'+label
                    before = signature(file)
                    # No settle gate in resilient mode: snapshot protects active files.
                    if not s.get('tolerant') and 0 <= time.time_ns() - before[1] < cfg['settle_seconds'] * 1_000_000_000:
                        continue
                    version = (*before, conf_hash)
                    unchanged = states.get(digest(path_token(file_label(s,file)))) == version
                    if not tracker.due(key, version, unchanged, s.get('rescan_seconds',3600)):
                        continue
                    processed+=1
                    total, affected = store.ingest(s, file, before, processing['batch_size'])
                    issues = store.last_issues
                    tracker.done(key, version, not store.last_checkpoint, processing['retry_seconds'])
                    if affected or not unchanged and not issues.retry:
                        log(f'{key} | read={total} affected={affected}' + (f' date_excluded={issues.excluded}' if issues.excluded else '') + (' | incomplete rows pending' if issues.retry else ''))
                    if issues.count:
                        source_warning=True
                        warnings.warn(key, issues)
                    else:
                        warnings.recovered(key)
                    if key in errors:
                        log(f'RECOVERED {key}'); errors.pop(key, None)
                except OSError as e:
                    # A locked or missing individual file must not pause its siblings.
                    if before is not None: tracker.done(key, (*before, conf_hash), True, processing['retry_seconds'])
                    if before is None: processed+=1
                    if not getattr(conn, 'open', True): raise
                    warnings.warn(key,e)
                    source_warning=True
                    if audit is not None and unit:
                        conn.rollback(); audit.failed(s,unit,e)
                    continue
                except Exception as e:
                    if before is not None: tracker.done(key, (*before, conf_hash), True, processing['retry_seconds'])
                    if before is None: processed+=1
                    # Keep database exceptions transactional; never mark the file processed.
                    if not getattr(conn, 'open', True): raise
                    conn.rollback()
                    warnings.warn(key, f'{type(e).__name__}: {e}')
                    source_warning=True
                    if audit is not None and unit: audit.failed(s,unit,e)
            else:
                warnings.recovered(warning_key)
            if scheduler is not None: scheduler.advance(sid,visited)
            if audit is not None:
                pending=audit.pending(sid)
                state='WARNING' if source_warning or pending else 'ONLINE' if files else 'NO_FILES'
                audit.status(s,state,f'{pending} pending unit(s)' if pending else 'Source scan completed',files=len(files),units=processed,success=state=='ONLINE')
        return not failed
    finally:
        conn.close()  # releases advisory lock; incomplete transaction is rolled back


def heartbeat(ok):
    target = os.environ.get('CWD_HEALTH_FILE')
    if target:
        path = Path(target)
        tmp = path.with_suffix('.tmp')
        tmp.write_text(json.dumps({'ok': ok, 'time': time.time()}), encoding='utf-8')
        tmp.replace(path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--machine-config', type=Path, default=CONFIG_ROOT/'Machine_config')
    parser.add_argument('--poll-seconds', type=int, default=int(os.environ.get('CWD_POLL_SECONDS', '10')))
    parser.add_argument('--check-config', action='store_true', help='Validate JSON only; no database connection')
    args = parser.parse_args()
    if not 1 <= args.poll_seconds <= 86400:
        parser.error('--poll-seconds must be between 1 and 86400')
    if not args.machine_config.is_dir():
        parser.error(f'Missing machine configuration directory: {args.machine_config}')
    if args.check_config:
        from . import erp_push
        active, issues = machine_configs(args.machine_config)
        for name, message in issues.items(): log(f'CONFIG ERROR {name} | {message}')
        log(f'Configuration check: {len(active)} enabled source(s), {len(issues)} issue(s)')
        erp_active, erp_issues = erp_push.erp_configs(args.machine_config.parent / 'ERP_config')
        for name, message in erp_issues.items(): log(f'ERP CONFIG ERROR {name} | {message}')
        if erp_active or erp_issues:
            log(f'ERP configuration check: {len(erp_active)} enabled target(s), {len(erp_issues)} issue(s)')
        return int(bool(issues) or bool(erp_issues))
    from .supervisor import run
    return run(args.machine_config,args.poll_seconds)


if __name__ == '__main__':
    sys.exit(main())
