"""Inclusive event-date filter; never changes the stored values or record identity."""
import datetime as dt
import hashlib
import json
import re
from functools import lru_cache
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


@lru_cache(maxsize=32)
def zone(name):
    return ZoneInfo(name)


def event_date(value, policy):
    """Naive timestamps are local; aware timestamps are converted to configured zone."""
    if isinstance(value, dt.datetime):
        stamp = value
    elif isinstance(value, dt.date):
        return value
    else:
        if not isinstance(value, str) or not value.strip():
            raise ValueError('Missing event date')
        text = value.strip()
        fmt = policy.get('format')
        if fmt:
            stamp = dt.datetime.strptime(text, fmt)
        else:
            # ISO year-first or explicitly day-first. No ambiguous US month-first guess.
            match = re.fullmatch(r'(\d{1,2})([-/.])(\d{1,2})\2(\d{4})(.*)', text)
            if match:
                day, _, month, year, suffix = match.groups()
                text = f'{year}-{int(month):02d}-{int(day):02d}{suffix}'
            if not re.match(r'^\d{4}-\d{2}-\d{2}(?:$|[ T])', text):
                raise ValueError('Expected a complete ISO or DD-MM-YYYY date')
            try:
                stamp = dt.datetime.fromisoformat(text.replace('Z', '+00:00'))
            except ValueError:
                for f in ('%Y-%m-%d %I:%M:%S %p', '%Y-%m-%d %I:%M %p'):
                    try:
                        stamp = dt.datetime.strptime(text, f)
                        break
                    except ValueError:
                        pass
                else:
                    raise ValueError('Invalid event date or timestamp') from None
    if stamp.tzinfo is not None:
        stamp = stamp.astimezone(zone(policy.get('timezone', 'Asia/Kolkata')))
    return stamp.date()


def validate(raw, columns, allow_filename=True):
    if raw is None:
        return None
    if not isinstance(raw, dict) or type(raw.get('enabled', True)) is not bool:
        raise ValueError('date_filter must be an object with boolean enabled')
    if not raw.get('enabled', True):
        return None
    unknown = set(raw) - {'enabled','from_date','to_date','source','field','format','timezone','filename_regex'}
    if unknown:
        raise ValueError(f'Unknown date_filter settings: {sorted(unknown)}')
    policy = dict(raw)
    policy['enabled'] = True
    policy.setdefault('source', 'column')
    policy.setdefault('timezone', 'Asia/Kolkata')
    if not isinstance(policy['timezone'], str):
        raise ValueError('date_filter.timezone must be an IANA timezone name')
    try:
        zone(policy['timezone'])
    except (ValueError, ZoneInfoNotFoundError):
        raise ValueError('Invalid date_filter.timezone') from None
    if policy.get('format') is not None:
        fmt = policy['format']
        if not isinstance(fmt, str) or not fmt or not all(x in fmt for x in ('%Y','%m','%d')):
            raise ValueError('date_filter.format must include %Y, %m and %d')
    if policy['source'] == 'column':
        if policy.get('field') not in columns:
            raise ValueError('date_filter.field must be a mapped destination column')
    elif policy['source'] == 'filename' and allow_filename:
        pattern = policy.get('filename_regex')
        if not isinstance(pattern, str) or not pattern or 'date' not in re.compile(pattern).groupindex:
            raise ValueError('date_filter.filename_regex must contain a named date group (?P<date>...)')
    else:
        raise ValueError('date_filter.source must be column (or filename for file machines)')
    # Bounds are always date-only, independent of the source timestamp format.
    for key in ('from_date','to_date'):
        val = policy.get(key)
        if val is None and key == 'to_date':
            continue
        if not isinstance(val, str) or not re.fullmatch(r'(?:\d{4}-\d{2}-\d{2}|\d{2}-\d{2}-\d{4})', val):
            raise ValueError(f'date_filter.{key} must be YYYY-MM-DD or DD-MM-YYYY')
        policy[key] = event_date(val, {}).isoformat()
    if policy.get('to_date') and policy['to_date'] < policy['from_date']:
        raise ValueError('date_filter.to_date must not precede from_date')
    return policy


def filename_date(policy, label):
    match = re.search(policy['filename_regex'], Path(label.replace('\\','/')).name)
    if not match:
        raise ValueError('No event date found in filename; check date_filter.filename_regex')
    return event_date(match.group('date'), policy)


def accepts(policy, record, file_date=None):
    if not policy:
        return True
    day = (file_date if policy['source'] == 'filename' else event_date(record[policy['field']], policy)).isoformat()
    return day >= policy['from_date'] and (not policy.get('to_date') or day <= policy['to_date'])


def fingerprint(policy):
    if not policy:
        return None
    return hashlib.sha256(json.dumps(policy, sort_keys=True, separators=(',', ':')).encode()).digest()
