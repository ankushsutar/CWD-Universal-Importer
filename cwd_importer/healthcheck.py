"""Docker liveness/readiness plus operator-facing full health; no network I/O."""
import argparse
import json
import os
import time
import tempfile
from pathlib import Path


def read_health():
    try:
        state=json.loads(Path(os.environ.get('CWD_HEALTH_FILE',str(Path(tempfile.gettempdir())/'cwd-health.json'))).read_text())
        age=time.time()-state['time']
        if not 0<=age<=int(os.environ.get('CWD_HEALTH_MAX_AGE','300')):
            return dict(state,ok=False,full_ok=False,status='STALE',age_seconds=age)
        return dict(state,age_seconds=round(age,1))
    except (OSError,ValueError,KeyError,TypeError):
        return {'ok':False,'full_ok':False,'status':'MISSING_OR_INVALID'}


def healthy(strict=False):
    return read_health().get('full_ok' if strict else 'ok') is True


def main():
    parser=argparse.ArgumentParser(); parser.add_argument('--strict',action='store_true'); parser.add_argument('--details',action='store_true'); args=parser.parse_args()
    state=read_health()
    if args.details: print(json.dumps(state,indent=2,ensure_ascii=False))
    return 0 if state.get('full_ok' if args.strict else 'ok') is True else 1


if __name__=='__main__':
    raise SystemExit(main())
