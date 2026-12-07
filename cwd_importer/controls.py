"""Small per-source scheduler. No new dependencies."""
import time

DEFAULTS = {'poll_seconds':10, 'retry_seconds':60, 'warning_interval_seconds':3600,
            'batch_size':500, 'max_files_per_cycle':20, 'timeout_seconds':600,
            'window_seconds':0, 'cool_seconds':0}
LIMITS = {'poll_seconds':(1,86400), 'retry_seconds':(1,86400),
          'warning_interval_seconds':(60,86400), 'batch_size':(1,5000),
          'max_files_per_cycle':(1,10000), 'timeout_seconds':(10,86400),
          'window_seconds':(0,86400), 'cool_seconds':(0,86400)}

def validate(*layers):
    out = dict(DEFAULTS)
    for layer in layers:
        if not isinstance(layer,dict): raise ValueError('processing must be an object')
        for key,value in layer.items():
            if key not in LIMITS: raise ValueError(f'Unknown processing parameter: {key}')
            lo,hi=LIMITS[key]
            if type(value) is not int or not lo<=value<=hi:
                raise ValueError(f'processing.{key} must be an integer from {lo} to {hi}')
            out[key]=value
    if out['cool_seconds'] and not out['window_seconds']:
        raise ValueError('processing.cool_seconds requires a positive window_seconds')
    return out

class Scheduler:
    def __init__(self): self.next_run={}; self.offset={}
    def ready(self, sid, version):
        old=self.next_run.get(sid)
        return old is None or old[0]!=version or time.monotonic()>=old[1]
    def done(self,sid,version,seconds):
        self.next_run[sid]=(version,time.monotonic()+seconds)
    def rotate(self,sid,files):
        if not files: return files
        n=self.offset.get(sid,0)%len(files)
        return files[n:]+files[:n]
    def advance(self,sid,n): self.offset[sid]=self.offset.get(sid,0)+n
    def prune(self,ids):
        for mapping in (self.next_run,self.offset):
            for sid in set(mapping)-set(ids): mapping.pop(sid,None)
