"""Verify historical Bronze against the frozen manifest and restore from the local seed."""
import hashlib,io,json,zipfile
from pathlib import Path
from live_events import ROOT,atomic,stamp
def main():
    base=ROOT/'data/bronze'
    status=ROOT/'checkpoints/gdelt_events/history_audit.json'
    verified=rows=0
    repaired=[]
    try:
        with zipfile.ZipFile(base/'historical-seed.zip') as seed:
            for prefix in ('historical_download_2026-11-09_2026-12-08','backfill_20261209_20261216211500'):
                report=ROOT/'reports/phase_1'/(prefix+'.json')
                for x in json.loads(report.read_text())['files']:
                    key=x['interval_utc']
                    name=key+'.export.CSV'
                    folder=base/'events/historical'/f'{key[:4]}-{key[4:6]}-{key[6:8]}'
                    data=seed.read(name+'.zip')
                    if len(data)!=x['compressed_bytes'] or hashlib.md5(data).hexdigest()!=x['md5']:
                        raise ValueError('invalid backup '+key)
                    with zipfile.ZipFile(io.BytesIO(data)) as z:
                        raw=z.read(name)
                    if len(raw.splitlines())!=x['rows']:
                        raise ValueError('row count mismatch '+key)
                    for p,b in [(folder/name,raw),(folder/(name+'.zip'),data)]:
                        if not p.exists() or p.read_bytes()!=b:
                            atomic(p,b)
                            repaired.append(p.name)
                    verified+=1
                    rows+=x['rows']
            if verified!=len(seed.namelist()):
                raise ValueError('manifest count mismatch')
    except Exception as exc:
        atomic(status,json.dumps(dict(state='error',error=str(exc),checked_utc=stamp())).encode())
        raise
    result=dict(state='ok',files=verified,rows=rows,repaired=repaired,checked_utc=stamp())
    atomic(status,json.dumps(result).encode())
    print(result)
if __name__=='__main__':
    main()
