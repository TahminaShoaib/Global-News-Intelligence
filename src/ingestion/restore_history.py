import requests, json, hashlib, io, zipfile, threading, time, os
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime,timezone
import sys
root=Path(__file__).resolve().parents[2]
b=root/'data/bronze/events'
reports=root/'reports/phase_1'
reports.mkdir(exist_ok=True,parents=True)
name=sys.argv[1]
if name not in ('historical_download_2026-11-09_2026-12-08','backfill_20261209_20261216211500'):
    raise ValueError('Select a frozen inventory')
items=json.loads((root/'config'/(name+'.json')).read_text())
if (reports/(name+'.json')).exists():
    raise FileExistsError('Preserving existing report. Restore only in a fresh project.')
existing={p.name:p for p in b.rglob('*.export.CSV*') if p.is_file()}
local=threading.local()
def save(p,data):
    p.parent.mkdir(exist_ok=True,parents=True)
    temp=p.with_suffix(p.suffix+'.partial')
    temp.write_bytes(data)
    temp.replace(p)
def fetch(i):
    t=i['interval_utc']
    assert len(t)==14 and t.isdigit()
    day=t[:4]+'-'+t[4:6]+'-'+t[6:8]
    folder=b/'historical'/day
    name=t+'.export.CSV'
    z=existing.get(name+'.zip',folder/(name+'.zip'))
    c=existing.get(name,folder/name)
    url='https://data.gdeltproject.org/gdeltv2/'+name+'.zip'
    assert i['url']==url
    for attempt in range(5):
        try:
            if z.exists(): data=z.read_bytes()
            else:
                if not hasattr(local,'s'): local.s=requests.Session()
                r=local.s.get(url,timeout=(10,30))
                r.raise_for_status()
                data=r.content
            if len(data)!=i['compressed_bytes'] or hashlib.md5(data).hexdigest()!=i['md5'].lower(): raise ValueError('size or MD5 mismatch')
            with zipfile.ZipFile(io.BytesIO(data)) as f:
                assert f.namelist()==[name] and f.getinfo(name).file_size<100000000
                raw=f.read(name)
            if not z.exists(): save(z,data)
            if not c.exists(): save(c,raw)
            if c.read_bytes()!=raw: raise ValueError('existing extracted data differs')
            lines=raw.splitlines()
            return dict(i,status='verified',archive=str(z.relative_to(root)),csv=str(c.relative_to(root)),rows=len(lines),wrong_width=sum(x.count(b'\t')!=60 for x in lines),extracted_bytes=len(raw),verified_utc=datetime.now(timezone.utc).isoformat())
        except Exception as e:
            if attempt==4 or z.exists(): return dict(i,status='failed',reason=repr(e))
            time.sleep(2**attempt)
results=[]
with ThreadPoolExecutor(10) as pool:
    jobs={pool.submit(fetch,i):i for i in items}
    for job in as_completed(jobs):
        try: a=job.result()
        except Exception as e: a=dict(jobs[job],status='failed',reason=repr(e))
        results.append(a)
        if a['status']=='failed' and sum(x['status']=='failed' for x in results)<5: print(a,flush=True)
        if len(results)%200==0: print(len(results),datetime.now(),flush=True)
ok=[x for x in results if x['status']=='verified']
report={k:sum(x[k] for x in ok) for k in ['rows','wrong_width','compressed_bytes','extracted_bytes']}
report.update(verified=len(ok),failed=len(items)-len(ok))
print(report,flush=True)
report['files']=sorted(results,key=lambda x:x['interval_utc'])
save(reports/(name+('.partial.json' if report['failed'] else '.json')),json.dumps(report,indent=2).encode())
raise SystemExit(int(len(ok)!=len(items)))
