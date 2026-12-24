"""One restartable GDELT Events poll per scheduled invocation. All times UTC."""
import hashlib, io, json, logging, os, re, shutil, sqlite3, time, zipfile
from datetime import datetime, timedelta, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
import requests

ROOT = Path(__file__).resolve().parents[2]
BASE = 'https://data.gdeltproject.org/gdeltv2/'
FMT = '%Y%m%d%H%M%S'
STEP = timedelta(minutes=15)
PAT = re.compile(rb'(?m)^(\d+) ([a-fA-F0-9]{32}) https?://data\.gdeltproject\.org/gdeltv2/(\d{14})\.export\.CSV\.zip\r?$')

def now():
    return datetime.now(timezone.utc).replace(tzinfo=None)

def stamp():
    return now().isoformat(timespec='seconds')+'Z'

ORIGIN = 'https://storage.googleapis.com/data.gdeltproject.org/gdeltv2/'

def download(base, name, tail=None):
    headers={'Cache-Control':'no-cache'}
    if tail:
        headers['Range']=f'bytes=-{tail}'
    with requests.get(base+name,headers=headers,timeout=(4,12),stream=True) as r:
        r.raise_for_status()
        if tail and r.status_code!=206:
            raise ValueError('manifest server ignored byte range')
        return r.content

def get(name, tail=None, expected=None):
    # Never accept a fallback ZIP without the size and digest from the feed.
    for base in (BASE,ORIGIN):
        try:
            content=download(base,name,tail)
            if expected and (len(content),hashlib.md5(content).hexdigest())!=expected:
                raise ValueError('manifest checksum or length mismatch')
            if tail and not index(content):
                raise ValueError('empty archive index')
            if base==ORIGIN:
                logging.info('origin recovery %s',name)
            return content
        except (requests.RequestException,ValueError) as exc:
            if base==ORIGIN:
                raise
            logging.warning('primary failed %s %s, trying origin',name,exc)

def latest_index():
    candidates={}
    for base in (BASE,ORIGIN):
        try:
            entries=index(download(base,'lastupdate.txt'))
            if len(entries)!=1:
                raise ValueError('invalid latest manifest')
            key,meta=next(iter(entries.items()))
            end=datetime.strptime(key,FMT)
            if end.minute%15 or end.second or end>now()+STEP:
                raise ValueError('unexpected source time')
        except (requests.RequestException,ValueError) as exc:
            logging.warning('manifest unavailable %s %s',base,exc)
            continue
        if key in candidates and candidates[key]!=meta:
            raise ValueError('conflicting GDELT manifests')
        candidates[key]=meta
    if not candidates:
        raise ValueError('both manifests unavailable')
    key=max(candidates)
    return {key:candidates[key]}

def index(content):
    return {t.decode():(int(n),h.decode().lower()) for n,h,t in PAT.findall(content)}

def atomic(path, data):
    path.parent.mkdir(parents=True,exist_ok=True)
    tmp=path.with_suffix(path.suffix+'.partial')
    tmp.write_bytes(data)
    tmp.replace(path)

def ingest(db, folder, key, meta, fetch):
    size,md5=meta
    name=key+'.export.CSV'
    day=datetime.strptime(key,FMT).date().isoformat()
    csv=folder/day/name
    archive=folder/day/(name+'.zip')
    data=archive.read_bytes() if archive.exists() else b''
    if hashlib.md5(data).hexdigest()!=md5:
        data=get(name+'.zip',expected=meta) if fetch is get else fetch(name+'.zip')
    if len(data)!=size or hashlib.md5(data).hexdigest()!=md5:
        raise ValueError('manifest checksum or length mismatch')
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        if z.namelist()!=[name] or z.getinfo(name).file_size>100_000_000:
            raise ValueError('unexpected archive contents')
        raw=z.read(name)
    lines=raw.splitlines()
    if not lines or any(x.count(b'\t')!=60 for x in lines):
        raise ValueError('empty export or invalid field count')
    atomic(archive,data)
    atomic(csv,raw)
    with db:
        db.execute('insert into exports values(?,?,?,?,?,?,?) on conflict(interval_utc) do nothing',
            (key,md5,size,len(raw),len(lines),stamp(),BASE+name+'.zip'))
    logging.info('verified %s rows=%d',key,len(lines))

def poll(db, folder, start, fetch=get):
    db.execute('create table if not exists exports(interval_utc text primary key, md5 text, compressed_bytes integer, extracted_bytes integer, rows integer, verified_utc text, url text)')
    live=latest_index() if fetch is get else index(fetch('lastupdate.txt'))
    if len(live)!=1:
        raise ValueError('Expected one GDELT Events export')
    latest=max(live)
    end=datetime.strptime(latest,FMT)
    if end.minute%15 or end.second or end>now()+STEP:
        raise ValueError('Unexpected feed time')
    known={r[0] for r in db.execute('select interval_utc from exports')}
    cursor=start+STEP
    pending=[]
    while cursor<=end:
        key=cursor.strftime(FMT)
        if key not in known:
            pending.append(key)
        cursor+=STEP
    # Prioritize the newest release even if the archive index is unavailable.
    errors=[]
    added=0
    if latest in pending:
        try:
            ingest(db,folder,latest,live[latest],fetch)
            added+=1
            pending.remove(latest)
        except Exception as exc:
            errors.append(f'{latest} {exc}')
    gaps=[k for k in pending if k!=latest]
    if gaps:
        span=int((end-datetime.strptime(gaps[0],FMT))/STEP)
        tail=max(500000,(span+10)*1024)
        manifest=index(fetch('masterfilelist.txt',tail))
        if fetch is get and any(k not in manifest for k in gaps[:192]):
            manifest.update(index(download(ORIGIN,'masterfilelist.txt',tail)))
        for key in gaps[:192]:
            if key not in manifest:
                continue
            try:
                ingest(db,folder,key,manifest[key],fetch)
                pending.remove(key)
                added+=1
            except Exception as exc:
                errors.append(f'{key} {exc}')
    # Audit a rotating slice every minute. Rebuild damaged files without
    # resetting the original verification time or republishing Kafka messages.
    records=db.execute('select interval_utc,compressed_bytes,md5 from exports order by interval_utc').fetchall()
    repaired=0
    db.execute('create table if not exists bronze_audit (id integer primary key, cursor integer, retry text)')
    row=db.execute('select cursor,retry from bronze_audit where id=1').fetchone()
    if records:
        offset,retry=(row[0]%len(records),set(json.loads(row[1]))) if row else (0,set())
        audit=(records[offset:]+records[:offset])[:32]
        audit.extend([r for r in records if r[0] in retry and r not in audit][:8])
        for key,size,digest in audit:
            path=folder/datetime.strptime(key,FMT).date().isoformat()/(key+'.export.CSV.zip')
            try:
                blob=path.read_bytes() if path.exists() else b''
                csv=path.with_suffix('')
                valid=(len(blob)==size and hashlib.md5(blob).hexdigest()==digest and csv.exists())
                if valid:
                    with zipfile.ZipFile(io.BytesIO(blob)) as z:
                        valid=csv.read_bytes()==z.read(csv.name)
                if not valid:
                    ingest(db,folder,key,(size,digest),fetch)
                    logging.warning('repaired Bronze %s',key)
                    repaired+=1
                retry.discard(key)
            except Exception as exc:
                retry.add(key)
                errors.append(f'{key} Bronze audit: {exc}')
        with db:
            db.execute('insert or replace into bronze_audit values (1,?,?)',((offset+32)%len(records),json.dumps(sorted(retry))))
    count,rows,last=db.execute('select count(*),coalesce(sum(rows),0),max(interval_utc) from exports').fetchone()
    stale=now()-end>timedelta(minutes=45) or latest<max(last or '',start.strftime(FMT))
    return dict(state='degraded' if stale or pending or errors else 'current',source_utc=latest,
        last_verified_utc=last,added=added,live_files=count,live_rows=rows,
        repaired=repaired,missing=len(pending),first_missing=pending[:10],errors=errors[:5],stale=stale)

def main():
    state=ROOT/'checkpoints/gdelt_events'
    state.mkdir(parents=True,exist_ok=True)
    handler=RotatingFileHandler(state/'poll.log',maxBytes=2_000_000,backupCount=6)
    logging.basicConfig(level=logging.INFO,handlers=[handler],format='%(asctime)sZ %(message)s')
    logging.Formatter.converter=time.gmtime
    with (state/'worker.lock').open('a+b') as lock:
        lock.seek(0)
        try:
            if os.name=='nt':
                import msvcrt
                msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
            else:
                import fcntl
                fcntl.flock(lock.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
        except OSError:
            return 0
        try:
            if shutil.disk_usage(ROOT).free<2_000_000_000:
                raise RuntimeError('Less than 2 GB free')
            history=json.loads((ROOT/'reports/phase_1/backfill_20261209_20261216211500.json').read_text())
            start=datetime.strptime(max(i['interval_utc'] for i in history['files'] if i['status']=='verified'),FMT)
            db=sqlite3.connect(state/'ledger.sqlite')
            try:
                result=poll(db,ROOT/'data/bronze/events/live',start)
            finally:
                db.close()
        except Exception as exc:
            logging.exception('poll failed')
            result=dict(state='error',error=str(exc))
        result['checked_utc']=stamp()
        logging.info(json.dumps(result))
        atomic(state/'status.json',json.dumps(result,indent=2).encode())
        return int(result['state']=='error')

if __name__=='__main__':
    raise SystemExit(main())
