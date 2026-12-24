"""Publish independent live and replay snapshots from committed Silver batches."""
import hashlib,json,sqlite3,sys,msvcrt,traceback,subprocess
from pathlib import Path
import pandas as pd
import duckdb
from gold_features import grid
root=Path(__file__).resolve().parents[2]
hist=root/'data/history_202612162115'
cache=root/'cache/gold'
state=root/'checkpoints/gold'
for p in (cache,state): p.mkdir(exist_ok=True,parents=True)

def read(path):
    return json.loads(path.read_text())

def save(path,obj):
    tmp=path.with_suffix('.tmp')
    tmp.write_text(json.dumps(obj,indent=2,default=str))
    tmp.replace(path)

def now():
    return pd.Timestamp.now('UTC').tz_localize(None)

def database(path):
    return sqlite3.connect(path.as_uri()+'?mode=ro',uri=True)

def plan(mode,jobs,historical):
    db=database(root/'checkpoints/silver'/mode/'sink.sqlite')
    db.execute('begin')
    reports=[json.loads(x[0]) for x in db.execute('select report from batches order by id')]
    counts=dict(db.execute('select file_id,count(*) from accepted group by file_id'))
    db.close()
    if not reports: return None
    files=[root/p for r in reports for p in r['files'] if 'silver' in Path(p).parts]
    live=mode=='live'
    expect={}
    if live:
        expect.update(historical)
        db=database(root/'checkpoints/gdelt_events/ledger.sqlite')
        verified={}
        for interval,n,stamp in db.execute('select interval_utc,rows,verified_utc from exports'):
            expect[interval]=n
            verified[interval]=stamp
        db.close()
    else:
        expect={t:historical[t] for t in counts}
    coverage={pd.Timestamp(t):((t in historical and live) or counts.get(t)==n) for t,n in expect.items()}
    if live:
        for t in pd.date_range(min(coverage),max(coverage),freq='15min'):
            coverage.setdefault(t,False)
    if not set(counts)<=set(expect): raise ValueError('Missing source inventory')
    version=hashlib.sha256(json.dumps(['v3' if live else 'v2',reports[-1]['batch'],counts,expect,str(now().floor('h'))],sort_keys=True).encode()).hexdigest()
    output=root/'data/streaming'/mode/'gold'
    output.mkdir(exist_ok=True,parents=True)
    path=output/'country_hour.parquet'
    receipt=output/'snapshot.json'
    if (output/'media.parquet').exists() and path.exists() and receipt.exists() and read(receipt)['version']==version:
        return None
    parts=[cache/'history.parquet'] if live else []
    if live and not parts[0].exists():
        jobs.append(dict(out=str(parts[0]),files=[str(p) for p in (hist/'silver').glob('*/*.parquet')],rows=sum(historical.values())))
    rows=sum(counts.values())
    if not files: return None
    db=duckdb.connect(config={'threads':2,'memory_limit':'800MB'})
    live_paths=[p.as_posix() for p in files]
    db.read_parquet(live_paths,hive_partitioning=False).create_view('events')
    n,unique,last=db.execute('select count(*),count(distinct GLOBALEVENTID),max(DATEADDED) from events').fetchall()[0]
    if n!=rows or n!=unique: raise ValueError('Silver manifest mismatch')
    overlap=0
    if live:
        db.read_parquet((hist/'silver/*/*.parquet').as_posix()).create_view('history')
        db.execute('create temp table collisions as select e.GLOBALEVENTID from events e semi join history h on try_cast(e.GLOBALEVENTID as bigint)=h.GLOBALEVENTID')
        overlap=db.execute('select count(*) from collisions').fetchall()[0][0]
        if overlap:
            filtered=(cache/'live_filtered.parquet').as_posix()
            db.execute(f"copy (select * from events anti join collisions using(GLOBALEVENTID)) to '{filtered}' (format parquet)")
            live_paths=[filtered]
    db.close()
    if rows>overlap:
        agg=cache/f'{mode}.parquet'
        tag=cache/f'{mode}.json'
        signature=hashlib.sha256(json.dumps(reports,sort_keys=True).encode()).hexdigest()
        if not agg.exists() or not tag.exists() or read(tag).get('signature')!=signature:
            jobs.append(dict(out=str(agg),files=live_paths,rows=rows-overlap,signature=signature))
        parts.append(agg)
    return dict(mode=mode,verified=verified if live else {},media_files=live_paths,version=version,parts=parts,coverage=coverage,latest=pd.Timestamp(last),
                rows=rows-overlap+(sum(historical.values()) if live else 0),overlap=overlap,path=path,receipt=receipt)

def freshness(previous,coverage,verified,published):
    # Preserve first publication through retries and hourly rebuilds. Do not
    # assign today's timestamp to old intervals present before instrumentation.
    prior=previous.get('freshness',{})
    cutoff=published-pd.Timedelta(hours=24)
    records={r['interval']:r for r in prior.get('samples',[]) if pd.Timestamp(r['interval'])>=cutoff}
    baseline=prior.get('baseline',previous.get('latest_event_utc'))
    holes=set(prior.get('holes',previous.get('unconfirmed',[])))
    for key,stamp in verified.items():
        t=pd.Timestamp(key)
        if t<cutoff or not coverage.get(t) or key in records:continue
        if baseline and t<=pd.Timestamp(baseline) and str(t) not in holes:continue
        records[key]=dict(interval=key,verified_utc=stamp,first_gold_utc=str(published),
                          minutes=round((published-t).total_seconds()/60,3))
    return dict(baseline=baseline,holes=sorted(holes),samples=[records[k] for k in sorted(records)])

def publish(p):
    metrics=pd.concat([pd.read_parquet(x) for x in p['parts']],ignore_index=True)
    df=grid(metrics,p['coverage'],now(),p['latest'])
    if df.observed_events.sum()!=p['rows'] or df.duplicated(['country','hour_utc']).any():
        raise ValueError('Unbalanced country-hour output')
    path=p['path']
    tmp=path.with_suffix('.partial')
    df.to_parquet(tmp,index=False,compression='snappy')
    check=pd.read_parquet(tmp,columns=['observed_events','hour_utc','hour_status'])
    if check.observed_events.sum()!=p['rows']: raise ValueError('Parquet readback mismatch')
    summary=dict(version=p['version'],mode=p['mode'],published_utc=now(),latest_event_utc=p['latest'],
        observed_events=p['rows'],duplicate_history_ids=p['overlap'],grid_rows=len(df),
        country_codes=int(df.country.nunique()-1),eligible_country_hours=int(df.eligible_for_scoring.sum()),
        hours=check.drop_duplicates('hour_utc').hour_status.value_counts().to_dict(),
        intervals_received=int(sum(p['coverage'].values())),expected_intervals=len(p['coverage']),
        unconfirmed=[str(k) for k,v in p['coverage'].items() if not v])
    from media_gold import build
    build(p["mode"],p["media_files"],p["rows"])
    tmp.replace(path)
    summary['published_utc']=now()
    if p['mode']=='live':
        previous=read(p['receipt']) if p['receipt'].exists() else {}
        summary['freshness']=freshness(previous,p['coverage'],p['verified'],summary['published_utc'])
    save(p['receipt'],summary)
    print({k:v for k,v in summary.items() if k!='freshness'},flush=True)

def refresh():
    historical={}
    for name in ['historical_download_2026-11-09_2026-12-08','backfill_20261209_20261216211500']:
        entries=read(root/'reports/phase_1'/(name+'.json'))['files']
        historical.update({i['interval_utc']:i['rows'] for i in entries if i['status']=='verified'})
    if len(historical)!=3638 or sum(historical.values())!=3792427: raise ValueError('Unexpected historical sample')
    jobs=[]
    plans=[plan(mode,jobs,historical) for mode in ['live','replay']]
    if jobs:
        save(cache/'jobs.json',jobs)
        subprocess.run([sys.executable,str(Path(__file__).with_name('gold_spark.py')),str(cache/'jobs.json')],check=True,timeout=900)
        for job in jobs:
            if 'signature' in job: save(Path(job['out']).with_suffix('.json'),dict(signature=job['signature']))
    for p in plans:
        if p: publish(p)
    return [p['mode'] for p in plans if p]

if __name__=='__main__':
    with (state/'refresh.lock').open('a+b') as f:
        f.seek(0)
        msvcrt.locking(f.fileno(),msvcrt.LK_NBLCK,1)
        start=now()
        try:
            changed=refresh()
            status=dict(state='ok',updated=changed)
        except Exception:
            status=dict(state='error',error=traceback.format_exc())
            raise
        finally:
            save(state/'status.json',dict(status,started_utc=start,checked_utc=now()))
