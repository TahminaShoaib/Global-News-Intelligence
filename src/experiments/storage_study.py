"""Matched CSV/Snappy study. Run from the project root with the project interpreter."""
import duckdb,json,time,os,psutil,statistics,csv,platform,hashlib
from pathlib import Path
from datetime import datetime,timezone
out=Path('reports/experiments')
out.mkdir(exist_ok=True,parents=True)
cache=Path('cache/experiments')
cache.mkdir(exist_ok=True,parents=True)
files=sorted(Path('data/history_202612162115/silver').glob('date=*/part-*.parquet'))
files=[x for x in files if '2026-11-09'<=x.parent.name[5:]<='2026-12-08']
assert len(files)==30
def connect():
    return duckdb.connect(config={'memory_limit':'256MB','threads':1,'preserve_insertion_order':False,'temp_directory':str(cache/'tmp')})
db=connect()
schema=dict((x[0],x[1]) for x in db.execute(f"describe select * from read_parquet('{files[0].as_posix()}', hive_partitioning=false)").fetchall())
assert len(schema)==63
cs=[]
for f in files:
    p=cache/(f.parent.name[5:]+'.csv')
    if not p.exists() or f.stat().st_mtime>p.stat().st_mtime:
        tmp=p.with_suffix('.tmp')
        db.execute(f"""copy (select * from read_parquet('{f.as_posix()}',hive_partitioning=false)) to '{tmp.as_posix()}' (format csv, header true, nullstr '\\N')""")
        tmp.replace(p)
    cs.append(p)
sources={'CSV':f"""read_csv({[x.as_posix() for x in cs]},columns={schema},header=true,delim=',',quote='"',escape='"',auto_detect=false,nullstr='\\N',parallel=false)""",
         'Parquet':f"read_parquet({[x.as_posix() for x in files]},hive_partitioning=false)"}
env=dict(utc=datetime.now(timezone.utc).isoformat(),duckdb=duckdb.__version__,platform=platform.platform(),processor=os.getenv('PROCESSOR_IDENTIFIER'),
         cores=psutil.cpu_count(),ram_bytes=psutil.virtual_memory().total,threads=1,limit='256MB',columns=len(schema),
         bytes={name:sum(f.stat().st_size for f in parts) for name,parts in [('CSV',cs),('Parquet',files)]})
print(env,flush=True)
(out/'environment.json').write_text(json.dumps(env,indent=2))
db.close()
queries={
 'full_scan':"select count(*),bit_xor(hash("+','.join('"'+c+'"' for c in schema)+")),sum(GLOBALEVENTID) from events",
 'country_date':"select count(*),sum(NumMentions),sum(NumArticles) from events where ActionGeo_CountryCode='PK' and DATEADDED>=timestamp '2026-12-01' and DATEADDED<timestamp '2026-12-08'",
 'projection':"select sum(NumMentions),sum(NumSources),sum(NumArticles) from events",
 'country_hour':"select date_trunc('hour',DATEADDED),ActionGeo_CountryCode,count(*),sum(NumMentions) from events group by 1,2 order by 1,2"}
(out/'queries.json').write_text(json.dumps(queries,indent=2))
timings=[]
ref={}
with open(out/'storage_runs.csv','w',newline='') as h:
    w=csv.writer(h)
    w.writerow(['workload','format','pass','seconds','result_rows','sha256'])
    for i,(key,sql) in enumerate(queries.items()):
        for repeat in range(4):
            for fmt in (['CSV','Parquet'] if (repeat+i)%2==0 else ['Parquet','CSV']):
                db=connect()
                db.execute('create view events as select * from '+sources[fmt])
                t=time.perf_counter()
                rows=db.execute(sql).fetchall()
                elapsed=time.perf_counter()-t
                db.close()
                digest=hashlib.sha256(repr(rows).encode()).hexdigest()
                if key=='full_scan':assert rows[0][0]==3000779
                if key in ref and ref[key]!=digest:raise ValueError((key,fmt,rows[:1]))
                ref[key]=digest
                w.writerow([key,fmt,repeat,elapsed,len(rows),digest])
                h.flush()
                timings.append((key,fmt,repeat,elapsed))
                print(key,fmt,repeat,round(elapsed,3),rows[:1],flush=True)
with open(out/'storage_summary.csv','w',newline='') as h:
    w=csv.writer(h)
    w.writerow(['query','format','first_seconds','repeat_median_seconds','repeat_iqr_seconds'])
    for key in queries:
        for fmt in sources:
            t=[x[3] for x in timings if x[:2]==(key,fmt)]
            q=statistics.quantiles(t[1:],method='inclusive')
            w.writerow([key,fmt,t[0],q[1],q[2]-q[0]])
