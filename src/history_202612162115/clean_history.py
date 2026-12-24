"""Run from the project root. Rebuild this fixed snapshot from verified inventories."""
import json, duckdb, hashlib, zipfile
from pathlib import Path
from datetime import datetime,timedelta
base=Path('data/history_202612162115')
base.mkdir(exist_ok=True)
db=duckdb.connect()
q=db.execute
q("set threads=3; set memory_limit='1600MB'; set preserve_insertion_order=false")
q("create table seen(id bigint)")
fields=json.loads(Path('config/gdelt_analytical_spark_schema.json').read_text(encoding='utf-8-sig'))['fields']
cols=[]
for j,f in enumerate(fields):
    v=f'v{j}'
    typ=f['type']
    expr={'long':"try_cast(v0 as bigint)",'date':"try_strptime(v1,'%Y%m%d')::date",
          'timestamp':"try_strptime(v59,'%Y%m%d%H%M%S')",'string':f"if(trim({v})='',null,{v})",
          'integer':f"try_cast({v} as integer)",'double':f"if(isfinite(try_cast({v} as double)),try_cast({v} as double),null)"}[typ]
    cols.append(expr+' as "' + f['name']+'"')
files=[]
for name in ['historical_download_2026-11-09_2026-12-08','backfill_20261209_20261216211500']:
    files+=json.loads(Path('reports/phase_1',name+'.json').read_text())['files']
assert len(files)==3638
for j,a in enumerate(files):
    assert a['interval_utc']==(datetime(2026,11,9)+timedelta(minutes=15*j)).strftime('%Y%m%d%H%M%S')
daily=[]
for offset in range(0,len(files),96):
    batch=files[offset:offset+96]
    day=str((datetime(2026,11,9)+timedelta(days=offset//96)).date())
    for a in batch:
        z=Path(a['archive'])
        assert hashlib.md5(z.read_bytes()).hexdigest()==a['md5']
        with zipfile.ZipFile(z) as archive:
            assert archive.read(Path(a['csv']).name)==Path(a['csv']).read_bytes()
    paths=[Path(a['csv']).as_posix() for a in batch]
    schema={f'v{k}':'VARCHAR' for k in range(61)}
    q(f"""create or replace temp table parsed as select {','.join(cols)},
        parse_filename(filename) source_file, left(parse_filename(filename),14) source_interval_utc,
        case when not regexp_full_match(coalesce(v0,''),'[0-9]+') or try_cast(v0 as bigint) is null then 'id'
        when not regexp_full_match(coalesce(v59,''),'[0-9]{{14}}') or try_strptime(v59,'%Y%m%d%H%M%S') is null then 'timestamp'
        when left(v59,8)<>left(parse_filename(filename),8) then 'date_mismatch' end as reason
        from read_csv({paths},columns={schema},delim='\t',quote='',escape='',header=false,auto_detect=false,filename=true)""")
    n=q('select count(*) from parsed').fetchone()[0]
    assert n==sum(x['rows'] for x in batch)
    q("""create or replace temp table ranked as select p.* exclude(reason),
      case when reason is not null then reason when s.id is not null or row_number() over
      (partition by GLOBALEVENTID order by reason nulls first,DATEADDED,source_interval_utc,SOURCEURL) > 1
      then 'duplicate' end as rejection from parsed p left join seen s on p.GLOBALEVENTID=s.id""")
    for layer,cond,exclude in [('silver','is null','exclude(rejection)'),('quarantine','is not null','')]:
        folder=base/layer/('date='+day)
        folder.mkdir(parents=True,exist_ok=True)
        path=(folder/'part-000.parquet').as_posix()
        q(f"copy (select * {exclude} from ranked where rejection {cond}) to '{path}' (format parquet, compression snappy)")
    silver=(base/'silver'/('date='+day)/'part-000.parquet').as_posix()
    q(f"insert into seen select GLOBALEVENTID from '{silver}'")
    rejects=dict(q(f"select rejection,count(*) from '{path}' group by rejection").fetchall())
    valid,missing=q(f"select count(*),count(*) filter(ActionGeo_CountryCode is null) from '{silver}'").fetchone()
    assert valid+sum(rejects.values())==n
    daily.append(dict(day=day,files=len(batch),raw=n,silver=valid,unknown=missing,rejections=rejects))
    print(day,n,valid,rejects,flush=True)
assert q('select count(*)=count(distinct id) from seen').fetchone()[0]
(base/'silver.json').write_text(json.dumps(daily,indent=2))
