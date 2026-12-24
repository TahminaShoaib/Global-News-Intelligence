"""Create dashboard summaries from the same deduplicated inputs as Gold."""
from pathlib import Path
import duckdb
root=Path(__file__).resolve().parents[2]
def build(mode,files,rows):
    db=duckdb.connect(config={'threads':2,'memory_limit':'750MB'})
    base=root/'data/streaming'/mode/'gold'
    base.mkdir(exist_ok=True,parents=True)
    try:
        def group(paths,out):
            db.read_parquet([str(x) for x in paths],hive_partitioning=False).create_view('s',replace=True)
            tmp=out.with_suffix('.partial')
            db.execute("""copy (select date_trunc('hour',DATEADDED) hour_utc,
            coalesce(nullif(trim(ActionGeo_CountryCode),''),'Unknown') country,
            coalesce(EventRootCode,'?') root_code, min(source_interval_utc) first_file,
            max(source_interval_utc) last_file,count(*) events,
            countif(AvgTone < -5) very_negative,countif(AvgTone>=-5 and AvgTone < -1) negative,
            countif(AvgTone between -1 and 1) neutral,countif(AvgTone>1 and AvgTone<=5) positive,
            countif(AvgTone>5) very_positive
            from s group by 1,2,3 order by 1,2) to ? (format parquet,compression snappy)""",[str(tmp)])
            tmp.replace(out)
        stream=root/f'cache/gold/{mode}_media.parquet'
        group(files,stream)
        inputs=[stream]
        if mode=='live':
            hist=root/'cache/gold/history_media.parquet'
            if not hist.exists():group(list((root/'data/history_202612162115/silver').glob('*/*.parquet')),hist)
            inputs.append(hist)
        db.read_parquet([str(p) for p in inputs]).create_view('m')
        if db.execute('select sum(events) from m').fetchall()[0][0]!=rows: raise ValueError('Media row mismatch')
        out=base/'media.parquet'
        tmp=out.with_suffix('.partial')
        db.execute("copy (select * from m order by hour_utc,country) to ? (format parquet,compression snappy,row_group_size 16384)",[str(tmp)])
        tmp.replace(out)
    finally:
        db.close()
