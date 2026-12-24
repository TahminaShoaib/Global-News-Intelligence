"""Reconcile dashboard panels against independent Silver aggregations."""
from pathlib import Path
import duckdb,os
os.chdir(Path(__file__).resolve().parents[1])
d=duckdb.connect(config={'threads':2,'memory_limit':'700MB'})
for mode in ['live','replay']:
    g=f'data/streaming/{mode}/gold'
    src=f"select DATEADDED, ActionGeo_CountryCode, EventRootCode, AvgTone from 'data/streaming/{mode}/silver/*/*.parquet'"
    if mode=='live':
        src+=" union all select DATEADDED, ActionGeo_CountryCode,EventRootCode,AvgTone from 'data/history_202612162115/silver/*/*.parquet'"
    d.execute(f"create or replace view metrics as select * from '{g}/country_hour.parquet'")
    d.execute(f"create or replace view media as select * from '{g}/media.parquet'")
    diff=d.execute("""select count(*) from (select hour_utc,country,observed_events,events_with_tone from metrics where observed_events>0) full join
        (select hour_utc,country,sum(events) n,sum(very_negative+negative+neutral+positive+very_positive) tone from media group by 1,2)
        using(hour_utc,country) where n is distinct from observed_events or tone is distinct from events_with_tone""").fetchall()[0][0]
    if diff:raise ValueError((mode,'inconsistent coverage',diff))
    diff=d.execute(f"""select count(*) from (select date_trunc('hour',DATEADDED) hour_utc, coalesce(nullif(trim(ActionGeo_CountryCode),''),'Unknown') country,coalesce(EventRootCode,'?') root_code,count(*) n
        from ({src}) group by 1,2,3) full join (select hour_utc,country,root_code,sum(events) measured from media group by 1,2,3)
        using(hour_utc,country,root_code) where n is distinct from measured""").fetchall()[0][0]
    if diff:raise ValueError((mode,'source differences',diff))
    print('PASS',mode,d.execute('select sum(observed_events),sum(media_mentions),max(hour_utc) from metrics').fetchall())
    print(d.execute('select cast(hour_utc as date) as utc_day,sum(observed_events),sum(media_mentions) from metrics group by 1 order by 1 desc limit 2').fetchall())
