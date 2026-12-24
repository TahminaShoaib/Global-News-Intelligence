"""Independent snapshot audit. Run after Silver and Gold have caught up."""
from pathlib import Path
import json,duckdb
root=Path(__file__).resolve().parents[1]
import os
os.chdir(root)
db=duckdb.connect(config={'threads':2,'memory_limit':'900MB'})
def one(sql):
    return db.execute(sql).fetchall()[0]
def check(sql):
    result=one(sql)[0]
    if result: raise ValueError((result,sql))

for mode in ('live','replay'):
    base=Path('data/streaming')/mode
    path=base/'gold/country_hour.parquet'
    summary=json.loads((base/'gold/snapshot.json').read_text())
    db.execute(f"create or replace view g as select * from '{path.as_posix()}'")
    src=f"select DATEADDED, ActionGeo_CountryCode, NumMentions, AvgTone, QuadClass, NumArticles from '{base.as_posix()}/silver/*/*.parquet'"
    if mode=='live':
        src+=" union all select DATEADDED,ActionGeo_CountryCode,NumMentions,AvgTone,QuadClass,NumArticles from 'data/history_202612162115/silver/*/*.parquet'"
        if summary['duplicate_history_ids']: raise ValueError('Audit needs explicit historical overlap removal')
        check("""select count(*) from (select hour_utc, country_label,recorded_events,media_mentions
                  from 'data/history_202612162115/gold/hourly/*/*.parquet' where complete_hour
                  except all select hour_utc,country,observed_events,media_mentions from g)""")
    db.execute(f"""create or replace temp table ref as select date_trunc('hour',DATEADDED) h,
        coalesce(trim(ActionGeo_CountryCode),'Unknown') c,count(*) n,sum(NumMentions) mentions,
        avg(AvgTone) tone,avg(NumArticles) articles,countif(QuadClass in (3,4))/nullif(countif(QuadClass between 1 and 4),0) conflict
        from ({src}) group by 1,2""")
    check("""select count(*) from ref full join (select * from g where observed_events>0) on h=hour_utc and c=country
        where n is distinct from observed_events or mentions is distinct from media_mentions or
        (complete_hour and (abs(avg_tone-tone)>1e-7 or abs(article_mean-articles)>1e-8 or abs(conflict_share-conflict)>1e-8))""")
    check("""select count(*) from (select hour_utc from g where complete_hour group by 1 having abs(sum(global_share)-1)>1e-9)""")
    check("""select count(*) from (select *,lag(event_count) over w p1,lag(event_count,24) over w p24
        from g window w as (partition by country order by hour_utc))
        where lag_1h is distinct from p1 or lag_24h is distinct from p24 or
        (eligible_for_scoring and (hour_status!='final' or country='Unknown' or rolling_median is null)) or
        (not complete_hour and event_count is not null)""")
    print(mode,one("select sum(observed_events),sum(media_mentions),count(distinct hour_utc),countif(eligible_for_scoring) from g"))
    print(db.execute('select hour_utc, hour_status, received_intervals, sum(observed_events) from g group by 1,2,3 order by 1 desc limit 4').fetchall())
print('PASS country-hour counts, mentions, feature ratios, lags, historical comparison and scoring gates')
