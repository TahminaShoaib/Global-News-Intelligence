from pathlib import Path
import json,duckdb
b=Path('data/history_202612162115')
db=duckdb.connect()
q=db.execute
q("set threads=3;set memory_limit='1400MB'")
for name,folder in [('s','silver'),('g','gold/hourly'),('a','gold/alerts'),('pilot','../gold/hourly/date=2026-12-08')]:
    q(f"create view {name} as select * from read_parquet('{b}/{folder}/**/*.parquet',hive_partitioning=false)")
def check(sql):
    n=q(sql).fetchone()[0]
    print(n)
    assert n==0
check("""select count(*) from (select date_trunc('hour',DATEADDED) h,count(*) n,sum(NumMentions) m from s group by 1)
full join (select hour_utc h,sum(recorded_events) nn,sum(media_mentions) mm from g group by 1) using(h)
where n is distinct from nn or m is distinct from mm""")
check("""select count(*) from (select hour_utc,action_country_code,recorded_events,media_mentions from pilot
except all select hour_utc,action_country_code,recorded_events,media_mentions from g where hour_utc::date='2026-12-08')""")
check("""select count(*) from (select hour_utc,sum(observed_events) n from a group by 1)
full join (select hour_utc,sum(recorded_events) nn from g where complete_hour and action_country_code is not null group by 1) using(hour_utc)
where n is distinct from nn""")
print(q('select count(*),sum(recorded_events),sum(media_mentions),sum(recorded_events) filter(action_country_code is null) from g').fetchone())
q(f"""copy (select hour_utc::date utc_day,count(distinct hour_utc) observed_hours,
count(distinct hour_utc) filter(complete_hour) scored_hours,sum(recorded_events) events,
sum(media_mentions) mentions,sum(recorded_events) filter(action_country_code is null) unknown_country_events
from g group by 1 order by 1) to '{b}/daily.csv' (header)""")
