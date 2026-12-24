"""Frozen GDELT audit and descriptive statistics. Run from project root."""
import json,csv,sqlite3,statistics,re,hashlib
from pathlib import Path
from datetime import datetime
import duckdb
out=Path('reports/experiments')
out.mkdir(exist_ok=True,parents=True)
db=duckdb.connect(config={'threads':1,'memory_limit':'280MB','temp_directory':'cache/experiments/eda_tmp'})
files=[p.as_posix() for p in sorted(Path('data/history_202612162115/silver').glob('date=*/*.parquet')) if '2026-11-09'<=p.parent.name[5:]<='2026-12-08']
assert len(files)==30
db.read_parquet(files,hive_partitioning=False).create_view('e')
q=db.execute
def table(name,sql):
    r=q(sql)
    cols=[c[0] for c in r.description]
    data=r.fetchall()
    with open(out/(name+'.csv'),'w',encoding='utf-8',newline='') as f:
        w=csv.writer(f);w.writerow(cols);w.writerows(data)
    print(name,len(data),data[0],flush=True)
    return [dict(zip(cols,x)) for x in data]
metrics="""count(*) events,sum(NumMentions) mentions,count(AvgTone) tone_n,
round(avg(AvgTone),4) tone,round(quantile_cont(AvgTone,.25),4) tone_q25,round(median(AvgTone),4) tone_median,
round(quantile_cont(AvgTone,.75),4) tone_q75,round(avg(NumSources),3) sources_mean,
round(avg(NumArticles),3) articles_mean,countif(QuadClass in (3,4)) conflict,
round(100.0*countif(QuadClass in (3,4))/nullif(countif(QuadClass between 1 and 4),0),3) conflict_pct,
countif(ActionGeo_CountryCode is null) unknown_geo"""
total=table('overview',f"""select {metrics},count(distinct ActionGeo_CountryCode) countries,
count(distinct source_file) exports,countif(SQLDATE is null) missing_date,
countif(SQLDATE<cast(DATEADDED as date)) prior_date,countif(SQLDATE>cast(DATEADDED as date)) future_date,
countif(NumSources<0 or NumMentions<0 or NumArticles<0) negative_counts,
countif(abs(ActionGeo_Lat)>90 or abs(ActionGeo_Long)>180) invalid_coordinates,
countif(source_interval_utc<>strftime(DATEADDED,'%Y%m%d%H%M%S')) different_interval
from e""")[0]
assert total['events']==3000779 and total['exports']==2880
q("create temp table eventids as select GLOBALEVENTID from e")
assert q('select count(distinct GLOBALEVENTID) from eventids').fetchall()[0][0]==total['events']
day=table('daily',f"select DATEADDED::date utc_date,dayname(DATEADDED) weekday,{metrics} from e group by 1,2 order by 1")
hours=table('hours',f"select date_trunc('hour',DATEADDED) hour_utc,{metrics} from e group by 1 order by 1")
clock=table('hour_of_day',f"select hour(DATEADDED) hour_utc,{metrics} from e group by 1 order by 1")
countries=table('countries',f"""select coalesce(ActionGeo_CountryCode,'Unknown') country,{metrics},
round(100.0*count(*)/sum(count(*)) over (),4) global_pct from e group by 1 order by events desc""")
root=table('cameo',f"select EventRootCode root_code,{metrics} from e group by 1 order by events desc")
quad=table('quad',"select QuadClass quad,count(*) events,round(avg(AvgTone),3) tone from e group by 1 order by 1")
coverage=table('distributions',"""select 'Sources' indicator, min(NumSources) minimum,median(NumSources) median_value,quantile_disc(NumSources,.9) p90,quantile_disc(NumSources,.99) p99,max(NumSources) maximum,countif(NumSources=1) single from e
union all select 'Articles',min(NumArticles),median(NumArticles),quantile_disc(NumArticles,.9),quantile_disc(NumArticles,.99),max(NumArticles),countif(NumArticles=1) from e
union all select 'Mentions',min(NumMentions),median(NumMentions),quantile_disc(NumMentions,.9),quantile_disc(NumMentions,.99),max(NumMentions),countif(NumMentions=1) from e""")
for i,expr in enumerate(['DATEADDED::date',"date_trunc('hour',DATEADDED)"]):
    name=['country_day','country_hour'][i]
    q(f"""copy (select {expr} as period_utc,coalesce(ActionGeo_CountryCode,'Unknown') country,
    count(*) events, count(AvgTone) tone_n,round(avg(AvgTone),4) tone,round(quantile_cont(AvgTone,.25),4) q25,
    round(median(AvgTone),4) median_tone,round(quantile_cont(AvgTone,.75),4) q75
    from e group by 1,2 order by 1,2) to '{out}/{name}.csv' (header)""")
assert len(hours)==720 and len(day)==30
for data in [day,hours,clock,countries,root,quad]: assert sum(x['events'] for x in data)==total['events']
q("""create temp view ref as select * from 'data/history_202612162115/gold/hourly/*/*.parquet' where hour_utc >= '2026-11-09' and hour_utc < '2026-12-09'""")
assert q(f"""select count(*) from (select * from read_csv_auto('{out}/country_hour.csv')) full join ref on period_utc=hour_utc and country=country_label where events is distinct from recorded_events""").fetchall()[0][0]==0
periods={s:statistics.mean(x['events'] for x in day if (x['weekday'] in ['Saturday','Sunday'])==(s=='weekend')) for s in ['weekend','weekday']}
summary=dict(total=total,weekday_means=periods,peak_hour=max(hours,key=lambda x:x['events']),lowest_hour=min(hours,key=lambda x:x['events']))
(out/'eda.json').write_text(json.dumps(summary,indent=2,default=str))
print('PASS all totals and country-hour reconciliation')
