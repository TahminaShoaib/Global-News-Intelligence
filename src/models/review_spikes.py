"""Match alert examples to historical GDELT event rows and source URLs."""
from pathlib import Path
from urllib.parse import urlsplit
import duckdb,pandas as pd
out=Path('models/count_spikes_v2')
g=Path('data/streaming/live/gold')
a=pd.read_csv(out/'review_input.csv',parse_dates=['hour_utc'],keep_default_na=False).rename(columns={'country_code':'country'})
s=pd.read_parquet(g/'count_spikes.parquet')
v=pd.read_parquet(g/'anomaly_scores.parquet',columns=['hour_utc','country','alert','event_count','rolling_median','period'])
s=s.merge(v,on=['hour_utc','country'],validate='1:1')
b=s[s.period.eq('test') & s.spike_alert & ~s.alert].nlargest(6,'spike_score').copy()
b['flagged_by']='Spike only'
a=a.merge(s,on=['hour_utc','country','event_count'],validate='1:1')
assert len(a)==24
q=pd.concat([a,b],ignore_index=True)
db=duckdb.connect(config={'threads':1,'memory_limit':'180MB'})
db.register('review',q[['country','hour_utc']])
files=[str(p) for p in Path('data/history_202612162115/silver').glob('date=2026-12-0[3-8]/*.parquet')]
db.read_parquet(files,hive_partitioning=False).create_view('e')
d=db.sql("""select country,hour_utc,GLOBALEVENTID id,SOURCEURL url,EventRootCode root_code
from e join review on country=ActionGeo_CountryCode and hour_utc=date_trunc('hour',DATEADDED)""").df()
d['host']=d.url.fillna('').map(lambda u:urlsplit(u).hostname or '')
d.to_csv(out/'source_rows.csv',index=False)
result=[]
for i,r in q.iterrows():
    sub=d[d.country.eq(r.country)&d.hour_utc.eq(r.hour_utc)]
    assert sub.id.nunique()==len(sub)==r.event_count
    urls=sub.url.dropna().value_counts()
    hosts=sub.host[sub.host.ne('')].value_counts()
    top=list(urls.index[:1])
    if top:top+=list(sub[sub.host.ne(urlsplit(top[0]).hostname)].url.dropna().value_counts().index[:1])
    result.append(dict(hour_pkt=r.hour_utc+pd.Timedelta(hours=5),country=r.country,events=int(r.event_count),median=r.rolling_median,
        original=r.flagged_by,spike_score=round(r.spike_score,4),spike_alert=r.spike_alert,urls=len(urls),hosts=len(hosts),
        top_url_rows=int(urls.iloc[0]) if len(urls) else 0,source_1=top[0] if top else '',source_2=top[1] if len(top)>1 else ''))
    print(i,r.country,int(r.event_count),r.spike_alert,len(urls),len(hosts),result[-1]['top_url_rows'],' '.join(u[:115] for u in top))
pd.DataFrame(result).to_csv(out/'evidence.csv',index=False)
