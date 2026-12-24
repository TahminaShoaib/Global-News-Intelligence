"""Local GDELT live and replay explorer. Only Gold and operational receipts are read."""
from pathlib import Path
from datetime import datetime, timezone
from html import escape
import hashlib,json,math
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

ROOT=Path(__file__).resolve().parents[1]
STATE=ROOT/'checkpoints'
st.set_page_config(page_title='Global News Intelligence',layout='wide',page_icon='🌐')
st.html("""<style>
.block-container{padding-top:2.9rem;max-width:1480px}
.mast{font-size:12px;letter-spacing:.16em;font-weight:750;color:#169688}
.headline{font-size:clamp(24px,3.3vw,39px);font-weight:720;letter-spacing:-.045em;line-height:1.15;margin:5px 0 12px}
[data-testid="stMetric"]{border:1px solid #8fa5ad50;padding:12px 16px;border-radius:12px}
[data-testid="stMetricValue"]{font-variant-numeric:tabular-nums;font-weight:620}
.atlas path:hover{stroke:#092c46;stroke-width:1.5;fill:#ffb04d}
.atlas{background:#edf4f7;border-radius:12px;display:block;width:100%}
</style>""")
TEAL='#087f79'
AMBER='#e59839'
BLUE='#5379ba'
ROOTS=['Make public statement','Appeal','Express intent to cooperate','Consult','Diplomatic cooperation',
       'Material cooperation','Provide aid','Yield','Investigate','Demand','Disapprove','Reject','Threaten',
       'Protest','Exhibit military posture','Reduce relations','Coerce','Assault','Fight','Unconventional mass violence']

def read(path):
    try:return json.loads(path.read_text(encoding='utf8'))
    except (OSError,ValueError):return {}

def when(t):
    if not t:return 'Unavailable'
    return pd.to_datetime(t,utc=True).strftime('%d %b %Y · %H:%M')

def age(t):
    if not t:return float('inf')
    return (pd.Timestamp.now(tz='UTC')-pd.to_datetime(t,utc=True)).total_seconds()/60

@st.cache_data(max_entries=12)
def digest(path,stamp):
    return hashlib.sha256(path.read_bytes()).hexdigest()

def signature(p):
    return p.stat().st_mtime_ns,p.stat().st_size

@st.cache_data(max_entries=12)
def slice_day(path,stamp,day):
    lo=pd.Timestamp(day)
    return pd.read_parquet(path,filters=[('hour_utc','>=',lo),('hour_utc','<',lo+pd.Timedelta(days=1))])

def day_table(path,day):
    return slice_day(path,signature(path),day)

@st.cache_data(max_entries=4)
def calendar(path,stamp):
    return sorted(pd.read_parquet(path,columns=['hour_utc']).hour_utc.dt.strftime('%Y-%m-%d').unique(),reverse=True)

@st.cache_data
def reference():
    ref=pd.read_csv(ROOT/'config/fips_iso.csv',keep_default_na=False).set_index('fips')
    return ref.name.to_dict(),ref.iso3.to_dict()

names,iso=reference()
def label(c):
    return f'{names[c]} ({c})' if c in names and c!='Unknown' else ('Unknown location' if c=='Unknown' else f'Code {c}')

@st.cache_resource
def map_shapes():
    shapes=[]
    for f in read(ROOT/'dashboard/world.json'):
        prop=f['properties']
        geo=f['geometry']
        if prop['iso']=='ATA':continue
        groups=geo['coordinates'] if geo['type']=='MultiPolygon' else [geo['coordinates']]
        parts=[]
        for g in groups:
            for ring in g:
                points=[]
                for lon,lat in ring:
                    x=500+lon*2.73*(1-.17*(abs(lat)/90)**2)
                    y=239-lat*2.7
                    if not points or abs(x-points[-1][0])+abs(y-points[-1][1])>.35:
                        points.append((x,y))
                if len(points)>2:parts.append('M'+' '.join(f'{x:.1f},{y:.1f}' for x,y in points)+'Z')
        if parts:shapes.append((prop['iso'],prop['name'],''.join(parts)))
    return shapes

def geography(all_rows,selected):
    totals=all_rows.groupby('country').observed_events.sum()
    total=int(totals.sum())
    table=totals.rename('Events').reset_index()
    table['Location']=table.country.map(label)
    table['ISO']=table.country.map(iso).fillna('')
    table['Global share']=100*table.Events/max(1,total)
    regions=table.groupby('ISO').Events.sum().to_dict()
    left,right=st.columns([2.1,1])
    with left:
        choice=st.segmented_control('World map',['Events','Global share'],default='Events',required=True,key='map_metric')
        scale=['#dae5e9','#bce6df','#78cdbd','#37ae9d','#138379','#075761','#142f4b']
        edges=[0,10,100,500,2000,10000] if choice=='Events' else [0,.01,.1,.5,2,10]
        svg=['<svg class="atlas" viewBox="0 0 1000 412" role="img" aria-label="World reporting activity" xmlns="http://www.w3.org/2000/svg">']
        for code,name,path in map_shapes():
            n=regions.get(code,0)
            share=100*n/max(total,1)
            value=n if choice=='Events' else share
            color=scale[sum(value>k for k in edges)]
            stroke='#e98b18' if code==iso.get(selected) else 'white'
            width=2 if stroke!='white' else .45
            svg.append(f'<path d="{path}" fill="{color}" stroke="{stroke}" stroke-width="{width}" fill-rule="evenodd"><title>{escape(name)} · {n:,} events · {share:.3f}%</title></path>')
        svg.append('</svg>')
        st.html(''.join(svg))
        unit='%' if choice!='Events' else ''
        st.html('<div style="display:flex;gap:14px;flex-wrap:wrap;font-size:12px">'+''.join(f'<span><b style="color:{color}">■</b> {v}</span>' for color,v in zip(scale,['0 / no shape data']+[f'&gt;{k}{unit}' for k in edges]))+'</div>')
        st.caption('Hover for counts and shares. World totals stay fixed when a country is selected. Boundaries © Natural Earth · FIPS crosswalk adapted from GeoNames (CC BY 4.0).')
    with right:
        st.markdown('#### Reporting volume')
        ranking=table.loc[table.Events.gt(0)&table.country.ne('Unknown')].sort_values('Events',ascending=False)
        st.dataframe(ranking[['Location','Events','Global share']].round(3).rename(columns={'Global share':'Share %'}),hide_index=True,width='stretch',height=338)
        mapped={s[0] for s in map_shapes()}
        no_shape=ranking.loc[~ranking.ISO.isin(mapped),'Events'].sum()
        st.caption(f'{no_shape:,} events without a matching polygon · {totals.get("Unknown",0):,} unknown locations. West Bank and Gaza share a map polygon.')

def trend(rows):
    by=rows.groupby('hour_utc')
    hourly=by.observed_events.sum()
    status=by.hour_status.first()
    base=by.rolling_median.sum(min_count=1)
    fig=go.Figure()
    for kind,color in [('final',TEAL),('provisional',AMBER),('gap','#b96972')]:
        sub=hourly[status.eq(kind)]
        if len(sub):fig.add_bar(x=sub.index,y=sub,name=kind.title(),marker_color=color)
    if base.notna().any():fig.add_scatter(x=base.index,y=base,name='Prior median' if rows.country.nunique()==1 else 'Sum of country medians',mode='lines',line=dict(color=BLUE,width=2.3))
    fig.update_layout(height=285,barmode='overlay',hovermode='x unified',margin=dict(t=15,b=12,l=5,r=8),legend=dict(orientation='h',y=-.22),xaxis_tickformat='%H:%M',yaxis_rangemode='tozero')
    st.plotly_chart(fig,width='stretch')
    st.caption('UTC reporting hour · Amber hours are provisional. Gaps show only received records. Baselines use up to 28 prior observations at the same hour.')

def bars(keys,values,color):
    f=go.Figure(go.Bar(y=keys,x=values,orientation='h',marker_color=color,text=values,texttemplate='%{text:,}',textposition='auto'))
    f.update_layout(height=255,margin=dict(t=10,l=5,r=12,b=10),yaxis_autorange='reversed')
    st.plotly_chart(f,width='stretch')

def media(rows,detail):
    if detail is None:return st.warning('Media summaries are still updating.')
    n=rows.events_with_tone.sum()
    left,right=st.columns(2)
    with left:
        st.markdown('#### Media tone')
        tone=detail[['very_negative','negative','neutral','positive','very_positive']].sum().tolist()
        bars(['Below −5','−5 to <−1','−1 to 1','>1 to 5','Above 5'],tone,['#b95f57','#e4a060','#a1b1be','#61bcb0',TEAL])
        st.caption(f'Mean tone {rows.tone_sum.sum()/n:.2f} across {n:,} events. Tone describes reporting, not public opinion.' if n else 'No tone values.')
    with right:
        st.markdown('#### Event composition')
        q=[rows[f'quad{i}_events'].sum() for i in range(1,5)]
        bars(['Verbal cooperation','Material cooperation','Verbal conflict','Material conflict'],q,[TEAL,'#64b9ae',AMBER,'#b95f57'])
        st.caption(f'Conflict share {sum(q[2:])/sum(q):.1%} of {sum(q):,} classified events.' if sum(q) else 'No classified events.')
    st.markdown('#### CAMEO root categories')
    cats=detail.groupby('root_code').events.sum().sort_values(ascending=False).reset_index()
    cats['Category']=cats.root_code.map({str(i).zfill(2):s for i,s in enumerate(ROOTS,1)}).fillna('Other')
    st.dataframe(cats[['root_code','Category','events']],hide_index=True,width='stretch')

def explore(scores,detail):
    if scores is None or scores.empty:return st.info('No eligible scores for this selection. Live scoring needs finalized hours and sufficient prior history.')
    st.caption('Flags indicate unusual reporting activity. Synthetic test metrics do not establish real-world accuracy.')
    detector=st.selectbox('Detector',['Either detector','Robust Z','Isolation Forest','Both detectors'],key='detector')
    mask={'Either detector':scores.alert,'Robust Z':scores.robust_alert,'Isolation Forest':scores.isolation_alert,'Both detectors':scores.robust_alert & scores.isolation_alert}[detector]
    view=scores.loc[mask].copy()
    st.write(f'**{len(view):,} flagged** of {len(scores):,} eligible country-hours')
    if view.empty:return
    view['location']=view.country.map(label)
    if detail is not None:
        refs=detail.groupby(['hour_utc','country']).agg(first_export=('first_file','min'),last_export=('last_file','max'))
        view=view.join(refs,on=['hour_utc','country'])
    view=view.sort_values('isolation_score' if detector=='Isolation Forest' else 'robust_z',ascending=False)
    cols=['hour_utc','location','event_count','rolling_median','deviation','robust_alert','robust_z','isolation_alert','isolation_score','feature_deviations','period','model_version','robust_threshold','isolation_threshold','first_export','last_export']
    view=view[[c for c in cols if c in view]]
    st.dataframe(view,hide_index=True,width='stretch',height=390)
    st.caption('Feature deviations describe differences from the training distribution. Export IDs show the first and last contributing source files. Zero-event observations have no source row.')
    st.download_button('Download filtered alerts',view.to_csv(index=False).encode(),'gdelt_alerts.csv','text/csv')

def warnings(snap,feed,pub,spark,job):
    issues=[]
    if age(feed.get('checked_utc'))>10 or feed.get('state')!='current':issues.append('Collector check is overdue or the upstream feed has gaps.')
    if age(pub.get('checked_utc'))>10 or pub.get('state')!='current': issues.append('Kafka publication is delayed.')
    if not spark.get('active') or age(spark.get('checked'))>3:issues.append('Spark heartbeat is missing or stale.')
    if age(job.get('checked_utc'))>15 or job.get('state')!='ok':issues.append('Gold refresh needs attention.')
    if age(snap.get('latest_event_utc'))>30 or age(snap.get('published_utc'))>30:issues.append('Data is stale. No fresh Gold snapshot or source interval in 30 minutes.')
    if snap.get('unconfirmed'):issues.append(f"{len(snap['unconfirmed'])} intervals await reconciliation.")
    return issues

def health(mode,snap,feed,pub,spark,job,scoremeta):
    batch=read(STATE/'silver'/mode/'last_batch.json')
    progress=spark.get('progress') or {}
    lag=None
    sources=progress.get('sources',[])
    if sources:
        s=sources[0]
        topic='gdelt.events.raw' if mode=='live' else 'gdelt.events.replay'
        end=(s.get('endOffset') or {}).get(topic,{})
        head=(s.get('latestOffset') or {}).get(topic,{})
        if head and end.keys()==head.keys():lag=sum(max(0,head[k]-end[k]) for k in head)
    st.markdown('#### Processing health')
    cards=st.columns(4)
    cards[0].metric('Source intervals',f"{snap.get('intervals_received','—')} / {snap.get('expected_intervals','—')}")
    cards[1].metric('Kafka lag · last sample','—' if lag is None else f'{lag:,}')
    cards[2].metric('Spark rows/s · last trigger',f"{progress.get('processedRowsPerSecond',0):,.1f}" if progress else '—')
    cards[3].metric('Quarantined · last batch',batch.get('quarantine','—'))
    scoring=read(STATE/'scoring/status.json')
    stages=[('Spark Silver',spark.get('checked'),(spark.get('status') or {}).get('message','Unavailable')),
            ('Gold refresh',job.get('checked_utc'),job.get('state','Unavailable'))]
    if mode=='live':
        stages=[('Collector',feed.get('checked_utc'),feed.get('state')),('Kafka publisher',pub.get('checked_utc'),pub.get('state'))]+stages+[('Anomaly scoring',scoring.get('checked_utc'),scoring.get('state'))]
        st.caption(f"Collected {feed.get('live_rows','—')} live rows · Kafka acknowledged {pub.get('acknowledged_rows','—')} · {pub.get('pending','—')} files pending · {feed.get('missing','—')} missing")
    st.dataframe([{'Stage':a,'Last check UTC':when(b),'Reported status':c,'Minutes ago':round(age(b),1) if b else None} for a,b,c in stages],hide_index=True,width='stretch')
    st.caption(f"Batch {batch.get('batch','—')} · {batch.get('received','—')} input · {batch.get('silver','—')} accepted · {batch.get('duplicates','—')} duplicates · {batch.get('late','—')} late · Spark trigger {progress.get('batchDuration','—')} ms")
    if mode=='live':
        st.caption(f"Model {scoremeta.get('version','unavailable')} · latest finalized score {when(scoremeta.get('last_hour'))} UTC · {scoremeta.get('latest_flagged','—')} flagged locations")
    for item in ([feed,pub,job,scoring] if mode=='live' else [job]):
        if item.get('error') or item.get('errors'):st.error(str(item.get('error') or item.get('errors'))[-450:])
    if snap.get('unconfirmed'):st.write('Intervals awaiting confirmation',snap['unconfirmed'][:30])
    st.download_button('Download snapshot receipt',json.dumps(snap,indent=2),'snapshot.json','application/json')

@st.fragment(run_every=60)
def dashboard():
    st.html('<div class="mast">GDELT  /  EVENTS &nbsp; · &nbsp; UTC</div><div class="headline">Global News Intelligence</div>')
    a,b,c,d=st.columns([1.35,1.4,2.3,.8],vertical_alignment='bottom')
    mode=a.segmented_control('Source',['Live','Replay'],default='Live',key='source',required=True).lower()
    folder=ROOT/'data/streaming'/mode/'gold'
    snap=read(folder/'snapshot.json')
    path=folder/'country_hour.parquet'
    if not path.exists() or not snap:
        st.warning('Waiting for a Gold snapshot. The next check runs in one minute.')
        return
    sig=signature(path)
    dates=calendar(path,sig)
    day=b.selectbox('UTC date',['Latest',*dates],key='date_'+mode)
    if day=='Latest':day=dates[0]
    full=day_table(path,day)
    options=sorted(full.country.unique(),key=label)
    place=c.selectbox('Action location',['All locations',*options],format_func=lambda x:x if x=='All locations' else label(x),key='place_'+mode)
    d.button('Refresh',width='stretch')
    def filtered(frame):
        return frame if place=='All locations' else frame[frame.country.eq(place)]
    rows=filtered(full)
    feed=read(STATE/'gdelt_events/status.json')
    pub=read(STATE/'gdelt_events/publisher.json')
    spark=read(STATE/'silver'/f'{mode}.json')
    job=read(STATE/'gold/status.json')
    meta=read(folder/'anomaly_scores.json')
    scores=None
    sp=folder/'anomaly_scores.parquet'
    st.caption(f"{mode.upper()}  /  {day}   ·   Latest source {when(snap.get('latest_event_utc'))}   ·   Gold published {when(snap.get('published_utc'))}   ·   Checked {datetime.now(timezone.utc):%H:%M:%S} UTC   ·   Auto-refresh 60 s")
    if mode=='live':
        issues=warnings(snap,feed,pub,spark,job)
        if issues:st.warning(' '.join(issues))
        if sp.exists() and meta.get('gold_sha256')==digest(path,sig) and meta.get('output_sha256')==digest(sp,signature(sp)):
            scores=filtered(day_table(sp,day))
            if age(read(STATE/'scoring/status.json').get('checked_utc'))>10:st.warning('Scoring check is overdue. Showing the last matching scores.')
        else:st.info('Scores are awaiting a matching Gold snapshot. Previous alerts are hidden.')
    else:
        st.info('Replay is isolated from live traffic. Partial replay coverage is expected. The live model does not score replay data.')
    if signature(path)!=sig:
        st.info('The snapshot changed during loading. Refresh to read the new version.')
        return
    n=rows.observed_events.sum()
    flagged=int(scores.alert.sum()) if scores is not None and not scores.empty else None
    m=st.columns(5)
    for col,name,v in zip(m,['Events','Media mentions','Reporting locations','Unknown location','Flagged country-hours'],
        [n,rows.media_mentions.sum(),rows.loc[rows.observed_events.gt(0)&rows.country.ne('Unknown'),'country'].nunique(),
         rows.loc[rows.country.eq('Unknown'),'observed_events'].sum(),flagged]):
        col.metric(name,'—' if v is None else f'{v:,}')
    status=rows.drop_duplicates('hour_utc').hour_status.value_counts()
    st.caption(f"{status.get('final',0)} final hours · {status.get('provisional',0)} provisional · {status.get('gap',0)} with gaps · {int(scores.shape[0]) if scores is not None else 0:,} scored country-hours in selection")
    view=st.segmented_control('View',['Overview','Media & events','Anomaly explorer','Pipeline health'],default='Overview',key='view',required=True,label_visibility='collapsed')
    if view=='Overview':
        geography(full,place)
        st.markdown('#### Hourly reporting activity')
        trend(rows)
        st.download_button('Download selected Gold data',rows.to_csv(index=False).encode(),f'{mode}_{day}.csv','text/csv')
    elif view=='Pipeline health':health(mode,snap,feed,pub,spark,job,meta)
    else:
        detail=None
        if (folder/'media.parquet').exists():
            detail=filtered(day_table(folder/'media.parquet',day))
            if detail.events.sum()!=n:detail=None
        if view=='Media & events':media(rows,detail)
        else:explore(scores,detail)

dashboard()
