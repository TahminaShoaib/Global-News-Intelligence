"""Local GDELT live and replay explorer. Reads Gold, evaluation artifacts and selected Silver source rows."""
from pathlib import Path
from zoneinfo import ZoneInfo
PKT=ZoneInfo('Asia/Karachi')
from html import escape
import hashlib,json,math
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

ROOT=Path(__file__).resolve().parents[1]
STATE=ROOT/'checkpoints'
import sys
if str(ROOT/'dashboard') not in sys.path:sys.path.insert(0,str(ROOT/'dashboard'))
import gni_visual as ui
st.set_page_config(page_title='Global News Intelligence',layout='wide',page_icon='🌐',initial_sidebar_state='auto')
VIEW=ui.navigation()
ui.title(VIEW)
TEAL='#087f79'
AMBER='#e59839'
BLUE='#5379ba'
ROOTS=['Make public statement','Appeal','Express intent to cooperate','Consult','Diplomatic cooperation',
       'Material cooperation','Provide aid','Yield','Investigate','Demand','Disapprove','Reject','Threaten',
       'Protest','Exhibit military posture','Reduce relations','Coerce','Assault','Fight','Unconventional mass violence']

def read(path):
    try:return json.loads(path.read_text(encoding='utf8'))
    except (OSError,ValueError):return {}

def local_hours(values):
    return pd.to_datetime(values,utc=True).dt.tz_convert(PKT).dt.tz_localize(None)

def local_table(frame):
    # Preserve UTC model inputs under explicit names. Only display hours are localized.
    names={k:'model_'+k+'_utc' for k in ('hour','weekday','hour_sin','hour_cos','weekday_sin','weekday_cos') if k in frame}
    view=frame.rename(columns=names).copy()
    view.insert(0,'hour_pkt',local_hours(view.pop('hour_utc')))
    return view

def when(t):
    if not t:return 'Unavailable'
    return pd.to_datetime(t,utc=True).tz_convert(PKT).strftime('%d %b %Y · %H:%M')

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
    lo=pd.Timestamp(day,tz=PKT).tz_convert('UTC').tz_localize(None)
    return pd.read_parquet(path,filters=[('hour_utc','>=',lo),('hour_utc','<',lo+pd.Timedelta(days=1))])

def day_table(path,day):
    return slice_day(path,signature(path),day)

@st.cache_data(max_entries=4)
def calendar(path,stamp):
    x=pd.read_parquet(path,columns=['hour_utc','observed_events'])
    return sorted(local_hours(x.loc[x.observed_events.gt(0),'hour_utc']).dt.strftime('%Y-%m-%d').unique(),reverse=True)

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

# Analyst views. Silver is read on demand for source verification only.
from urllib.parse import urlsplit
from io import BytesIO
import duckdb
import numpy as np

ALL='All locations'
def pick(frame,place):
    return frame if place==ALL else frame.loc[frame.country.eq(place)]

def day_bounds(day):
    lo=pd.Timestamp(day,tz=PKT).tz_convert('UTC').tz_localize(None)
    return lo,lo+pd.Timedelta(days=1)

def safe_host(url):
    try:
        parts=urlsplit(str(url))
        if parts.scheme in ('http','https') and parts.hostname and not parts.username and not parts.password:
            return parts.hostname.removeprefix('www.')
    except ValueError:pass
    return ''

@st.cache_data(max_entries=8,ttl=180)
def stories(mode,lo,hi,code,root_code,query,version,filters=None):
    folders=[ROOT/'data/streaming'/mode/'silver']
    if mode=='live':folders.insert(0,ROOT/'data/history_202612162115/silver')
    files=[p.as_posix() for folder in folders for date in pd.date_range(lo.normalize(),(hi-pd.Timedelta(seconds=1)).normalize())
           for p in (folder/('date='+date.strftime('%Y-%m-%d'))).glob('*.parquet')]
    if not files:return None
    clauses=['DATEADDED>=?', 'DATEADDED<?']
    args=[lo.to_pydatetime(),hi.to_pydatetime()]
    if filters:
        from overview_filters import conditions
        terms,values=conditions(filters)
        clauses.extend(terms)
        args.extend(values)
    if code!=ALL:
        clauses.append("coalesce(ActionGeo_CountryCode,'Unknown')=?")
        args.append(code)
    if root_code:
        clauses.append("EventRootCode=?")
        args.append(root_code)
    if query:
        clauses.append("contains(lower(concat_ws(' ',SOURCEURL,Actor1Name,Actor2Name,ActionGeo_FullName)),lower(?))")
        args.append(query)
    with duckdb.connect(config={'threads':1,'memory_limit':'150MB','preserve_insertion_order':False}) as db:
        db.read_parquet(files,hive_partitioning=False,union_by_name=True).create_view('silver')
        db.execute("""create temp table matched as select SOURCEURL url, DATEADDED ts,
            ActionGeo_CountryCode loc, EventRootCode category,Actor1Name actor1,Actor2Name actor2,
            ActionGeo_FullName area,AvgTone tone from silver where """+' and '.join(clauses),args)
        n=db.execute('select count(*) from matched').fetchall()[0][0]
        # Aggregate before limiting the visible list. One row per distinct source URL.
        counts=db.execute("""select url,count(*) as n from matched where url is not null group by url""").fetchall()
        from collections import Counter
        hosts=Counter()
        valid=0
        peak=0
        for u,num in counts:
            domain=safe_host(u)
            if domain:
                hosts[domain]+=1
                valid+=1
                peak=max(num,peak)
        data=db.execute("""with ranked as (
          select *,count(*) over(partition by url) as records,
              row_number() over(partition by url order by ts desc,loc,category,actor1,actor2,area,tone) as rn
          from matched where regexp_matches(url,'^https?://','i'))
          select * exclude(rn) from ranked where rn=1 order by ts desc,records desc,url limit 200""").df()
    data['Publisher']=data.url.map(safe_host)
    data=data[data.Publisher.ne('')].copy()
    data['Reported PKT']=local_hours(data.ts)
    data['Location']=data['loc'].fillna('Unknown').map(label)
    data['Category']=data.category.map({str(i).zfill(2):k for i,k in enumerate(ROOTS,1)}).fillna('Other')
    data=data.rename(columns={'records':'Rows','actor1':'Actor 1','actor2':'Actor 2','tone':'Tone','area':'Area','url':'Article'})
    return n,valid,len(hosts),peak,hosts.most_common(10),data[['Reported PKT','Publisher','Article','Rows','Location','Category','Area','Actor 1','Actor 2','Tone']]

def evidence(mode,lo,hi,place,snap,expected=None,root_code=None,query=''):
    # Do not mix a new Silver interval into an older published day.
    if snap.get('latest_event_utc'):
        hi=min(hi,pd.Timestamp(snap['latest_event_utc'])+pd.Timedelta(seconds=1))
    if hi<=lo:return st.info('This hour has not been published yet.')
    try:result=stories(mode,lo,hi,place,root_code,query,snap['version'],snap.get('selection'))
    except (duckdb.Error,OSError):
        st.warning('Source files are unavailable. Try a smaller selection or refresh after the next publication.')
        return
    if result is None:
        st.info('No archived source files for this period.')
        return
    n,urls,hosts,peak,top,data=result
    if expected is not None and n!=expected:
        st.warning('Event files and the published totals differ. Source evidence will appear after reconciliation.')
        return
    if not n:
        st.info('No matching event rows. A drop to zero can trigger an alert without producing source links.')
        return
    st.markdown(f'**{n:,} event rows**  ·  {urls:,} distinct URLs  ·  {hosts:,} hosts  ·  {peak/n:.0%} from the most frequent URL')
    if peak/n>=.5 and n>=5:st.warning('One article accounts for at least half the event rows. Check independent coverage before interpreting this spike.')
    if data.empty:return st.info('No usable web links in this selection.')
    st.dataframe(data,hide_index=True,width='stretch',height=min(405,40+36*len(data)),column_config={
        'Article':st.column_config.LinkColumn('Source',display_text='Open article'),
        'Reported PKT':st.column_config.DatetimeColumn(format='DD MMM HH:mm'),
        'Tone':st.column_config.NumberColumn(format='%.2f')})
    st.caption('Up to 200 recent URLs. Each shows one representative event from its latest interval. Links lead to external publishers. Article titles are not supplied by this feed.')
    with st.expander('Publisher breakdown and export'):
        st.dataframe(pd.DataFrame(top,columns=['Source host','Distinct URLs']),hide_index=True,width='stretch')
        export=data.copy()
        for col in export.select_dtypes(include=['object','string']):
            export[col]=export[col].astype('string').str.replace(r'^(?=\s*[=+@-])',"'",regex=True)
        st.download_button('Download displayed sources',export.to_csv(index=False).encode('utf-8-sig'),'sources_pkt.csv','text/csv')

def news(mode,day,place,snap,rows):
    st.markdown('#### Source articles')
    st.caption('Search reporting by host, URL, actor or place. Dates use Islamabad reporting time.')
    a,b,c=st.columns([2,1.5,1])
    query=a.text_input('Search sources',max_chars=100).strip()
    category=b.selectbox('Event category',['All categories',*ROOTS])
    if snap.get('selection'):
        hours=sorted(rows.hour_utc.unique())
        hour=c.selectbox('Reporting hour',[None,*hours],format_func=lambda x:'Entire range' if x is None else (pd.Timestamp(x)+pd.Timedelta(hours=5)).strftime('%d %b %H:00'),index=0)
        lo,hi=snap['selection'][:2]
        lo,hi=lo.floor('h'),hi+pd.Timedelta(seconds=1)
        if hour is not None:
            lo=pd.Timestamp(hour)
            hi=lo+pd.Timedelta(hours=1)
    else:
        hour=c.selectbox('Reporting hour',['Full day',*sorted(local_hours(rows.hour_utc).dt.strftime('%H:00').unique())])
        lo,hi=day_bounds(day)
        if hour!='Full day':
            lo+=pd.Timedelta(hours=int(hour[:2]))
            hi=lo+pd.Timedelta(hours=1)
    key=None if category=='All categories' else f'{ROOTS.index(category)+1:02d}'
    expected=None if query or key else int(rows.loc[rows.hour_utc.between(lo,hi,inclusive='left'),'observed_events'].sum())
    evidence(mode,lo,hi,place,snap,expected,key,query)

@st.cache_data(max_entries=2)
def daily_index(path,stamp):
    cols=['hour_utc','hour_status','country','observed_events','media_mentions','tone_sum','events_with_tone','quad1_events','quad2_events','quad3_events','quad4_events']
    x=pd.read_parquet(path,columns=cols)
    x['day']=local_hours(x.hour_utc).dt.normalize()
    x['conflicts']=x.quad3_events+x.quad4_events
    x['classified']=x.conflicts+x.quad1_events+x.quad2_events
    x['final']=x.hour_status.eq('final').astype(int)
    return x.groupby(['day','country'],as_index=False)[['observed_events','media_mentions','tone_sum','events_with_tone','conflicts','classified','final']].sum()

def history(path,stamp,day,dates,place,options,selected=None):
    st.markdown('#### Compare reporting over time')
    start=pd.Timestamp(dates[-1]).date()
    end=pd.Timestamp(day).date()
    a,b=st.columns([1,1.6])
    if selected is not None:
        period=(selected.pkt.min().date(),selected.pkt.max().date())
        a.caption('Date range follows Time period (PKT).')
        if place!=ALL:options=[place]
    else:period=a.date_input('Date range · PKT',(max(start,end-pd.Timedelta(days=6)),end),min_value=start,max_value=pd.Timestamp(dates[0]).date(),key='range_'+path.parent.parent.name+day,format='DD/MM/YYYY')
    if len(period)!=2:return st.info('Select an end date.')
    choices=options if selected is not None and place!=ALL else [ALL,*options]
    chosen=b.multiselect('Compare up to five locations',choices,default=list(dict.fromkeys([place,*[k for k in ['PK','IN'] if k in options]])),max_selections=5,format_func=lambda k:label(k) if k!=ALL else ('All matches' if selected is not None else 'World'))
    if not chosen:return st.info('Select at least one location.')
    if selected is None:x=daily_index(path,stamp)
    else:
        x=selected.assign(day=selected.pkt.dt.normalize(),final=selected.hour_status.eq('final').astype(int))
        x=x.groupby(['day','country'],as_index=False).sum(numeric_only=True)

    x=x[x.day.between(*map(pd.Timestamp,period))]
    blocks=[]
    for code in chosen:
        z=pick(x,code)
        y=z.groupby('day').sum(numeric_only=True)
        y['Final hours']=z.groupby('day').final.min()
        y['Location']=('All matches' if selected is not None else 'World') if code==ALL else label(code)
        y['Mean tone']=y.tone_sum/y.events_with_tone.replace(0,np.nan)
        y['Conflict %']=100*y.conflicts/y.classified.replace(0,np.nan)
        blocks.append(y.reset_index())
    out=pd.concat(blocks,ignore_index=True).rename(columns={'day':'Date PKT','observed_events':'Events','media_mentions':'Mentions'})
    fields=['Events','Mentions','Mean tone','Conflict %']
    out=out[['Date PKT','Location',*fields,'Final hours']]
    include=st.checkbox('Include partial days',value=selected is not None)
    if not include:out=out[out['Final hours']==24]
    if out.empty:return st.info('No complete days in this range. Include partial days to see available observations.')
    metric=st.segmented_control('Trend metric',fields,default='Events',required=True)
    fig=go.Figure()
    for name,block in out.groupby('Location',sort=False):
        fig.add_scatter(x=block['Date PKT'],y=block[metric],name=name,mode='lines+markers',customdata=block['Final hours'],hovertemplate='%{y:,.2f} · %{customdata} final hours')
    fig.update_layout(height=330,hovermode='closest',clickmode='event+select',margin=dict(l=5,t=15,b=8,r=5),legend=dict(orientation='h'),yaxis_title=metric)
    event=ui.chart(fig,'reporting_trends',selection=True,key='trends_'+metric+str(period)+str(chosen))
    if event and event.selection.points:
        point=event.selection.points[-1]
        selected_day=pd.Timestamp(point['x']).normalize()
        detail=out[out['Date PKT']==selected_day]
        st.markdown(f'**{selected_day:%d %b %Y} · selected day**')
        st.dataframe(detail,hide_index=True,width='stretch')
    else:st.caption('Select a point to compare all chosen locations on that day. Use the camera icon for a 3000 × 1700 PNG.')
    st.caption('Mean tone is weighted by the number of events with tone. Conflict share uses classified events. Partial days can understate volume.')
    st.dataframe(out.round({'Mean tone':3,'Conflict %':3}),hide_index=True,width='stretch',height=260)
    st.download_button('Download trends',out.to_csv(index=False).encode(),'trends_pkt.csv','text/csv')

def comparisons(path,stamp,day,place,rows):
    today=pick(rows,place)
    current=today[today.hour_status.eq('final')].groupby('hour_utc').observed_events.sum()
    if current.empty:return
    vals=[]
    for lag,title in [(1,'prior day'),(7,'prior week')]:
        frame=pick(slice_day(path,stamp,str((pd.Timestamp(day)-pd.Timedelta(days=lag)).date())),place)
        ref=frame[frame.hour_status.eq('final')].groupby('hour_utc').observed_events.sum()
        ref.index+=pd.Timedelta(days=lag)
        old=ref.reindex(current.index)
        if old.isna().any():continue
        prior=int(old.sum())
        delta=f'{current.sum()/prior-1:+.1%}' if prior else 'zero prior events'
        vals.append(f'{delta} vs {title} ({prior:,})')
    if vals:
        st.markdown(f"**{int(current.sum()):,} events in {len(current)} finalized hours**  ·  "+'  ·  '.join(vals))
        st.caption('Comparisons use the same finalized Islamabad hours. Totals above include provisional data.')

def performance():
    st.markdown('#### Model evaluation')
    path=ROOT/'models/count_spikes_v2/comparison.csv'
    if not path.exists():return st.info('Evaluation file unavailable.')
    df=pd.read_csv(path)
    names={'test':'3–8 Dec','later':'9–15 Dec','validation':'27 Nov – 2 Dec · tuning','stress':'9–15 Dec · randomized increases'}
    split=st.selectbox('2026 evaluation period · original UTC boundaries',list(names),format_func=names.get)
    q=df[df.split.eq(split)].copy()
    q['Model']=q.model.map({'robust_z':'Robust Z','isolation_score':'Isolation Forest','logistic':'Logistic regression','boosting':'Gradient boosting'})
    fig=go.Figure()
    for k,color in zip(['precision','recall','f1'],[TEAL,AMBER,BLUE]):
        fig.add_bar(x=q.Model,y=q[k],name=k.title(),marker_color=color,text=q[k].map('{:.1%}'.format),textposition='outside')
    fig.update_layout(height=325,yaxis=dict(range=[0,1.1],tickformat='.0%'),legend=dict(orientation='h'),margin=dict(t=10,l=5,r=5,b=10))
    ui.chart(fig,'model_evaluation')
    st.caption('Paired simulations compare original country-hours with injected increases. Precision here cannot establish real incident accuracy. Logistic regression won on validation. Gradient boosting is an offline comparison.')
    q['tn']=q.tp+q.fn-q.fp
    st.dataframe(q[['Model','tp','fn','fp','tn','ap','original_rate']].rename(columns={'tp':'Detected','fn':'Missed','fp':'Originals flagged','tn':'Originals unflagged','ap':'Avg precision','original_rate':'All original rows flagged (%)'}).assign(**{'All original rows flagged (%)':100*q.original_rate}).round(3),hide_index=True,width='stretch')
    st.caption('Confusion counts use matched pairs. The last column uses every eligible original country-hour in the period.')
    st.download_button('Download all model results',path.read_bytes(),'model_comparison.csv','text/csv')

@st.cache_resource
def world_picker():
    return st.components.v2.component('gdelt_region',html='<div id="map"></div>',
        css="""svg{display:block;width:100%;background:#edf4f7;border-radius:12px}
        path[data-country]{cursor:pointer}path[data-country]:hover,path:focus{stroke:#142f4b;stroke-width:1.4;fill:#ffb04d}""",
        js="""export default function(component) {
          const {parentElement,data,setTriggerValue}=component;
          const host=parentElement.querySelector('#map');
          host.innerHTML=data;
          const choose=e=>{const code=e.target.getAttribute('data-country');if(code)setTriggerValue('pick',code)};
          host.onclick=choose;
          host.onkeydown=e=>{if(e.key==='Enter'||e.key===' '){e.preventDefault();choose(e)}};
        }""")

def overview_summary(rows,place,scores):
    final=rows[rows.hour_status.eq('final')]
    if final.empty:return
    hourly=final.groupby('hour_utc').observed_events.sum()
    top=hourly.idxmax()+pd.Timedelta(hours=5)
    scope='Worldwide' if place==ALL else label(place)
    note=f'{scope} · Peak finalized hour {top:%H:%M} PKT with {int(hourly.max()):,} events.'
    if place==ALL:
        ranks=final.loc[final.country.ne('Unknown')].groupby('country').observed_events.sum()
        if len(ranks) and ranks.sum():note+=f' {label(ranks.idxmax())} led with {int(ranks.max()):,} events.'
    if scores is not None and not scores.empty:
        note+=f' Latest scored hour {(scores.hour_utc.max()+pd.Timedelta(hours=5)):%H:%M} PKT.'
    st.html('<div style="border-left:4px solid #169688;background:rgba(22,150,136,.07);border-radius:0 8px 8px 0;padding:12px 16px;font-size:15px">'+escape(note)+'</div>')

def spotlight(scores):
    if scores is None or scores.empty or 'spike_alert' not in scores:return
    hits=scores[scores.spike_alert].nlargest(5,'spike_score').copy()
    if hits.empty:return
    st.markdown('#### Strongest reporting spikes')
    hits['Location']=hits.country.map(label)
    hits['Hour PKT']=local_hours(hits.hour_utc).dt.strftime('%H:%M')
    hits['Other detectors']=np.select([hits.robust_alert & hits.isolation_alert,hits.robust_alert,hits.isolation_alert],['Both','Robust Z','Isolation Forest'],default='None')
    st.dataframe(hits[['Location','Hour PKT','event_count','rolling_median','spike_score','Other detectors']].rename(columns={'event_count':'Events','rolling_median':'Prior median','spike_score':'Spike score'}).round(3),hide_index=True,width='stretch')
    st.caption('Ranked by similarity to simulated count increases. Open Anomaly explorer to inspect contributing articles.')

def explain(view,mode,snap):
    st.markdown('#### Investigate a flag')
    ordered=view.reset_index(drop=True)
    labels=[f'{loc} · {hour:%d %b %H:%M} PKT · {int(n):,} events' for loc,hour,n in zip(ordered.location,local_hours(ordered.hour_utc),ordered.event_count)]
    item=st.selectbox('Country and reporting hour',labels)
    r=ordered.iloc[labels.index(item)]
    st.markdown(f"**{int(r.event_count):,} recorded events** against a same-hour median of **{r.rolling_median:,.1f}** ({r.deviation:+,.1f}).")
    checks=[('Robust Z',r.robust_z,r.robust_threshold,r.robust_alert),('Isolation Forest',r.isolation_score,r.isolation_threshold,r.isolation_alert)]
    if 'spike_alert' in r:checks.append(('Logistic spikes',r.spike_score,r.spike_threshold,r.spike_alert))
    for col,(name,value,threshold,hit) in zip(st.columns(len(checks)),checks):
        col.metric(name,f'{value:.3f}')
        col.caption(('Flagged' if hit else 'Below rule')+f' · cutoff {threshold:.3f}')
    st.caption('Robust Z also requires at least three additional events. Each model uses a different score scale.')
    if r.feature_deviations:st.caption('Largest baseline feature departures from training · '+r.feature_deviations)
    if st.toggle('Show supporting articles',key='evidence_toggle'):
        evidence(mode,r.hour_utc,r.hour_utc+pd.Timedelta(hours=1),r.country,snap,int(r.get("matching_events",r.event_count)))

def briefing(day,place,rows,scores,mode,snap):
    from reportlab.pdfgen.canvas import Canvas
    from reportlab.lib.pagesizes import A4
    out=BytesIO()
    c=Canvas(out,pagesize=A4)
    c.setTitle('Reporting activity | '+day)
    def textline(x,y,t,size=10,bold=False,color='#17344A'):
        c.setFillColor(color)
        c.setFont('Helvetica-Bold' if bold else 'Helvetica',size)
        c.drawString(x,y,str(t).encode('cp1252','replace').decode('cp1252'))
    textline(40,793,'GLOBAL NEWS INTELLIGENCE    /    '+mode.upper(),11,True,'#087f79')
    textline(40,752,'Reporting activity',26,True)
    area='World' if place==ALL else label(place)
    textline(40,724,('Filtered selection' if snap.get('selection') else day)+'    |    Islamabad time (PKT)    |    '+area,13)
    h=rows.groupby('hour_utc').agg(n=('observed_events','sum'),state=('hour_status','first'))
    textline(40,695,f"{int(rows.observed_events.sum()):,} events     /     {int(rows.media_mentions.sum()):,} mentions     /     {(h.state=='final').sum()} finalized hours",12,True)
    if snap.get('selection'):
        for i,line in enumerate(snap['description']):textline(40,663-18*i,line,10)
        textline(40,550,'Hourly matching counts are available in the accompanying CSV.',11)
        textline(40,523,'Model scores below describe entire country-hours with matching events.',10)
        h=h.iloc[:0]
    else:textline(40,661,'Events per hour',14,True)
    peak=max(1,int(h.n.max())) if len(h) else 1
    for at,r in h.iterrows():
        k=(at.hour+5)%24
        c.setFillColor({'final':TEAL,'provisional':AMBER,'gap':'#b96972'}.get(r.state,TEAL))
        c.rect(41+21*k,523,17,111*r.n/peak,fill=1,stroke=0)
        textline(44+21*k,510,f'{k:02}',8)
    if len(h):textline(40,488,f'Peak {int(h.n.max()):,} events    /    Teal = final    /    Amber = provisional    /    Red = gap',9)
    textline(40,448,'Largest modelled count spikes',14,True)
    if scores is not None and 'spike_alert' in scores and not scores.empty:
        hit=scores[scores.spike_alert].nlargest(8,'spike_score')
        textline(40,425,f'{len(scores):,} eligible country-hours   /   {int(scores.spike_alert.sum()):,} spike flags   /   {int(scores.alert.sum()):,} baseline flags')
        for x,title in zip([40,275,340,411,490],['Location','PKT','Events','Median','Score']):textline(x,398,title,10,True,TEAL)
        for i,r in enumerate(hit.itertuples()):
            for x,v in zip([40,275,340,411,490],[label(r.country)[:38],(r.hour_utc+pd.Timedelta(hours=5)).strftime('%d %b %H:%M'),int(r.event_count),r.rolling_median,f'{r.spike_score:.3f}']):
                textline(x,376-20*i,v)
    else:textline(40,418,'No matching spike scores available for this selection.')
    textline(40,173,'Interpretation',12,True)
    textline(40,150,'Event rows may share one article. Flags identify unusual reporting and require source review.')
    textline(40,133,'Counts include received provisional data. Models score eligible finalized hours only.')
    textline(40,98,'GDELT Events   /   Published '+when(snap.get('published_utc'))+' PKT    /    '+str(snap.get('version',''))[:12],9)
    textline(40,77,'Created '+pd.Timestamp.now(tz=PKT).strftime('%d %b %Y %H:%M PKT'),9)
    c.save()
    return out.getvalue()

def reports(day,place,rows,scores,mode,snap):
    st.markdown('#### Research downloads')
    if snap.get('selection'):st.caption(' · '.join(snap['description']))
    if not snap.get('selection'):st.caption('The PDF summarizes the selected day and location. Use Historical trends for multi-day CSV exports.')
    st.download_button('Research brief · PDF' if snap.get('selection') else 'Daily research brief · PDF',briefing(day,place,rows,scores,mode,snap),f'GDELT_{mode}_{day}_PKT.pdf','application/pdf',type='primary')
    st.download_button('Hourly data · CSV',local_table(rows).to_csv(index=False).encode(),'hourly_pkt.csv','text/csv')
    if scores is not None and len(scores):st.download_button('All selected model scores · CSV',local_table(scores).to_csv(index=False).encode(),'scores_pkt.csv','text/csv')
    st.markdown('#### Data and methods')
    st.write('GDELT event rows are grouped by reporting hour and action location. Multiple records may describe one article. The country of the publisher can differ from the action location.')
    st.write('Robust Z detects count increases relative to earlier same-hour observations. Isolation Forest identifies unusual feature combinations including declines. Logistic regression targets count increases with rolling volume and share features.')
    st.caption('Original timestamps and training boundaries remain in UTC. Toggle dark mode in the sidebar. Present expands this view. Escape returns to the dashboard. Use the chart camera to export high-resolution PNG files.')

def geography(all_rows,selected,mode):
    totals=all_rows.groupby('country').observed_events.sum()
    total=int(totals.sum())
    table=totals.rename('Events').reset_index()
    table['Location']=table.country.map(label)
    table['ISO']=table.country.map(iso).fillna('')
    table['Global share']=100*table.Events/max(1,total)
    regions=table.groupby('ISO').Events.sum().to_dict()
    left,right=st.columns([1.8,1])
    with left.container(key='mapcard'):
        st.markdown('#### World coverage')
        choice=st.segmented_control('World map',['Events','Global share'],default='Events',required=True,key='map_metric')
        scale=['#dae5e9','#bce6df','#78cdbd','#37ae9d','#138379','#075761','#142f4b']
        if ui.dark():scale=['#28435a','#23596b','#227881','#209a9b','#39bba9','#62dcc1','#a6f5d9']
        edges=[0,10,100,500,2000,10000] if choice=='Events' else [0,.01,.1,.5,2,10]
        svg=['<svg class="atlas" viewBox="0 0 1000 412" role="img" aria-label="World reporting activity" xmlns="http://www.w3.org/2000/svg">']
        if ui.dark():svg[0]=svg[0].replace('<svg ','<svg style="background:#102132" ')
        lookup=table[table.ISO.ne('')].groupby('ISO').country.agg(list).to_dict()
        for code,name,path in map_shapes():
            matches=lookup.get(code,[])
            attrs=f'data-country="{escape(matches[0])}" tabindex="0" role="button" aria-label="{escape(name)}"' if len(matches)==1 else ''
            n=regions.get(code,0)
            share=100*n/max(total,1)
            value=n if choice=='Events' else share
            color=scale[sum(value>k for k in edges)]
            stroke='#e98b18' if code==iso.get(selected) else ('#102132' if ui.dark() else 'white')
            width=2 if stroke=='#e98b18' else .45
            svg.append(f'<path {attrs} d="{path}" fill="{color}" stroke="{stroke}" stroke-width="{width}" fill-rule="evenodd"><title>{escape(name)} · {n:,} events · {share:.3f}%</title></path>')
        svg.append('</svg>')
        hit=world_picker()(data=''.join(svg),key='world_'+mode,on_pick_change=lambda:None)
        if hit.pick and hit.pick in totals.index and hit.pick!=selected:
            st.session_state['jump_'+mode]=hit.pick
            st.rerun()
        unit='%' if choice!='Events' else ''
        st.html('<div style="display:flex;gap:14px;flex-wrap:wrap;font-size:12px">'+''.join(f'<span><b style="color:{color}">■</b> {v}</span>' for color,v in zip(scale,['0 / no shape data']+[f'&gt;{k}{unit}' for k in edges]))+'</div>')
        st.caption('Click a country to filter the dashboard. Use Action location for shared polygons. World totals stay fixed when a country is selected. Boundaries © Natural Earth · FIPS crosswalk adapted from GeoNames (CC BY 4.0).')
    with right.container(key='rankcard'):
        st.markdown('#### Reporting volume')
        ranking=table.loc[table.Events.gt(0)&table.country.ne('Unknown')].sort_values('Events',ascending=False)
        st.dataframe(ranking[['Location','Events','Global share']].round(3).rename(columns={'Global share':'Share %'}),hide_index=True,width='stretch',height=322)
        mapped={s[0] for s in map_shapes()}
        no_shape=ranking.loc[~ranking.ISO.isin(mapped),'Events'].sum()
        st.caption(f'{no_shape:,} events without a matching polygon · {totals.get("Unknown",0):,} unknown locations. West Bank and Gaza share a map polygon.')

def trend(rows,mode,day,place,snap):
    by=rows.groupby(local_hours(rows.hour_utc))
    hourly=by.observed_events.sum()
    status=by.hour_status.first()
    base=by.rolling_median.sum(min_count=1)
    fig=go.Figure()
    for kind,color in [('final',TEAL),('provisional',AMBER),('gap','#b96972')]:
        sub=hourly[status.eq(kind)]
        if len(sub):fig.add_bar(x=sub.index,y=sub,name=kind.title(),marker_color=color)
    if base.notna().any():fig.add_scatter(x=base.index,y=base,name='Prior median' if rows.country.nunique()==1 else 'Sum of country medians',mode='lines',line=dict(color=BLUE,width=2.3))
    fig.update_layout(height=285,barmode='overlay',hovermode='closest',clickmode='event+select',margin=dict(t=15,b=12,l=5,r=8),legend=dict(orientation='h',y=-.22),xaxis_tickformat='%H:%M',yaxis_rangemode='tozero')
    chart_key='hourly_'+mode+'_'+day+'_'+place
    picker=chart_key+'_picker'
    hours={t.strftime('%H:%M'):t for t in hourly.index}
    def pick_hour():
        points=st.session_state[chart_key]['selection']['points']
        if points:
            label=pd.Timestamp(points[-1]['x']).strftime('%H:%M')
            if label in hours:
                st.session_state[picker]=label
    ui.chart(fig,'hourly_reporting',selection=pick_hour,key=chart_key)
    selected=st.selectbox('Inspect source articles by hour (PKT)',list(hours),index=None,
        placeholder='Select a chart point or choose an hour',key=picker)
    if selected in hours:
        local=hours[selected]
        lo=local-pd.Timedelta(hours=5)
        subset=rows[rows.hour_utc.eq(lo)]
        if len(subset):
            with st.container(border=True):
                total=int(subset.observed_events.sum())
                st.markdown(f'**{local:%d %b · %H:%M} PKT** &nbsp; · &nbsp; {total:,} events &nbsp; · &nbsp; {int(subset.media_mentions.sum()):,} mentions')
                if total:
                    evidence(mode,lo,lo+pd.Timedelta(hours=1),place,snap,total)
                else:st.caption('No recorded events in this hour.')
    else:st.caption('Select a bar or line point to see source articles. The camera icon saves a 3000 × 1700 PNG.')
    st.caption('Islamabad reporting hour (PKT) · Amber hours are provisional. Gaps show only received records. Baselines use up to 28 prior observations at the same hour.')

def bars(keys,values,color):
    f=go.Figure(go.Bar(y=keys,x=values,orientation='h',marker_color=color,text=values,texttemplate='%{text:,}',textposition='auto'))
    f.update_layout(height=255,margin=dict(t=10,l=5,r=12,b=10),yaxis_autorange='reversed')
    ui.chart(f,'media_'+str(len(keys)))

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

def explore(scores,detail,mode,snap):
    if scores is None or scores.empty:return st.info('No eligible scores for this selection. Live scoring needs finalized hours and sufficient prior history.')
    st.caption('Flags indicate unusual reporting activity. Synthetic test metrics do not establish real-world accuracy.')
    masks={'Either baseline':scores.alert,'Robust Z':scores.robust_alert,'Isolation Forest':scores.isolation_alert,'Both baselines':scores.robust_alert & scores.isolation_alert}
    if 'spike_alert' in scores:
        masks['Count spikes · logistic']=scores.spike_alert
        masks['New spikes only']=scores.spike_alert & ~scores.alert
        st.caption('Logistic regression detects reporting volume spikes. Its score measures similarity to simulated increases. Several event rows can come from one article.')
    else:st.info('Count spike comparison awaits a matching Gold snapshot.')
    detector=st.selectbox('Detector',list(masks),key='detector')
    mask=masks[detector]
    view=scores.loc[mask].copy()
    st.write(f'**{len(view):,} flagged** of {len(scores):,} eligible country-hours')
    if view.empty:return
    view['location']=view.country.map(label)
    if detail is not None:
        refs=detail.groupby(['hour_utc','country']).agg(first_export=('first_file','min'),last_export=('last_file','max'))
        view=view.join(refs,on=['hour_utc','country'])
    sort_key={'Isolation Forest':'isolation_score','Count spikes · logistic':'spike_score','New spikes only':'spike_score'}.get(detector,'robust_z')
    view=view.sort_values(sort_key,ascending=False)
    cols=['hour_utc','location','matching_events','event_count','rolling_median','deviation','spike_alert','spike_score','spike_threshold','spike_version','robust_alert','robust_z','isolation_alert','isolation_score','feature_deviations','period','model_version','robust_threshold','isolation_threshold','first_export','last_export']
    explain(view,mode,snap)
    st.markdown('#### All matching alerts')
    view=local_table(view[[c for c in cols if c in view]])
    st.dataframe(view,hide_index=True,width='stretch',height=390)
    st.caption('Baseline feature deviations describe differences from the training distribution. Export IDs retain the GDELT source filenames in UTC and show the first and last contributing source files. Zero-event observations have no source row.')
    st.download_button('Download filtered alerts',view.to_csv(index=False).encode(),'gdelt_alerts.csv','text/csv')

def warnings(snap,feed,pub,spark,job):
    issues=[]
    if age(feed.get('checked_utc'))>10 or feed.get('state')!='current':issues.append('Collector check is overdue or the upstream feed has gaps.')
    if age(pub.get('checked_utc'))>10 or pub.get('state')!='current': issues.append('Kafka publication is delayed.')
    if not spark.get('active') or age(spark.get('checked'))>3:issues.append('Spark heartbeat is missing or stale.')
    if age(job.get('checked_utc'))>15 or job.get('state')!='ok':issues.append('Gold refresh needs attention.')
    if feed.get('last_verified_utc') and pd.to_datetime(feed['last_verified_utc'],utc=True)>pd.to_datetime(snap.get('latest_event_utc'),utc=True):issues.append('Newly verified data is awaiting Gold publication.')
    if age(snap.get('latest_event_utc'))>20:issues.append('Latest source interval is over 20 minutes old.')
    if age(snap.get('published_utc'))>20:issues.append('Gold has not published in over 20 minutes.')
    if snap.get('unconfirmed'):
        count=len(snap['unconfirmed'])
        issues.append('One interval awaits reconciliation.' if count==1 else f'{count} intervals await reconciliation.')
    return issues

def live_freshness(snap,expanded):
    samples=snap.get('freshness',{}).get('samples',[])
    samples=[r for r in samples if age(r['interval'])<=1440]
    # A migrated ledger includes files verified elsewhere before this collector started.
    cutoff=read(STATE/'gdelt_events/deployment.json').get('imported_through','')
    live=[r for r in samples if r['interval']>cutoff]
    imported=len(samples)-len(live)
    if live:
        delay=pd.Series([r['minutes'] for r in live])
        processing=pd.Series([(pd.to_datetime(r['first_gold_utc'],utc=True)-pd.to_datetime(r['verified_utc'],utc=True)).total_seconds()/60 for r in live])
        median=delay.median()
        label=(f'Live exports in the last 24 h: {len(live)} | Median source delay {median:+.1f} min '
               f'| Target <= 20 min | Median processing {processing.median():.1f} min '
               f'| {sum(delay<=20)}/{len(live)} within target')
        if median>20:
            st.warning(label)
        else:
            st.caption(label)
    else:
        st.caption('Waiting for the first complete live publication.')
    if imported:
        overall=pd.Series([r['minutes'] for r in samples]).median()
        st.caption(f'Including {imported} imported files, the overall 24-hour median source delay is {overall:+.1f} min. See Pipeline health for timestamps.')
    if expanded and samples:
        st.markdown('#### Live freshness')
        st.caption('Source delay runs from the GDELT interval label to first complete Gold publication. Early releases can have negative delays. Processing starts at verification. Only published files are measured. Missing intervals are checked separately.')
        st.dataframe([{'Origin':'Imported' if r['interval']<=cutoff else 'Live','Interval PKT':when(r['interval']),'Verified PKT':when(r['verified_utc']),
            'First Gold PKT':when(r['first_gold_utc']),'Source delay (min)':round(r['minutes'],2),'Processing (min)':round((pd.to_datetime(r['first_gold_utc'],utc=True)-pd.to_datetime(r['verified_utc'],utc=True)).total_seconds()/60,2),
            'Within 20 min':r['minutes']<=20} for r in reversed(samples)],hide_index=True,width='stretch')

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
    st.dataframe([{'Stage':a,'Last check PKT':when(b),'Reported status':c,'Minutes ago':round(age(b),1) if b else None} for a,b,c in stages],hide_index=True,width='stretch')
    st.caption(f"Batch {batch.get('batch','—')} · {batch.get('received','—')} input · {batch.get('silver','—')} accepted · {batch.get('duplicates','—')} duplicates · {batch.get('late','—')} late · Spark trigger {progress.get('batchDuration','—')} ms")
    if mode=='live':
        st.caption(f"Model {scoremeta.get('version','unavailable')} · latest finalized score {when(scoremeta.get('last_hour'))} PKT · {scoremeta.get('latest_flagged','—')} flagged locations")
    for item in ([feed,pub,job,scoring] if mode=='live' else [job]):
        if item.get('error') or item.get('errors'):st.error(str(item.get('error') or item.get('errors'))[-450:])
    if snap.get('unconfirmed'):st.write('Intervals awaiting confirmation',snap['unconfirmed'][:30])
    st.download_button('Download snapshot receipt',json.dumps(snap,indent=2),'snapshot.json','application/json')

@st.fragment(run_every=30)
def dashboard():
    view=VIEW
    with st.container(key='filters'):
        a,b,c,d=st.columns([1.2,1.36,2,.85],vertical_alignment='bottom')
    mode=a.segmented_control('Source',['Live','Replay'],default='Live',key='source',required=True).lower()
    folder=ROOT/'data/streaming'/mode/'gold'
    snap=read(folder/'snapshot.json')
    path=folder/'country_hour.parquet'
    if not path.exists() or not snap:
        st.warning('Waiting for a Gold snapshot. The next check runs in 30 seconds.')
        return
    sig=signature(path)
    dates=calendar(path,sig)
    day=b.selectbox('Islamabad date (PKT)',['Latest',*dates],key='date_'+mode)
    if day=='Latest':day=dates[0]
    import overview_filters as of
    filters=of.controls(mode,day,dates,snap,ROOTS,iso)
    if filters is False:return
    if filters:
        full=of.query(mode,snap['version'],filters)
    else:
        full=day_table(path,day)
    options=[] if full.empty else sorted(full.country.unique(),key=label)
    if st.session_state.get('place_'+mode,ALL) not in [ALL,*options]:
        if filters:options.append(st.session_state['place_'+mode])
        else:st.session_state['place_'+mode]=ALL
    jump=st.session_state.pop('jump_'+mode,None)
    if jump in options:st.session_state['place_'+mode]=jump
    place=c.selectbox('Action location',['All locations',*options],format_func=lambda x:x if x=='All locations' else label(x),key='place_'+mode)
    d.button('Refresh',width='stretch')
    if filters:
        if mode=='live':
            alerts=warnings(snap,read(STATE/'gdelt_events/status.json'),read(STATE/'gdelt_events/publisher.json'),read(STATE/'silver/live.json'),read(STATE/'gold/status.json'))
            if alerts:st.warning(' '.join(alerts))
        of.show(mode,snap,filters,full,place,geography,local_table,view=='Overview')
        if view=='Overview':return
        if view in ('ML performance','Pipeline health'):
            st.caption('The event totals above follow your filters. Evaluation benchmarks and pipeline diagnostics below cover the original dataset or service.')
        if full.empty or (place!=ALL and place not in set(full.country)):
            if view=='ML performance':performance()
            if view=='Pipeline health':
                health(mode,snap,read(STATE/'gdelt_events/status.json'),read(STATE/'gdelt_events/publisher.json'),read(STATE/'silver'/f'{mode}.json'),read(STATE/'gold/status.json'),read(folder/'anomaly_scores.json'))
            return
        day=(filters[1]+of.OFFSET).strftime('%Y-%m-%d')
        if view!='Pipeline health':snap=dict(snap,selection=filters,description=of.summary(filters))
        selected=of.timeline(full,of.window(path,sig,filters),filters)
        full=selected[selected.observed_events>0].copy()
        if full.empty or signature(path)!=sig:
            st.info('Snapshot changed. Refresh to reload.')
            return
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
    if not filters:st.caption(f"{mode.upper()}  /  {day}   ·   Latest source {when(snap.get('latest_event_utc'))}   ·   Gold published {when(snap.get('published_utc'))}   ·   Checked {pd.Timestamp.now(tz=PKT):%H:%M:%S} PKT   ·   Auto-refresh 30 s")
    issues=[]
    if mode=='live':
        issues=warnings(snap,feed,pub,spark,job)
        if issues and not filters:st.warning(' '.join(issues))
        if sp.exists() and meta.get('gold_sha256')==digest(path,sig) and meta.get('output_sha256')==digest(sp,signature(sp)):
            scores=filtered(of.window(sp,signature(sp),filters) if filters else day_table(sp,day))
            extra=folder/'count_spikes.parquet'
            receipt=read(folder/'count_spikes.json')
            if extra.exists() and receipt.get('gold_sha256')==meta['gold_sha256']:
                stamp=signature(extra)
                if receipt.get('output_sha256')==digest(extra,stamp):
                    comparison=filtered(of.window(extra,stamp,filters) if filters else slice_day(extra,stamp,day))
                    keys=['hour_utc','country']
                    if signature(extra)==stamp and comparison[keys].reset_index(drop=True).equals(scores[keys].reset_index(drop=True)):
                        scores=scores.merge(comparison,on=keys,validate='1:1')
            if age(read(STATE/'scoring/status.json').get('checked_utc'))>10:st.warning('Scoring check is overdue. Showing the last matching scores.')
        else:st.info('Scores are awaiting a matching Gold snapshot. Previous alerts are hidden.')
    else:
        st.info('Replay is isolated from live traffic. Partial replay coverage is expected. The live model does not score replay data.')
    if signature(path)!=sig:
        st.info('The snapshot changed during loading. Refresh to read the new version.')
        return
    if filters:
        if scores is not None:
            scores=scores.merge(rows[['hour_utc','country','observed_events']].rename(columns={'observed_events':'matching_events'}),on=['hour_utc','country'],validate='1:1')
            if view in ('Anomaly explorer','Reports','ML performance'):
                st.caption(f'{len(scores):,} scored country-hours contain matching events. Scores and model event counts use complete country-hours. Source articles use your filters.')
                if view=='ML performance' and len(scores):
                    st.write(f'{int(scores.alert.sum()):,} matching country-hours flagged by either baseline detector.')
        if view=='Media & events':
            return media(rows,of.query(mode,snap['version'],filters,place,detail=True))
        if view=='Anomaly explorer':return explore(scores,None,mode,snap)
    else:
        n=rows.observed_events.sum()
        flagged=int(scores.alert.sum()) if scores is not None and not scores.empty else None
        with st.container(key='strip'):
            m=st.columns(5,gap='small')
        for col,name,v in zip(m,['Events','Mentions','Locations','Unlocated','Baseline flags'],
            [n,rows.media_mentions.sum(),rows.loc[rows.observed_events.gt(0)&rows.country.ne('Unknown'),'country'].nunique(),
             rows.loc[rows.country.eq('Unknown'),'observed_events'].sum(),flagged]):
            col.metric(name,'—' if v is None else f'{v:,}')
        if scores is not None and 'spike_alert' in scores:
            st.caption(f"Count spike comparison · {int(scores.spike_alert.sum()):,} flagged country-hours including {int((scores.spike_alert & ~scores.alert).sum()):,} flagged only by this model")
        status=rows.drop_duplicates('hour_utc').hour_status.value_counts()
        ui.status(mode,issues,day,'Worldwide' if place==ALL else label(place),len(scores) if scores is not None else 0,status)
    if mode=='live':
        live_freshness(snap,view=='Pipeline health')
        if read(STATE/'scoring/status.json').get('state')=='degraded':st.warning('The additional spike model needs attention.')
    if view=='Overview':
        overview_summary(rows,place,scores)
        if mode=='live':comparisons(path,sig,day,place,full)
        geography(full,place,mode)
        spotlight(scores)
        with st.container(key='hourcard'):
            st.markdown('#### Hourly reporting activity')
            trend(rows,mode,day,place,snap)
        st.download_button('Download selected Gold data',local_table(rows).to_csv(index=False).encode(),f'{mode}_{day}_PKT.csv','text/csv')
    elif view=='Intelligence':
        import advanced_intelligence
        advanced_intelligence.render(mode,day,place,options,snap,rows,scores,path,sig,ROOTS,label,filters,selected if filters else None)
    elif view=='News feed':news(mode,day,place,snap,rows)
    elif view=='Historical trends':history(path,sig,day,dates,place,options,selected if filters else None)
    elif view=='ML performance':performance()
    elif view=='Reports':reports(day,place,rows,scores,mode,snap)
    elif view=='Pipeline health':health(mode,snap,feed,pub,spark,job,meta)
    else:
        detail=None
        if (folder/'media.parquet').exists():
            detail=filtered(day_table(folder/'media.parquet',day))
            if detail.events.sum()!=n:detail=None
        if view=='Media & events':
            media(rows,detail)
            st.caption('Use Historical trends to compare mean tone and conflict share across dates.')
        else:explore(scores,detail,mode,snap)

dashboard()


