"""Record-level Overview filters. Dates shown to the user are Islamabad time."""
from pathlib import Path
import duckdb
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
import gni_visual as ui

ROOT=Path(__file__).resolve().parents[1]
REGIONS={
'Asia':'AFG ARM AZE BHR BGD BTN BRN KHM CHN CYP GEO HKG IND IDN IRN IRQ ISR JPN JOR KAZ KWT KGZ LAO LBN MAC MYS MDV MNG MMR NPL PRK OMN PAK PSE PHL QAT SAU SGP KOR LKA SYR TWN TJK THA TLS TUR TKM ARE UZB VNM YEM IOT CXR CCK',
'Middle East':'BHR CYP EGY IRN IRQ ISR JOR KWT LBN OMN PSE QAT SAU SYR TUR ARE YEM',
'Europe':'ALB AND AUT BLR BEL BIH BGR HRV CZE DNK EST FRO FIN FRA DEU GIB GRC GGY VAT HUN ISL IRL IMN ITA JEY XKX LVA LIE LTU LUX MLT MDA MCO MNE NLD MKD NOR POL PRT ROU RUS SMR SRB SVK SVN ESP SJM SWE CHE UKR GBR',
'Africa':'DZA AGO BEN BWA BFA BDI CPV CMR CAF TCD COM COG COD CIV DJI EGY GNQ ERI SWZ ETH GAB GMB GHA GIN GNB KEN LSO LBR LBY MDG MWI MLI MRT MUS MYT MAR MOZ NAM NER NGA REU RWA SHN STP SEN SYC SLE SOM ZAF SSD SDN TZA TGO TUN UGA ESH ZMB ZWE',
'North America':'ABW ATG AIA BHS BRB BLZ BMU CAN CYM CRI CUB CUW DMA DOM SLV GRL GRD GLP GTM HTI HND JAM MTQ MEX MSR NIC PAN PRI KNA LCA VCT BLM MAF SXM TTO TCA USA VGB VIR SPM',
'South America':'ARG BOL BRA CHL COL ECU FLK GUF GUY PRY PER SUR URY VEN',
'Oceania':'ASM AUS COK FJI PYF GUM KIR MHL FSM NRU NCL NZL NIU NFK MNP PLW PNG PCN WSM SLB TKL TON TUV VUT WLF',
'Antarctica':'ATA BVT HMD SGS ATF'}
QUADS=['Verbal cooperation','Material cooperation','Verbal conflict','Material conflict']
PERIODS={'Selected day':0,'Last 15 minutes':15,'Last hour':60,'Last 6 hours':360,
         'Last 12 hours':720,'Last 24 hours':1440,'Last 7 days':10080,'Last 30 days':43200,'Custom range':0}
OFFSET=pd.Timedelta(hours=5)
DAY=pd.Timedelta(days=1)

def bounds(period,day,latest,custom):
    end=min(pd.Timestamp(day)+DAY-pd.Timedelta(seconds=1),pd.Timestamp(latest)+OFFSET)
    if period=='Custom range':
        start=pd.Timestamp(custom[0])
        end=min(pd.Timestamp(custom[1])+DAY-pd.Timedelta(seconds=1),pd.Timestamp(latest)+OFFSET)
    elif PERIODS[period]:
        start=end-pd.Timedelta(minutes=PERIODS[period])+pd.Timedelta(seconds=1)
    else:
        start=pd.Timestamp(day)
    return start-OFFSET,end-OFFSET

def controls(mode,day,dates,snap,roots,iso):
    with st.container(key='overview_filters'):
        a,b,c=st.columns(3)
        period=a.selectbox('Time period',list(PERIODS),key='of_period')
        region=b.selectbox('Geographical region',['All regions',*REGIONS],key='of_region',
            help='Action location. Middle East overlaps Asia and Africa. North America includes Central America and the Caribbean.')
        tone=c.selectbox('Sentiment',['All tones','Positive','Neutral','Negative'],key='of_tone',
            help='GDELT average reporting tone. Neutral includes −1 through +1. Missing values only appear under All tones.')
        d,e,f=st.columns([2,2,1],vertical_alignment='bottom')
        types=e.multiselect('CAMEO class',[f'{i:02} · {r}' for i,r in enumerate(roots,1)],key='of_types',placeholder='All 20 CAMEO roots')
        classes=d.multiselect('Event type',QUADS,key='of_classes',placeholder='All four event types')
        def reset():
            for k in ['period','region','tone','types','classes','dates']:
                st.session_state.pop('of_'+k,None)
            st.session_state['place_'+mode]='All locations'
            st.session_state['date_'+mode]='Latest'
        f.button('Reset filters',on_click=reset,width='stretch')
        custom=None
        if period=='Custom range':
            custom=st.date_input('Custom range · PKT (overrides Islamabad date)',(pd.Timestamp(day).date(),)*2,
                min_value=pd.Timestamp(dates[-1]).date(),max_value=pd.Timestamp(dates[0]).date(),key='of_dates')
            if len(custom)!=2:
                st.info('Select an end date.')
                return False
    if not any([period!='Selected day',region!='All regions',tone!='All tones',types,classes]):
        return None
    lo,hi=bounds(period,day,snap['latest_event_utc'],custom)
    codes=tuple(k for k,v in iso.items() if v in REGIONS.get(region,'').split() or
                (region,k) in [('Europe','YI'),('North America','NT')])
    return lo,hi,codes,tone,tuple(t[:2] for t in types),tuple(QUADS.index(q)+1 for q in classes)

@st.cache_data(ttl=300,max_entries=12,show_spinner='Counting matching GDELT records…')
def query(mode,version,filters,place=None,detail=False):
    lo,hi,codes,tone,roots,classes=filters
    folders=[ROOT/'data/streaming'/mode/'silver']
    if mode=='live':
        folders.append(ROOT/'data/history_202612162115/silver')
    files=[p.as_posix() for day in pd.date_range(lo.normalize(),hi.normalize()) for folder in folders
           for p in (folder/day.strftime('date=%Y-%m-%d')).glob('*.parquet')]
    if not files:return pd.DataFrame()
    clauses,args=conditions(filters)
    if place is not None and place!='All locations':
        clauses.append("coalesce(ActionGeo_CountryCode,'Unknown')=?")
        args.append(place)
    if detail:
        select="""select EventRootCode root_code,count(*) events,
          count(*) filter(where AvgTone < -5) very_negative,
          count(*) filter(where AvgTone >= -5 and AvgTone < -1) negative,
          count(*) filter(where AvgTone between -1 and 1) neutral,
          count(*) filter(where AvgTone > 1 and AvgTone <= 5) positive,
          count(*) filter(where AvgTone > 5) very_positive from silver where """
        tail=' group by 1'
    elif place is not None:
        select="""select DATEADDED + interval 5 hour as "Reported PKT", ActionGeo_CountryCode as Location,
                  EventRootCode as CAMEO, round(AvgTone,2) as Tone, SOURCEURL as Source from silver where """
        tail=" and regexp_matches(SOURCEURL,'^https?://','i') order by DATEADDED desc,GLOBALEVENTID limit 100"
    else:
        select="""select coalesce(ActionGeo_CountryCode,'Unknown') country,
          date_trunc('hour',DATEADDED) hour_utc,count(*) observed_events,
          sum(NumMentions)::bigint media_mentions,sum(AvgTone) tone_sum,count(AvgTone) rated,
          count(*) filter(where QuadClass in (3,4)) conflicts,
          count(*) filter(where QuadClass=1) quad1_events,
          count(*) filter(where QuadClass=2) quad2_events,
          count(*) filter(where QuadClass=3) quad3_events,
          count(*) filter(where QuadClass=4) quad4_events from silver where """
        tail=' group by 1,2'
    with duckdb.connect(config={'threads':1,'memory_limit':'200MB','preserve_insertion_order':False}) as db:
        db.read_parquet(files,hive_partitioning=False,union_by_name=True).create_view('silver')
        return db.execute(select+' and '.join(clauses)+tail,args).df()

def conditions(filters):
    lo,hi,codes,tone,roots,classes=filters
    clauses=['DATEADDED between ? and ?']
    args=[lo.to_pydatetime(),hi.to_pydatetime()]
    for field,items in [('ActionGeo_CountryCode',codes),('EventRootCode',roots),('QuadClass',classes)]:
        if items:
            clauses.append(field+' in ('+','.join('?' for _ in items)+')')
            args.extend(items)
    if tone!='All tones':
        clauses.append({'Positive':'AvgTone>1','Negative':'AvgTone< -1','Neutral':'AvgTone between -1 and 1'}[tone])
    return clauses,args

def show(mode,snap,filters,full,place,geo,local_table,overview=True):
    lo,hi=filters[:2]
    st.caption(f'{mode.upper()}  ·  Reporting time {(lo+OFFSET):%d %b %Y %H:%M:%S} – {(hi+OFFSET):%d %b %Y %H:%M:%S} PKT  ·  Available records only, including provisional intervals.')
    rows=full if place=='All locations' or full.empty else full[full.country==place]
    if rows.empty:
        st.info('No matching records. Try a wider time period or clear a filter.')
        return
    n=rows.observed_events.sum()
    rated=rows.rated.sum()
    with st.container(key='strip'):
        cols=st.columns(5)
    for col,key,value in zip(cols,['Events','Mentions','Known locations','Mean tone','Conflict events'],
        [f'{n:,}',f'{rows.media_mentions.sum():,}',rows.loc[rows.country!='Unknown','country'].nunique(),
         f'{rows.tone_sum.sum()/rated:.2f}' if rated else '—',f'{rows.conflicts.sum():,}']):
        col.metric(key,value)
    if not overview:return
    st.caption('Map shares use all matching locations before country selection. Clear filters to see the original hourly ML scores and comparisons.')
    geo(full,place,mode)
    series=rows.groupby('hour_utc').observed_events.sum().sort_index()
    series.index+=OFFSET
    daily=hi-lo>pd.Timedelta(days=3)
    if daily:series=series.groupby(series.index.normalize()).sum()
    st.markdown('#### Matching events by '+('day' if daily else 'hour')+' · PKT')
    fig=go.Figure(go.Bar(x=series.index,y=series.values,marker_color='#087f79'))
    fig.update_layout(height=285,margin=dict(t=15,b=15,l=8,r=8),xaxis_tickformat='%d %b' if daily else '%H:%M<br>%d %b')
    ui.chart(fig,'filtered_events')
    st.download_button('Download matching hourly totals',local_table(rows).to_csv(index=False).encode(),'filtered_hours_PKT.csv','text/csv')
    if st.toggle('Show matching source records',key='of_articles'):
        data=query(mode,snap['version'],filters,place)
        st.caption('Up to 100 recent matching records with publisher links.')
        st.dataframe(data,hide_index=True,column_config={'Source':st.column_config.LinkColumn('Source')})


@st.cache_data(max_entries=5,ttl=300,show_spinner=False)
def window(path,stamp,filters):
    lo,hi=filters[:2]
    return pd.read_parquet(path,filters=[('hour_utc','>=',lo.floor('h')),('hour_utc','<=',hi.floor('h'))])

def timeline(full,gold,filters):
    # Include zero matches for observed hours so trends do not skip quiet periods.
    lo,hi,codes=filters[:3]
    if codes:gold=gold[gold.country.isin(codes)]
    keys=['hour_utc','country']
    x=gold[keys+['hour_status']].merge(full,on=keys,how='left',validate='1:1')
    for c in full.columns.difference(keys):x[c]=x[c].fillna(0)
    x.loc[(x.hour_utc<lo)|(x.hour_utc+pd.Timedelta(hours=1,seconds=-1)>hi),'hour_status']='partial'
    x['pkt']=x.hour_utc+OFFSET
    x['events_with_tone']=x.rated
    x['conflict']=x.conflicts
    x['classified']=x.conflicts+x.quad1_events+x.quad2_events
    return x

def summary(filters):
    lo,hi,codes,tone,roots,classes=filters
    region=st.session_state.get('of_region','All regions')
    return [f'{lo+OFFSET:%d %b %Y %H:%M:%S} to {hi+OFFSET:%d %b %Y %H:%M:%S} PKT',
            region+' / '+tone,'Event type: '+(', '.join(QUADS[i-1] for i in classes) or 'All'),
            'CAMEO: '+(', '.join(roots) or 'All')]

