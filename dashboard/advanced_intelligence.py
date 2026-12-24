"""On-demand reporting intelligence. All analysis runs locally, on published rows."""
from pathlib import Path
from urllib.parse import urlsplit
import json, math, re
import duckdb
import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from gni_visual import chart

ROOT=Path(__file__).resolve().parents[1]
ALL='All locations'
TEAL='#087f79'
RED='#c05441'
BLUE='#4a73b6'
TOOLS=['Intelligence briefing','Conflict watch','Event heatmap','Country network','24-hour forecast',
       'Advanced search','Event ticker','Country profile','Source diversity','Time playback']

def csv(frame,name):
    data=frame.copy()
    for c in data.select_dtypes(include=['object','string']):
        data[c]=data[c].astype('string').str.replace(r'^(?=\s*[=+@-])',"'",regex=True)
    st.download_button('Download '+name.replace('_',' '),data.to_csv(index=False).encode('utf-8-sig'),name+'.csv','text/csv')

def host(url):
    try:
        p=urlsplit(str(url))
        if p.scheme in ['https','http'] and p.hostname and not p.username and not p.password:
            return p.hostname.removeprefix('www.')
    except ValueError:pass
    return ''

def links(d):
    shown=d.copy()
    shown['Host']=shown.url.map(host)
    shown['url']=shown.url.where(shown.Host.ne(''),None)
    st.dataframe(shown,hide_index=True,width='stretch',height=min(390,40+36*len(shown)),
        column_config={'url':st.column_config.LinkColumn('Source',display_text='Open article')})

@st.cache_data(max_entries=12,ttl=300,show_spinner=False)
def query(scope,sql,args=()):
    mode,lo,hi,place,version,expected=scope
    filters=version[1] if isinstance(version,tuple) else None
    dirs=[ROOT/'data/streaming'/mode/'silver']
    if mode=='live':dirs.insert(0,ROOT/'data/history_202612162115/silver')
    files=[p.as_posix() for folder in dirs for date in pd.date_range(lo.normalize(),hi.normalize())
           for p in (folder/('date='+date.strftime('%Y-%m-%d'))).glob('*.parquet')]
    if not files:raise FileNotFoundError()
    with duckdb.connect(config={'threads':1,'memory_limit':'160MB','preserve_insertion_order':False}) as db:
        db.read_parquet(files,hive_partitioning=False,union_by_name=True).create_view('raw')
        # Filter with bound values. No user input is interpolated into SQL.
        extra=''
        args_filter=[]
        if filters:
            from overview_filters import conditions
            terms,args_filter=conditions(filters)
            extra=' and '+' and '.join(terms)
        subset=db.sql("""select DATEADDED + interval '5 hours' as pkt, SOURCEURL as url,
            coalesce(ActionGeo_CountryCode,'Unknown') loc, ActionGeo_FullName area,
            Actor1Name a,Actor2Name b,Actor1CountryCode c1,Actor2CountryCode c2,
            Actor1Code id1,Actor2Code id2,EventRootCode category,QuadClass q,AvgTone tone,
            ActionGeo_Lat lat,ActionGeo_Long lon,GLOBALEVENTID eid
            from raw where DATEADDED>=? and DATEADDED<? and
            (?='All locations' or coalesce(ActionGeo_CountryCode,'Unknown')=?)"""+extra,
            params=[lo.to_pydatetime(),hi.to_pydatetime(),place,place,*args_filter])
        subset.create_view('events')
        if db.execute('select count(*) from events').fetchall()[0][0]!=expected:
            raise RuntimeError('Snapshot mismatch')
        return db.execute(sql,list(args)).df()

def categories(frame,roots):
    frame=frame.copy()
    frame['Category']=frame.pop('category').map({f'{i:02}':name for i,name in enumerate(roots,1)}).fillna('Other')
    return frame

def briefing(scope,rows,scores,roots,label):
    from sklearn.feature_extraction.text import TfidfVectorizer
    from sklearn.cluster import KMeans
    from threadpoolctl import threadpool_limits
    data=query(scope,"""select pkt,loc,category,a,b,area,url from events
      where regexp_matches(url,'^https?://','i') and (a is not null or b is not null)
      qualify row_number() over(partition by url order by pkt desc,eid)=1
      order by pkt desc,hash(url) limit 800""")
    final=rows[rows.hour_status=='final']
    total=int(rows.observed_events.sum())
    st.markdown('#### Reporting brief')
    if len(final):
        h=final.groupby('hour_utc').observed_events.sum()
        peak=h.idxmax()+pd.Timedelta(hours=5)
        st.write(f'Of {total:,} records received, {int(h.sum()):,} fall in finalized hours. Reporting peaked at {peak:%d %b %H:%M} PKT with {int(h.max()):,} records across the finalized hours.')
    if scores is not None and 'spike_alert' in scores and scores.spike_alert.any():
        r=scores[scores.spike_alert].nlargest(1,'spike_score').iloc[0]
        st.write(f"The strongest modelled spike was in {label(r.country)} at {r.hour_utc+pd.Timedelta(hours=5):%H:%M} PKT. It had {int(r.event_count):,} rows against a prior median of {r.rolling_median:g}. Check Anomaly explorer for source concentration.")
    st.caption('Local machine-generated digest · TF-IDF and K-means group actor and place names from up to 800 recent unique article URLs. Groups describe coverage and can combine unrelated stories. No article text is inferred.')
    if data.empty:return st.info('No actor-linked articles in this selection.')
    data=categories(data,roots)
    docs=data[['a','b','area']].fillna('').agg(' '.join,axis=1)
    if not docs.str.contains(r'\w\w').any():return st.info('Too little text for a digest.')
    vector=TfidfVectorizer(max_features=1800,sublinear_tf=True)
    x=vector.fit_transform(docs)
    k=min(5,len(docs.unique()),max(1,len(data)//8))
    with threadpool_limits(limits=1):
        model=KMeans(n_clusters=k,n_init=3,random_state=42).fit(x)
    data['group']=model.labels_
    for i in data.group.value_counts().index:
        sub=data[data.group==i]
        terms=model.cluster_centers_[i]
        tokens=[t for t in terms.argsort()[::-1][:4] if terms[t]>0]
        words=' · '.join(vector.get_feature_names_out()[tokens]).title()
        rep=sub.iloc[np.asarray((x[sub.index]@terms)).argmax()]
        with st.container(border=True):
            st.markdown('**'+(words or 'Other coverage')+'**')
            st.write(f'{len(sub):,} sampled URLs. The most common reporting location was {label(sub["loc"].mode().iloc[0])}. The leading category was {sub.Category.mode().iloc[0].lower()}.')
            url=rep.url
            if host(url):st.link_button('Representative source · '+host(url),url)
    csv(data.rename(columns={'pkt':'hour_pkt'}),'briefing_sources')

@st.cache_data(max_entries=3,show_spinner=False)
def timeline(path,stamp):
    x=pd.read_parquet(path,columns=['hour_utc','country','hour_status','observed_events','quad1_events','quad2_events','quad3_events','quad4_events','tone_sum','events_with_tone'])
    x['pkt']=x.hour_utc+pd.Timedelta(hours=5)
    x['conflict']=x.quad3_events+x.quad4_events
    x['classified']=x.conflict+x.quad1_events+x.quad2_events
    return x[['pkt','country','hour_status','observed_events','conflict','classified','tone_sum','events_with_tone']]

def watch(x,day,place,label):
    st.markdown('#### Rising conflict reporting')
    st.caption('Screening signal only. Compares finalized hours against earlier observations at the same PKT hour. Counts refer to verbal and material conflict rows, not confirmed crises.')
    end=pd.Timestamp(day)+pd.Timedelta(days=1)
    f=x[(x.hour_status=='final') & (x.pkt<end) & (x.pkt>=end-pd.Timedelta(days=29)) & (x.country!='Unknown')].copy()
    if place!=ALL:f=f[f.country==place]
    f['share']=100*f.conflict/f.classified.replace(0,np.nan)
    recent=f[f.pkt>=pd.Timestamp(day)].copy()
    prior=f[f.pkt<pd.Timestamp(day)]
    history=prior.groupby(['country',prior.pkt.dt.hour.rename('h')]).agg(median=('conflict','median'),days=('conflict','size'),prior_share=('share','median'))
    recent['h']=recent.pkt.dt.hour
    r=recent.join(history,on=['country','h']).query('days>=7').copy()
    if r.empty:return st.info('Requires a finalized hour and at least seven earlier observations at that hour.')
    r['extra']=r.conflict-r['median']
    r['share_change']=r.share-r.prior_share
    r['flag']=(r.extra>=5)&(r.conflict>=2*r['median'])&(r.share_change>=10)
    r['Location']=r.country.map(label)
    st.write(f'**{int(r.flag.sum()):,} signals** across {len(r):,} eligible country-hours. A signal needs at least five extra conflict rows, twice the prior median and a share increase of at least 10 percentage points.')
    if not st.checkbox('Include hours below the rule'):r=r[r.flag]
    if r.empty:return st.info('No hours matched the rule.')
    r=r.sort_values(['flag','extra'],ascending=False)[['pkt','Location','conflict','median','extra','share','share_change','days','flag']]
    r=r.rename(columns={'pkt':'Hour PKT','conflict':'Conflict rows','share':'Share %','share_change':'Change (pp)','days':'Prior hours'})
    st.dataframe(r.round({'Share %':1,'Change (pp)':1}),hide_index=True,width='stretch')
    csv(r,'conflict_watch')

@st.cache_resource
def land():
    xs=[];ys=[]
    for f in json.loads((ROOT/'dashboard/world.json').read_text()):
        g=f['geometry']
        for p in (g['coordinates'] if g['type']=='MultiPolygon' else [g['coordinates']]):
            for ring in p:
                for lon,lat in ring:
                    xs.append(lon);ys.append(lat)
                xs.append(None);ys.append(None)
    return go.Scattergl(x=xs,y=ys,mode='lines',line=dict(color='#93a8b4',width=.7),hoverinfo='skip',showlegend=False)

@st.cache_resource
def player():
    return st.components.v2.component('gdelt_history_player',html="""
    <div class="controls"><button type="button">Play</button>
    <input type="range" aria-label="Hour of day" min="0" value="0" step="1">
    <output aria-live="polite"></output></div>
    <canvas width="1200" height="590" aria-label="Geographic event counts by hour"></canvas>""",
    css="""canvas{width:100%;display:block;border-radius:10px;background:#eaf2f5}
    .controls{display:flex;align-items:center;gap:12px;flex-wrap:wrap;margin:10px 0;font:14px system-ui}
    input{accent-color:#07837a;flex:1;min-width:100px}
    button{color:white;font-size:14px;background:#087f79;border:0;padding:8px 19px;border-radius:6px;cursor:pointer}
    output{font-variant-numeric:tabular-nums}""",
    js="""export default function(component){
        const {parentElement:root,data}=component;
        const canvas=root.querySelector('canvas'),ctx=canvas.getContext('2d');
        const slider=root.querySelector('input'),button=root.querySelector('button'),label=root.querySelector('output');
        const {bounds,land,frames,peak}=data;
        const [left,right,low,high]=bounds;
        const scale=Math.min(1160/(right-left),550/(high-low));
        const x=a=>600+(a-(left+right)/2)*scale,y=b=>295-(b-(low+high)/2)*scale;
        const base=document.createElement('canvas');base.width=1200;base.height=590;
        const bg=base.getContext('2d');bg.strokeStyle='#9cb1bb';bg.lineWidth=.8;bg.fillStyle='#ffffff';
        for(const ring of land){
          bg.beginPath();ring.forEach(([a,b],i)=>i?bg.lineTo(x(a),y(b)):bg.moveTo(x(a),y(b)));bg.closePath();bg.fill();bg.stroke()
        }
        slider.max=frames.length-1;
        let timer=null;
        function draw(){
          let i=Number(slider.value),sum=0;
          ctx.clearRect(0,0,1200,590);ctx.drawImage(base,0,0);
          for(const [a,b,n] of frames[i]){
            const weight=Math.sqrt(n/peak);sum+=n;
            ctx.fillStyle=weight>.52?'#d14c35ce':weight>.24?'#e09625cc':'#087f79aa';
            ctx.beginPath();ctx.arc(x(a),y(b),2+weight*16,0,Math.PI*2);ctx.fill();
          }
          label.textContent=String(i).padStart(2,'0')+':00 PKT · '+sum.toLocaleString()+' mapped rows';
        }
        function stop(){clearInterval(timer);timer=null;button.textContent='Play'}
        button.onclick=()=>{
          if(timer){stop();return}
          if(+slider.value===frames.length-1)slider.value=0;
          draw();button.textContent='Pause';
          timer=setInterval(()=>{if(+slider.value>=frames.length-1){stop();return}slider.value=Number(slider.value)+1;draw()},800)
        };
        slider.oninput=()=>{stop();draw()};draw();return stop
    }""")

@st.cache_data
def outlines():
    rings=[]
    for f in json.loads((ROOT/'dashboard/world.json').read_text()):
        g=f['geometry']
        for polygon in (g['coordinates'] if g['type']=='MultiPolygon' else [g['coordinates']]):
            ring=[]
            for lon,lat in polygon[0]:
                if not ring or abs(lon-ring[-1][0])+abs(lat-ring[-1][1])>.24:
                    ring.append([round(lon,2),round(lat,2)])
            if len(ring)>2:rings.append(ring)
    return rings

def atlas(scope,play):
    size=st.select_slider('Cell width in degrees',options=[1,2,5,10],value=5 if scope[3]==ALL else 1)
    conflict=st.checkbox('Conflict rows only',key='geo_conflict')
    d=query(scope,"""select hour(pkt) h,least(180-?/2,floor(lon/?)*?+?/2) x,
       least(90-?/2,floor(lat/?)*?+?/2) y,count(*) n
       from events where lat between -90 and 90 and lon between -180 and 180 and (?=false or q in (3,4))
       group by 1,2,3 order by 1,2,3""",(size,)*8+(conflict,))
    if d.empty:return st.info('No geocoded rows for this selection.')
    st.caption(f'{int(d.n.sum()):,} mapped event rows · {size}° bins · Geographic distribution. GDELT locations can represent regional centroids. Boundaries © Natural Earth.')
    if not play:d=d.groupby(['x','y'],as_index=False).n.sum()
    top=d.n.max()
    def layer(block):
        return go.Scattergl(x=block.x,y=block.y,customdata=block.n,mode='markers',showlegend=False,
            marker=dict(size=5+18*np.sqrt(block.n/top),color=np.log1p(block.n),cmin=0,cmax=np.log1p(top),colorscale=['#51b9b3','#097582','#f2ba46','#cf5239'],opacity=.83),
            hovertemplate='%{customdata:,} rows<br>Longitude %{x:.1f} · Latitude %{y:.1f}<extra></extra>')
    xr,yr=[-180,180],[-60,86]
    if scope[3]!=ALL:
        pad=max(3,size*2)
        xr=[d.x.min()-pad,d.x.max()+pad];yr=[d.y.min()-pad,d.y.max()+pad]
    if play:
        end=(scope[2]-pd.Timedelta(microseconds=1)+pd.Timedelta(hours=5)).hour
        frames=[d[d.h==h][['x','y','n']].to_numpy().tolist() for h in range(end+1)]
        player()(key='timeplay_'+scope[0]+str(scope[1])+scope[3],data=dict(
            land=outlines(),bounds=list(map(float,[*xr,*yr])),frames=frames,peak=float(top)))
        st.caption('Drag the hour slider or press Play. Larger, warmer circles indicate more event rows on a fixed scale. Empty hours have no matching locations. Recent hours may be partial.')
    else:
        fig=go.Figure(data=[land(),layer(d)])
        fig.update_layout(height=510,margin=dict(l=10,r=10,b=10,t=10),dragmode='zoom',plot_bgcolor='#eff5f7',
            xaxis=dict(range=xr,showgrid=False,zeroline=False),yaxis=dict(range=yr,showgrid=False,zeroline=False,scaleanchor='x',scaleratio=1))
        chart(fig,'event_heatmap')
    csv(d.rename(columns={'h':'hour_pkt','x':'longitude','y':'latitude','n':'rows'}),'geographic_bins')
def network(scope):
    a,b=st.columns(2)
    kind=a.selectbox('Interaction class',['All interactions','Cooperation','Conflict'])
    count=b.slider('Strongest pairs',5,30,12)
    d=query(scope,"""select least(c1,c2) left_code,greatest(c1,c2) right_code,
      count(*) as records,countif(q in (1,2)) cooperation,countif(q in (3,4)) conflict
      from events where c1 is not null and c2 is not null and c1<>c2 and c1<>'' and c2<>''
      group by 1,2""")
    key={'All interactions':'records','Cooperation':'cooperation','Conflict':'conflict'}[kind]
    d=d[d[key]>0].sort_values([key,'left_code','right_code'],ascending=[False,True,True]).head(count)
    if d.empty:return st.info('No cross-country actor pairs with both country codes in this selection.')
    names=pd.read_csv(ROOT/'config/fips_iso.csv',keep_default_na=False).set_index('iso3').name.to_dict()
    nodes=sorted(set(d.left_code)|set(d.right_code))
    weights={n:int(d.loc[(d.left_code==n)|(d.right_code==n),key].sum()) for n in nodes}
    nodes.sort(key=weights.get,reverse=True)
    pos={n:(np.cos(i*2*np.pi/len(nodes)),np.sin(i*2*np.pi/len(nodes))) for i,n in enumerate(nodes)}
    fig=go.Figure()
    for _,r in d.iterrows():
        u,v=pos[r.left_code],pos[r.right_code]
        color=RED if r.conflict>r.cooperation else TEAL
        fig.add_scatter(x=[u[0],v[0]],y=[u[1],v[1]],mode='lines',line=dict(color=color,width=1+7*r[key]/d[key].max()),opacity=.65,hoverinfo='skip')
    fig.add_scatter(x=[pos[n][0] for n in nodes],y=[pos[n][1] for n in nodes],text=nodes,mode='markers+text',
        marker=dict(size=[10+19*np.sqrt(weights[n]/max(weights.values())) for n in nodes],color=BLUE),
        textposition=['top center' if pos[n][1]>=0 else 'bottom center' for n in nodes],
        hovertext=[f'{names.get(n,n)} · {weights[n]:,} rows in shown pairs' for n in nodes],hoverinfo='text')
    fig.update_layout(showlegend=False,height=490,xaxis=dict(visible=False,range=[-1.22,1.22]),yaxis=dict(visible=False,range=[-1.22,1.22]),margin=dict(t=5,b=5,l=5,r=5))
    st.caption('Undirected actor country pairs within the action location filter. Width shows selected volume. Red means more conflict than cooperation across all classes, teal means otherwise. These are coded interactions, not diplomatic assessments.')
    chart(fig,'country_network')
    for k in ['left_code','right_code']:d[k]=d[k].map(lambda v:names.get(v,v)+' ('+v+')')
    d.columns=['Actor country A','Actor country B','All rows','Cooperation','Conflict']
    st.dataframe(d,hide_index=True,width='stretch')
    csv(d,'actor_pairs')

def season(y,index):
    # Each target uses observations from one to three weeks earlier.
    features=pd.concat([y.reindex(index-pd.Timedelta(days=lag)).set_axis(index) for lag in (7,14,21)],axis=1)
    weekly=features.iloc[:,0]
    return features.median(axis=1).where(features.count(axis=1)>=2),weekly

def forecast_table(x,day,place):
    z=x[(x.pkt<pd.Timestamp(day)+pd.Timedelta(days=1)) & (x.hour_status=='final')]
    if place!=ALL:z=z[z.country==place]
    y=z.groupby('pkt').observed_events.sum().sort_index()
    if y.empty:return None
    end=y.index.max()
    if end.normalize()<pd.Timestamp(day)-pd.Timedelta(days=1):return None
    future=pd.date_range(end+pd.Timedelta(hours=1),periods=24,freq='h')
    train=pd.date_range(end-pd.Timedelta(hours=167),end,freq='h')
    pred,naive=season(y,train)
    back=pd.DataFrame({'Observed':y.reindex(train),'Seasonal median':pred,'Previous week':naive}).dropna()
    nxt,_=season(y,future)
    if nxt.isna().any() or len(back)<72:return None
    return y.tail(48),back,nxt

def forecast(x,day,place):
    res=forecast_table(x,day,place)
    if res is None:return st.info('Insufficient history. Select a later day with two prior weekly observations per hour and at least 72 backtest hours.')
    y,back,nxt=res
    err=(back.Observed-back['Seasonal median']).abs()
    baseline=(back.Observed-back['Previous week']).abs().mean()
    st.markdown('#### 24 hours after the last finalized hour')
    st.caption('Experimental projection of GDELT reporting volume. The forecast starts after the last finalized observation, so it can overlap provisional data. It cannot predict incidents.')
    a,b,c=st.columns(3)
    a.metric('Projected rows',f'{nxt.sum():,.0f}')
    b.metric('Median model MAE',f'{err.mean():,.1f}')
    c.metric('Last week MAE',f'{baseline:,.1f}')
    fig=go.Figure()
    fig.add_scatter(x=y.index,y=y,name='Final observations',line=dict(color=TEAL))
    fig.add_scatter(x=nxt.index,y=nxt,name='Forecast',line=dict(color=RED,dash='dot'),mode='lines+markers')
    fig.update_layout(height=305,xaxis_title='Islamabad time',yaxis_title='Event rows',margin=dict(t=5,l=5,r=5,b=10),legend=dict(orientation='h'))
    chart(fig,'volume_forecast')
    st.write(f'Each target uses the median at the same hour one, two and three weeks earlier, requiring at least two observations. Mean absolute error (MAE) uses {len(back)} matched hours in the trailing seven days. Lower is better.')
    if err.mean()>baseline:st.warning('The previous-week baseline had lower error in this window.')
    with st.expander('Backtest and hourly forecasts'):
        st.dataframe(back.rename_axis('Hour PKT'),width='stretch')
        st.dataframe(nxt.rename('Forecast').rename_axis('Hour PKT'),width='stretch')
        csv(back.rename_axis('Hour PKT').reset_index(),'backtest')
    csv(nxt.rename('Forecast').rename_axis('Hour PKT').reset_index(),'forecast')

def search(scope,roots,ticker,label):
    if ticker:
        st.caption('Newest reporting intervals in the selection · 30-second publication checks · times are PKT. These are GDELT event descriptions, not article headlines.')
        data=query(scope,"""select pkt,loc,category,a,b,area,url from events
        where regexp_matches(url,'^https?://','i')
        qualify row_number() over(partition by url order by pkt desc,eid)=1
        order by pkt desc,eid limit 20""")
        if data.empty:return st.info('No article links available.')
        data=categories(data,roots)
        from html import escape
        parts=[]
        for r in data.itertuples():
            line=f'{r.pkt:%H:%M}   {label(r.loc)}  /  {r.Category}  ·  {host(r.url)}'
            parts.append(escape(line))
        st.html("""<style>.gnitape{overflow:hidden;background:#10344a;color:#fff;padding:12px;border-radius:9px}
        .gnitape span{display:inline-block;white-space:nowrap;animation:gnirun 28s linear infinite}
        .gnitape:hover span,.gnitape:focus span{animation-play-state:paused}
        @keyframes gnirun{from{transform:translateX(0)}to{transform:translateX(-50%)}}
        @media(prefers-reduced-motion:reduce){.gnitape span{animation:none}.gnitape{overflow:auto}}</style>
        <div class="gnitape" tabindex="0"><span>"""+(' &nbsp; ◆ &nbsp; '.join(parts[:6])+' &nbsp; ◆ &nbsp; ')*2+'</span></div>')
        data['loc']=data['loc'].map(label)
        links(data.rename(columns={'pkt':'PKT','loc':'Location','area':'Place','a':'Actor 1','b':'Actor 2'}))
        return
    with st.form('advanced_search'):
        l,r=st.columns(2)
        term=l.text_input('Actor or organization name / code',max_chars=100)
        area=r.text_input('Place name',max_chars=100)
        domain=l.text_input('Publisher or URL contains',max_chars=120)
        category=r.selectbox('Category',['All',*roots])
        tone=l.selectbox('Tone',['All','Negative','Positive'])
        hrs=r.slider('Local hour range',0,23,(0,23))
        st.form_submit_button('Search events',type='primary')
    args=(term.strip(),area.strip(),domain.strip(),0 if category=='All' else roots.index(category)+1,tone,*hrs)
    d=query(scope,"""select pkt,loc,a,b,area,category,round(tone,2) as media_tone,url,eid,count(*) over() as hits
       from events where contains(lower(concat_ws(' ',a,b,id1,id2,c1,c2)),lower(?))
       and contains(lower(coalesce(area,'')),lower(?)) and contains(lower(coalesce(url,'')),lower(?))
       and (?=0 or try_cast(category as integer)=?)
       and case ? when 'Negative' then tone<0 when 'Positive' then tone>0 else true end
       and hour(pkt) between ? and ? order by pkt desc,eid limit 300""",args[:4]+args[3:])
    if d.empty:return st.info('No matching events. Broaden the search or choose another date.')
    st.write(f"Showing {len(d)} of {int(d.hits.iloc[0]):,} matching rows. Search covers metadata, not article bodies.")
    d=categories(d.drop(columns='hits'),roots)
    d['loc']=d['loc'].map(label)
    d=d.rename(columns={'pkt':'Time PKT','loc':'Location','a':'Actor 1','b':'Actor 2','area':'Place','eid':'Event ID'})
    links(d)
    csv(d,'search_results')

def profile(x,day,place,options,label):
    valid=[v for v in options if v!='Unknown']
    if not valid:return st.info('No named countries in this grid.')
    code=st.selectbox('Profile location',valid,index=valid.index(place) if place in valid else valid.index('PK') if 'PK' in valid else 0,format_func=label,key='profile_'+place)
    z=x[(x.country==code)&(x.hour_status=='final')&(x.pkt<pd.Timestamp(day)+pd.Timedelta(days=1))].copy()
    if z.empty:return st.info('No finalized observations to profile.')
    y=z.groupby(z.pkt.dt.normalize()).agg(Events=('observed_events','sum'),Hours=('pkt','size'),Conflict=('conflict','sum'),Total=('classified','sum'),Tone=('tone_sum','sum'),Measured=('events_with_tone','sum'))
    y=y[y.Hours==24].tail(28).copy()
    if y.empty:return st.info('No complete Islamabad days for this location yet.')
    y['Conflict %']=100*y.Conflict/y.Total.replace(0,np.nan)
    y['Mean tone']=y.Tone/y.Measured.replace(0,np.nan)
    st.markdown('#### '+label(code))
    st.caption(f'{len(y)} most recent complete days through {y.index.max():%d %b %Y} · PKT')
    a,b,c=st.columns(3)
    a.metric('Total rows',f'{int(y.Events.sum()):,}')
    b.metric('Median per day',f'{y.Events.median():,.1f}')
    c.metric('Busiest day',y.Events.idxmax().strftime('%d %b') if y.Events.sum() else '—')
    metric=st.radio('Profile measure',['Events','Conflict %','Mean tone'],horizontal=True)
    fig=go.Figure(go.Scatter(x=y.index,y=y[metric],mode='lines+markers',line=dict(color=TEAL,width=2.5)))
    fig.update_layout(height=310,yaxis_title=metric,margin=dict(l=10,r=10,t=28,b=10))
    chart(fig,'country_profile')
    shown=y[['Events','Conflict %','Mean tone']].rename_axis('Day PKT').reset_index()
    st.dataframe(shown.round({'Conflict %':2,'Mean tone':2}),hide_index=True,width='stretch',height=230)
    csv(shown,'country_profile')

def diversity(scope):
    urls=query(scope,"""select url,count(*) n from events where url is not null group by url""")
    urls['host']=urls.url.map(host)
    urls=urls[urls.host.ne('')]
    if urls.empty:return st.info('No valid source URLs in this selection.')
    counts=urls.groupby('host').agg(articles=('url','size'),records=('n','sum')).sort_values('articles',ascending=False)
    shares=counts.articles/len(urls)
    counts['URL share %']=100*shares
    a,b,c=st.columns(3)
    a.metric('Distinct hosts',f'{len(counts):,}')
    b.metric('Top five URL share',f'{shares.head(5).sum():.1%}')
    c.metric('Effective hosts',f'{1/(shares**2).sum():.1f}')
    st.caption(f'{len(urls):,} distinct URLs cover {urls.n.sum():,} of {scope[-1]:,} rows. Effective hosts is the reciprocal sum of squared URL shares. Hostnames can share ownership or syndicated text. Concentration alone cannot establish bias.')
    top=counts.head(12).iloc[::-1]
    fig=go.Figure(go.Bar(x=top.articles,y=top.index,orientation='h',marker_color=TEAL))
    fig.update_layout(height=370,xaxis_title='Distinct URLs',margin=dict(t=5,l=5,b=5,r=5),yaxis=dict(automargin=True))
    chart(fig,'source_diversity')
    counts=counts.reset_index().rename(columns={'host':'Host','articles':'Distinct URLs','records':'Event rows'})
    st.dataframe(counts.round(2),hide_index=True,width='stretch',height=250)
    csv(counts,'source_diversity')

def render(mode,day,place,options,snap,rows,scores,path,stamp,roots,label,filters=None,selected=None):
    tool=st.selectbox('Intelligence tool',TOOLS,key='intelligence_tool')
    lo=pd.Timestamp(day)-pd.Timedelta(hours=5)
    hi=min(lo+pd.Timedelta(days=1),pd.Timestamp(snap['latest_event_utc'])+pd.Timedelta(seconds=1))
    version=snap['version']
    if filters:
        lo=filters[0]
        hi=filters[1]+pd.Timedelta(seconds=1)
        version=(version,filters)
        if tool==TOOLS[9] and (lo+pd.Timedelta(hours=5)).date()!=pd.Timestamp(day).date():
            st.caption('Playback groups the selected days by hour of day in PKT.')
            hi=pd.Timestamp(day)+pd.Timedelta(hours=19)
    scope=(mode,lo,hi,place,version,int(rows.observed_events.sum()))
    if not filters:st.caption(f"{mode.title()}  ·  {day} PKT  ·  {label(place) if place!=ALL else 'Worldwide'}")
    if tool in [TOOLS[1],TOOLS[4],TOOLS[7]]:
        x=timeline(path,stamp) if selected is None else selected
        if filters:st.caption('Uses finalized hours within the selection only. Choose a longer period for historical baselines or forecasting.')
        if tool==TOOLS[1]:watch(x,day,place,label)
        elif tool==TOOLS[4]:forecast(x,day,place)
        else:profile(x,day,place,[place] if filters and place!=ALL else options,label)
        return
    if not scope[-1]:return st.info('No event rows for this selection.')
    try:
        if tool==TOOLS[0]:briefing(scope,rows,scores,roots,label)
        elif tool in (TOOLS[2],TOOLS[9]):atlas(scope,tool==TOOLS[9])
        elif tool==TOOLS[3]:network(scope)
        elif tool in (TOOLS[5],TOOLS[6]):search(scope,roots,tool==TOOLS[6],label)
        else:diversity(scope)
    except (FileNotFoundError,duckdb.IOException,RuntimeError) as exc:
        st.warning('Source evidence is unavailable or awaiting reconciliation. Check Pipeline health and retry after publication.')
        print('Intelligence evidence unavailable',exc)


