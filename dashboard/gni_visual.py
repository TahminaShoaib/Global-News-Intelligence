"""Local theme, presentation and publication-quality chart tools for Streamlit."""
from pathlib import Path
from base64 import b64encode
import streamlit as st
import plotly.graph_objects as go
from html import escape
HERE=Path(__file__).resolve().parent
VIEWS=['Overview','Intelligence','News feed','Historical trends','Media & events','Anomaly explorer','ML performance','Pipeline health','Reports']
ICONS=['dashboard','psychology','newspaper','monitoring','pie_chart','radar','model_training','ecg_heart','description']
LOGO='<img alt="" width="48" height="48" src="data:image/svg+xml;base64,'+b64encode((HERE/'gni_logo.svg').read_bytes()).decode('ascii')+'">'
CSS=(HERE/'gni_style.css').read_text(encoding='utf8')
DARK="""<style>
[data-testid=stMain] [data-baseweb=select]>div,[data-testid=stMain] [data-baseweb=input],[data-testid=stMain] input,[data-testid=stMain] textarea,[data-testid=stMain] [data-baseweb=base-input],[data-testid=stMain] [role=radio]{
background:#182e42!important;color:#edf6ff!important;border-color:#365266!important;-webkit-text-fill-color:#edf6ff}
[data-testid=stMain] [data-baseweb=select] svg{fill:#c6dce9}
[data-testid=stMain] [role=radio][aria-checked=true]{background:#18564f!important;border-color:#5cd9c0!important}
[data-testid=stMain] [data-testid=stAlert]{color:#152e43;background:#cfe2f2}
[data-testid=stMain] [data-testid=stAlert] [data-baseweb=notification]{background:transparent;color:#152e43}
[data-testid=stMain] [data-testid=stDataFrame] canvas{filter:invert(.92) hue-rotate(180deg)}
[data-testid=stMain] [data-testid=stWidgetLabel],[data-testid=stMain] details summary,[data-testid=stHeader] button,[data-testid=stSidebarCollapsedControl] button{color:#e4eef6}
[data-testid=stMain] [data-testid=stMarkdownContainer] code{color:#dbefff;background:#203c51}
[data-testid=stMain] [data-testid=stForm]{border-color:#35506a}
[data-testid=stMain] [data-testid=stBaseButton-secondary] svg{fill:currentColor}
[data-testid=stMain] [data-testid=stMetric] [data-testid=stIconMaterial]{color:#64dfc5}
</style>"""
def dark():
    return bool(st.session_state.get('gni_dark',False))

def navigation():
    with st.sidebar:
        st.html('<div class="brand">'+LOGO+'<div>Global News<br>Intelligence</div></div><div class="navlabel">Workspace</div>')
        view=st.segmented_control('View',VIEWS,default='Overview',key='view',required=True,width='stretch',label_visibility='collapsed',
            format_func=lambda s:f':material/{ICONS[VIEWS.index(s)]}: {s}')
        st.divider()
        st.toggle('Dark mode',key='gni_dark')
        st.html('<div class="sidehint">GDELT Events &nbsp; / &nbsp; Islamabad<br>Pakistan Standard Time · UTC+05:00</div>')
    colors=['#0d1c2b','#14283b','#f0f6fc','#b2c7d9','#2e485e','#5de1cb','#164942','#68e0bd','#ffcb7d','#ff9b9b'] if dark() else ['#f3f6f9','#ffffff','#122e43','#50677a','#dbe4ea','#08746c','#e4f6f3','#08705d','#90550b','#aa3740']
    css=CSS
    for token,value in zip('BG CARD INK MUTED RULE ACCENT TINT GOOD WARN BAD'.split(),colors):
        css=css.replace('__'+token+'__',value)
    st.html(css+(DARK if dark() else ''))
    return view

@st.cache_resource
def present_control():
    return st.components.v2.component('gni_presentation',html="""<button type="button"><svg width="16" height="16" viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="2"><path d="M2 7V2H7M13 2H18V7M18 13V18H13M7 18H2V13"/></svg><span>Present</span></button>""",
        css="""button{padding:9px 15px;font:600 14px system-ui;border:1px solid #168c85;background:#08776e;color:#fff;border-radius:9px;display:flex;align-items:center;gap:9px;cursor:pointer;margin-left:auto}
        button:hover{background:#075c55}button:focus-visible{outline:2px solid #ec9d32;outline-offset:-3px}""",
        js="""export default function({parentElement}){
        const doc=parentElement.ownerDocument || document, root=doc.documentElement;
        const button=parentElement.querySelector('button'), title=button.querySelector('span');
        const active=()=>root.classList.contains('gni-present');
        function paint(on){
          root.classList.toggle('gni-present',on);
          title.textContent=on?'Exit presentation':'Present';
          button.setAttribute('aria-pressed',String(on));
          button.title=on?'Exit presentation (Esc)':'Present this view in full screen';
        }
        function leave(){
          paint(false);
          if(doc.fullscreenElement===root)doc.exitFullscreen().catch(()=>{});
        }
        function sync(){if(!doc.fullscreenElement)paint(false)}
        function key(e){if(e.key==='Escape'&&active())leave()}
        button.onclick=()=>{
          if(active()){leave();return}
          paint(true);
          if(root.requestFullscreen && doc.fullscreenEnabled)root.requestFullscreen().catch(()=>{paint(true)});
        };
        paint(active());
        doc.addEventListener('fullscreenchange',sync);
        doc.addEventListener('keydown',key);
        return ()=>{doc.removeEventListener('fullscreenchange',sync);doc.removeEventListener('keydown',key)}
        }""")

def title(view):
    with st.container(key='head'):
        a,b=st.columns([4,1.3],vertical_alignment='center')
        with a:
            st.html(
                '<div class="eyebrow">Global News Intelligence &nbsp; / &nbsp; GDELT</div>'
                f'<div class="titleline">{escape(view)}</div>'
                '<div style="display:flex;flex-wrap:wrap;gap:.15rem 1rem;font-size:.9rem;line-height:1.5;color:var(--g-muted)">'
                '<strong style="color:var(--g-accent)">Big Data Course Project</strong>'
                '<span>Students &middot; <span style="color:var(--g-text)">Tahmina, Hezber and Haseeb</span></span>'
                '</div>'
            )
        with b:present_control()(key='present_mode')

def status(mode,issues,day,place,scored,counts):
    if mode=='replay':kind,state='watch','Replay'
    elif issues:kind,state='bad','Check pipeline'
    else:kind,state='good','Live feed'
    gap=int(counts.get('gap',0))
    pending=int(counts.get('provisional',0))
    st.html(f"""<div class="statusline"><span class="badge {kind}">{state}</span>
        <strong>{escape(place)} · {escape(day)}</strong>
        <span>{int(counts.get('final',0))} final hours</span><span class="{'watch' if pending else 'good'}">{pending} provisional</span>
        <span class="{'bad' if gap else 'good'}">{gap} gaps</span><span>{scored:,} scored country-hours</span></div>""")

def chart(fig,name,*,selection=False,key=None):
    """Use the Plotly modebar for high resolution PNG output without an image server."""
    ink='#dce9f6' if dark() else '#263e54'
    paper='#14283b' if dark() else '#ffffff'
    grid='#304960' if dark() else '#e5edf3'
    fig.update_layout(paper_bgcolor=paper,plot_bgcolor=paper,font=dict(color=ink,family='Arial, sans-serif',size=13),
        hoverlabel=dict(bgcolor=paper,font_color=ink,bordercolor=grid),
        legend_bgcolor='rgba(0,0,0,0)',modebar=dict(color=ink,activecolor='#19ae99',bgcolor='rgba(0,0,0,0)'))
    fig.update_xaxes(gridcolor=grid,zerolinecolor=grid,automargin=True)
    fig.update_yaxes(gridcolor=grid,zerolinecolor=grid,automargin=True)
    if dark():
        for tr in fig.data:
            if tr.type in ('scatter','scattergl') and tr.line.color=='#087f79':tr.line.color='#4cd1ba'
            if tr.marker.color is not None and isinstance(tr.marker.color,str) and tr.marker.color=='#087f79':tr.marker.color='#39b7a5'
    opts=dict(displaylogo=False,displayModeBar=True,responsive=True,modeBarButtonsToRemove=['lasso2d','select2d'],
        toImageButtonOptions=dict(format='png',filename='GNI_'+name,width=1500,height=850,scale=2))
    return st.plotly_chart(fig,width='stretch',theme=None,key=key,config=opts,
        on_select=selection if callable(selection) else ('rerun' if selection else 'ignore'),selection_mode='points')

