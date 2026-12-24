"""Visual shell, dark-mode charts, and high-resolution export settings."""
from pathlib import Path
import sys,json
from streamlit.testing.v1 import AppTest
root=Path(__file__).resolve().parents[1]
app=root/'dashboard'/(sys.argv[1] if len(sys.argv)>1 else 'app.py')
a=AppTest.from_file(str(app),default_timeout=160)
def verify():
    a.run()
    assert not a.exception and not a.error,a.exception
    print(a.segmented_control(key='view').value,a.toggle(key='gni_dark').value,len(a.get('plotly_chart')),flush=True)
    for plot in a.get('plotly_chart'):
        config=json.loads(plot.proto.config)
        png=config['toImageButtonOptions']
        assert png['format']=='png' and png['width']*png['scale']==3000 and png['height']*png['scale']==1700
        chart=json.loads(plot.proto.spec)
        assert chart['layout']['paper_bgcolor']==('#14283b' if a.toggle(key='gni_dark').value else '#ffffff')
verify()
assert len(a.sidebar.segmented_control)==1
a.selectbox(key='date_live').select('2026-12-08')
a.selectbox(key='place_live').select('PK')
a.toggle(key='gni_dark').set_value(True)
verify()
assert a.metric[0].value=='3,021'
for v in ['Historical trends','Media & events','ML performance','Intelligence']:
    a.segmented_control(key='view').set_value(v)
    verify()
for tool in ['Country network','24-hour forecast','Event heatmap','Country profile','Source diversity']:
    a.selectbox(key='intelligence_tool').select(tool)
    verify()
    assert a.get('plotly_chart')
a.toggle(key='gni_dark').set_value(False)
a.segmented_control(key='view').set_value('Overview')
verify()
assert a.metric[0].value=='3,021'
print('PASS design')
