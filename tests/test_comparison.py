from pathlib import Path
from streamlit.testing.v1 import AppTest
import sys
root=Path(__file__).resolve().parents[1]
app=root/'dashboard'/(sys.argv[1] if len(sys.argv)>1 else 'app.py')
a=AppTest.from_file(str(app),default_timeout=90)
def check():
    a.run()
    assert not a.exception,a.exception
    print([v.value for v in a.metric], [w.value[:85] for w in a.warning],flush=True)
def segment(key,v):
    a.segmented_control(key=key).set_value(v)
    check()
check()
assert a.metric
segment('map_metric','Global share')
a.selectbox(key='date_live').select('2026-12-08')
check()
assert a.metric[0].value=='114,495'  # Dec 7 19:00 through Dec 8 18:59 UTC
assert a.selectbox(key='date_live').label=='Islamabad date (PKT)'
assert any('PKT' in c.value for c in a.caption)
a.selectbox(key='place_live').select('PK')
check()
assert 0<int(a.metric[0].value.replace(',',''))<114495
segment('view','Media & events')
segment('view','Anomaly explorer')
a.selectbox(key='place_live').select('All locations')
check()
if len(a.selectbox)>2:
    for label in ['Count spikes · logistic','New spikes only']:
        a.selectbox(key='detector').select(label)
        check()
        frame=a.dataframe[-1].value
        assert len(frame)>0 and frame.spike_alert.all()
        if label=='New spikes only':assert not (frame.robust_alert|frame.isolation_alert).any()
    a.selectbox(key='detector').select('Isolation Forest')
    check()
segment('view','Pipeline health')
segment('source','Replay')
assert a.metric[0].value=='1,676' and a.metric[4].value not in ['0','1']
segment('view','Overview')
segment('view','Media & events')
segment('view','Anomaly explorer')
segment('source','Live')
print('PASS')
