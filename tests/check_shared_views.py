from streamlit.testing.v1 import AppTest
from pathlib import Path
import sys
a=AppTest.from_file(str(Path('dashboard')/sys.argv[1]),default_timeout=150)
def run(v):
    if v:a.segmented_control(key='view').set_value(v)
    a.run()
    print(v,[m.value for m in a.metric[:2]], [e.value for e in a.exception], [w.value[:70] for w in a.warning],flush=True)
    assert not a.exception and not a.error
run(None)
a.selectbox(key='date_live').select('2026-12-08')
a.selectbox(key='of_period').select('Last 7 days')
a.selectbox(key='of_region').select('Asia')
a.selectbox(key='of_tone').select('Negative')
a.multiselect(key='of_classes').select('Material conflict')
a.multiselect(key='of_types').select('19 · Fight')
a.selectbox(key='place_live').select('PK')
run('Overview')
n=a.metric[0].value
for v in ['Media & events','Historical trends','Reports','News feed','Anomaly explorer','ML performance','Pipeline health','Intelligence','Overview']:
    run(v)
    assert a.metric[0].value==n and a.selectbox(key='place_live').value=='PK'
    if v=='News feed':assert len(a.dataframe)
    if v=='Historical trends':assert a.dataframe[-1].value.Events.sum()==int(n.replace(',',''))
print('PASS')
