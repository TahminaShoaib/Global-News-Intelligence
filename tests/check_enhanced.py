"""Integration checks for the eight dashboard views and source reconciliation."""
import sys
from pathlib import Path
from streamlit.testing.v1 import AppTest
root=Path(__file__).resolve().parents[1]
app=root/'dashboard'/(sys.argv[1] if len(sys.argv)>1 else 'app.py')
a=AppTest.from_file(str(app),default_timeout=100)
def check(view=None):
    if view:a.segmented_control(key='view').set_value(view)
    a.run()
    assert not a.exception,a.exception
    assert not a.error,a.error
    print(view or 'Refresh',[x.value[:65] for x in a.warning],flush=True)
check()
a.selectbox(key='date_live').select('2026-12-08')
a.selectbox(key='place_live').select('PK')
check('News feed')
assert any('Article' in x.value for x in a.dataframe)
assert a.dataframe[0].value.Location.str.contains('Pakistan').all()
assert a.dataframe[0].value['Reported PKT'].dt.strftime('%Y-%m-%d').eq('2026-12-08').all()
a.text_input[0].set_value('no-source-8459217-xxx')
check()
assert not a.dataframe
check('Historical trends')
assert len(a.dataframe[0].value)>1
check('ML performance')
assert len(a.dataframe[0].value)==4
check('Reports')
assert a.get('download_button')
a.selectbox(key='place_live').select('All locations')
check('Anomaly explorer')
a.selectbox(key='detector').select('Count spikes · logistic')
check()
a.toggle[0].set_value(True)
check()
assert any('Article' in x.value for x in a.dataframe)
check('Pipeline health')
check('Media & events')
a.selectbox(key='date_live').select('Latest')
check('News feed')
assert any('Article' in x.value for x in a.dataframe)
a.segmented_control(key='source').set_value('Replay')
check()
assert any('Article' in x.value for x in a.dataframe)
check('Reports')
check('Overview')
print('PASS enhanced')
