from pathlib import Path
from streamlit.testing.v1 import AppTest
import sys
root=Path(__file__).resolve().parents[1]
app=root/'dashboard'/(sys.argv[1] if len(sys.argv)>1 else 'app.py')
a=AppTest.from_file(str(app),default_timeout=140)
def check(name):
    a.run()
    if a.exception:print(a.exception[0].message,flush=True)
    assert not a.exception and not a.error,name
    assert not any('Source evidence is unavailable' in x.value for x in a.warning)
    print(name,[m.value for m in a.metric][5:],[len(d.value) for d in a.dataframe],len(a.get('plotly_chart')),flush=True)
check('startup')
a.selectbox(key='date_live').select('2026-12-08')
a.segmented_control(key='view').set_value('Intelligence')
check('brief')
assert a.get('download_button')
tools=a.selectbox(key='intelligence_tool').options
for i,key in enumerate(tools[1:],1):
    a.selectbox(key='intelligence_tool').select(key)
    check(key)
    if i in (2,3,4,8):assert a.get('plotly_chart'),key
    if i==9:assert a.get('download_button') and any('slider' in c.value for c in a.caption)
    if i in (1,3,5,6,7,8):assert a.dataframe,key
    if i==5:
        a.text_input[0].set_value('PAKISTAN')
        a.button[-1].click()
        check('filtered')
        assert len(a.dataframe[0].value)
a.selectbox(key='place_live').select('PK')
for i in (0,4,2,3,8):
    a.selectbox(key='intelligence_tool').select(tools[i])
    check('PK '+tools[i])
a.selectbox(key='date_live').select('Latest')
a.selectbox(key='intelligence_tool').select(tools[6])
check('ticker')
a.segmented_control(key='source').set_value('Replay')
check('replay')
a.selectbox(key='intelligence_tool').select(tools[4])
check('replay forecast')
assert a.info and 'Insufficient history' in a.info[-1].value
print('PASS advanced')
