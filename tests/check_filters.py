from streamlit.testing.v1 import AppTest
from pathlib import Path
import sys
root=Path(__file__).resolve().parents[1]
a=AppTest.from_file(str(root/'dashboard'/sys.argv[1]),default_timeout=180)
def check():
    a.run()
    assert not a.exception and not a.error,a.exception
    print([v.value for v in a.metric[:5]],flush=True)
check()
a.selectbox(key='of_period').select('Last 15 minutes')
check()
a.selectbox(key='of_period').select('Last 24 hours')
a.selectbox(key='of_region').select('Asia')
a.selectbox(key='of_tone').select('Negative')
a.multiselect(key='of_types').select('19 · Fight')
a.multiselect(key='of_classes').select('Material conflict')
check()
assert a.metric[0].value==a.metric[4].value
a.toggle(key='of_articles').set_value(True)
check()
assert (a.dataframe[-1].value.Tone<=-1).all()
a.multiselect(key='of_classes').set_value(['Verbal cooperation'])
check()
assert not a.metric
next(b for b in a.button if b.label=='Reset filters').click()
check()
assert a.selectbox(key='of_period').value=='Selected day'
print('PASS')
