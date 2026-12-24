"""Verify the latest complete publication, counts and PKT labels through Streamlit."""
from pathlib import Path
import sqlite3,json
import pandas as pd
from streamlit.testing.v1 import AppTest
root=Path(__file__).resolve().parents[1]
def read(name):return json.loads((root/name).read_text())
snap=read('data/streaming/live/gold/snapshot.json')
sample=snap['freshness']['samples'][-1]
key=sample['interval']
def scalar(path,sql):
    with sqlite3.connect((root/'checkpoints'/path).as_uri()+'?mode=ro',uri=True) as c:
        return c.execute(sql,(key,)).fetchone()[0]
n=scalar('gdelt_events/ledger.sqlite','select rows from exports where interval_utc=?')
assert n>0 and n==scalar('silver/live/sink.sqlite','select count(*) from accepted where file_id=?')
assert not snap['unconfirmed']
t=pd.Timestamp(key)
published=pd.Timestamp(sample['first_gold_utc'])
verified=pd.Timestamp(sample['verified_utc']).tz_convert('UTC').tz_localize(None)
assert verified<=published and round((published-t).total_seconds()/60,3)==sample['minutes']
local=t.tz_localize('UTC').tz_convert('Asia/Karachi')
a=AppTest.from_file(str(root/'dashboard/app.py'),default_timeout=90).run()
assert not a.exception
assert any('Latest source '+local.strftime('%d %b %Y · %H:%M') in x.value for x in a.caption)
a.segmented_control(key='view').set_value('Pipeline health')
a.run()
assert not a.exception
table=next(f.value for f in a.dataframe if 'Interval PKT' in f.value.columns)
assert table.iloc[0]['Interval PKT']==local.strftime('%d %b %Y · %H:%M')
print(table.head(1).to_string(index=False))
print('PASS',n,'events',round((published-verified).total_seconds(),2),'seconds from verification to first Gold')
