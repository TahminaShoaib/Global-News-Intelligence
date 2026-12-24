"""Test the bytes produced by the dashboard brief and source-link guard."""
from pathlib import Path
import ast
import pandas as pd
from io import BytesIO
from zoneinfo import ZoneInfo
from urllib.parse import urlsplit
import json
root=Path(__file__).resolve().parents[1]
tree=ast.parse((root/'dashboard/app.py').read_text(encoding='utf8'))
scope=dict(pd=pd,BytesIO=BytesIO,PKT=ZoneInfo('Asia/Karachi'),ALL='All locations',TEAL='#087f79',AMBER='#e59839',label=lambda s:s,urlsplit=urlsplit)
tree.body=[f for f in tree.body if isinstance(f,ast.FunctionDef) and f.name in ('briefing','when','safe_host')]
exec(compile(tree,'dashboard/app.py','exec'),scope)
assert scope['safe_host']('https://www.example.org/path')=='example.org'
for url in ['javascript:alert(1)','data:text/plain,sample','file:///test','https://fake@bad.example','https://[invalid']:
    assert not scope['safe_host'](url)
for mode in ['live','replay']:
    base=root/'data/streaming'/mode/'gold'
    filt=[('hour_utc','>=',pd.Timestamp('2026-12-07 19:00')),('hour_utc','<',pd.Timestamp('2026-12-08 19:00'))]
    rows=pd.read_parquet(base/'country_hour.parquet',filters=filt)
    scores=pd.read_parquet(base/'count_spikes.parquet',filters=filt).merge(pd.read_parquet(base/'anomaly_scores.parquet',filters=filt),on=['hour_utc','country']) if mode=='live' else None
    data=scope['briefing']('2026-12-08','All locations',rows,scores,mode,json.loads((base/'snapshot.json').read_text()))
    assert data.startswith(b'%PDF') and data.rstrip().endswith(b'%%EOF') and len(data)>1800
    print('PASS',mode,len(data),'bytes')
