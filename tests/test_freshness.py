import sys
from pathlib import Path
import pandas as pd
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src/analytics'))
from refresh_gold import freshness

def test_freshness():
    t=pd.Timestamp('2026-12-17 19:00')
    keys=['20261217184500','20261217190000','20261217191500']
    verified={k:str(t) for k in keys}
    coverage={pd.Timestamp(k):True for k in keys}
    coverage[t]=False
    old={'latest_event_utc':'2026-12-17 18:45:00'}
    f=freshness(old,coverage,verified,t+pd.Timedelta(minutes=12))
    assert [r['minutes'] for r in f['samples']]==[-3]
    coverage[t]=True
    f=freshness({'freshness':f},coverage,verified,t+pd.Timedelta(minutes=23))
    assert [r['minutes'] for r in f['samples']]==[23,-3]
    assert not freshness({'freshness':f},coverage,verified,t+pd.Timedelta(hours=25))['samples']
    assert t.tz_localize('UTC').tz_convert('Asia/Karachi').strftime('%F %T')=='2026-12-18 00:00:00'
if __name__=='__main__':
    test_freshness()
    print('PASS freshness, deduplication, aging and midnight')
