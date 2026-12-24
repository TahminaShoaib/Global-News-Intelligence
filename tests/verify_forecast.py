"""Rolling-origin complete historical day tests. Each forecast is frozen before reading its targets."""
from pathlib import Path
import sys
import pandas as pd
import numpy as np
root=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/'dashboard'))
from advanced_intelligence import forecast_table,ALL
data=pd.read_parquet(root/'data/streaming/live/gold/country_hour.parquet',columns=['country','hour_utc','hour_status','observed_events'])
data['pkt']=data.hour_utc+pd.Timedelta(hours=5)
data=data[(data.hour_status=='final')&(data.pkt<'2026-12-17')]
out=[]
for place in (ALL,'PK'):
    frame=data if place==ALL else data[data.country.eq(place)]
    truth=frame.groupby('pkt').observed_events.sum()
    for day in pd.date_range('2026-12-03','2026-12-16'):
        past=frame[frame.pkt<day]
        latest,back,projection=forecast_table(past,day-pd.Timedelta(days=1),place)
        assert latest.index.max()<day and projection.index.min()==day and len(projection)==24
        for t,p in projection.items():
            ref=np.median([truth.loc[t-pd.Timedelta(days=l)] for l in (7,14,21)])
            assert ref==p
            out.append(dict(scope=place,target_pkt=t,observed=truth.loc[t],projection=p,weekly=truth.loc[t-pd.Timedelta(days=7)]))
report=pd.DataFrame(out)
for k in ['projection','weekly']:report[k+'_absolute_error']=(report[k]-report.observed).abs()
print(report.groupby('scope')[['projection_absolute_error','weekly_absolute_error']].mean())
report.to_csv(root/'reports/experiments/forecast_backtest_pkt.csv',index=False)
print('PASS',len(report))
