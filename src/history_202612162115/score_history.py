"""Country count anomalies. Model fitted only on Nov 9 through Dec 8 UTC."""
from pathlib import Path
import json,joblib,sklearn
import pandas as pd
import numpy as np
from sklearn.ensemble import IsolationForest
base=Path('data/history_202612162115')
gold=base/'gold'
data=pd.concat([pd.read_parquet(p) for p in sorted(gold.glob('hourly/*/part-*.parquet'))])
hours=pd.date_range('2026-11-09','2026-12-16 20:00',freq='h')
split=pd.Timestamp('2026-12-09')
counts=data.loc[data.complete_hour & data.action_country_code.notna()].pivot(
    index='hour_utc',columns='action_country_code',values='recorded_events')
assert list(counts.index)==list(hours)
counts=counts.fillna(0).astype('int64')
train=counts.loc[counts.index<split]
med=train.median()
mad=(train-med).abs().median()
scale=(1.4826*mad).where(mad>0,np.sqrt(med)).clip(lower=1)
baseline=pd.DataFrame(dict(baseline_median=med,baseline_scale=scale,active_hours=train.gt(0).sum()))
baseline['eligible']=baseline.active_hours.ge(270) # same 6/16 active fraction as the pilot
grid=counts.stack().rename('observed_events').reset_index().join(baseline,on='action_country_code')
grid['period']=np.where(grid.hour_utc<split,'training','holdout')
def normalized(x):
    return ((x.observed_events-x.baseline_median)/x.baseline_scale).where(x.eligible)
fit=grid.loc[grid.eligible & grid.period.eq('training')]
forest=IsolationForest(n_estimators=200,contamination=.05,random_state=42,n_jobs=1)
forest.fit(normalized(fit).to_numpy().reshape(-1,1))
model=base/'model'
model.mkdir(exist_ok=True)
joblib.dump(dict(forest=forest,baseline=baseline,cutoff_utc=str(split),sklearn=sklearn.__version__),model/'isolation_forest.joblib')
forest=joblib.load(model/'isolation_forest.joblib')['forest']
def score(x):
    x=x.copy()
    x['robust_z']=normalized(x)
    x['isolation_score']=np.nan
    x.loc[x.eligible,'isolation_score']=-forest.decision_function(x.loc[x.eligible,['robust_z']].to_numpy())
    x['robust_alert']=x.robust_z.ge(3.5)
    x['isolation_alert']=x.isolation_score.gt(0)
    x['reason']=np.select([~x.eligible,x.robust_alert & x.isolation_alert,x.robust_alert,x.isolation_alert],
        ['Insufficient history','Both detectors','High count','Unusual count'],default='Within thresholds')
    return x
grid=score(grid)
hold=grid.loc[grid.period.eq('holdout')]
assert hold.hour_utc.nunique()==189 and not hold.loc[hold.eligible,'isolation_score'].isna().any()
controls=hold.loc[hold.eligible & ~hold.robust_alert & ~hold.isolation_alert].sample(frac=1,random_state=42)
sp=controls.drop_duplicates('action_country_code').head(100).copy()
sp['original_events']=sp.observed_events
sp['injected_events']=np.ceil(8*sp.baseline_scale).astype('int64')
sp['observed_events']+=sp.injected_events
sp=score(sp)
sp.to_parquet(gold/'synthetic_spikes.parquet',index=False)
for day,part in grid.groupby(grid.hour_utc.dt.strftime('%Y-%m-%d')):
    folder=gold/'alerts'/('day='+day)
    folder.mkdir(exist_ok=True,parents=True)
    part.to_parquet(folder/'alerts.parquet',index=False)
report=dict(training_hours=len(train),holdout_hours=hold.hour_utc.nunique(),eligible=int(baseline.eligible.sum()),
            countries=len(baseline),holdout_scored=int(hold.eligible.sum()),robust_flags=int(hold.robust_alert.sum()),
            isolation_flags=int(hold.isolation_alert.sum()),spikes=len(sp),robust_hits=int(sp.robust_alert.sum()),
            isolation_hits=int(sp.isolation_alert.sum()),partial_hour_excluded='2026-12-16 21:00 UTC')
print(report)
(base/'model_metrics.json').write_text(json.dumps(report,indent=2))
