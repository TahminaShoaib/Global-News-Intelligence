"""GDELT country-hour anomaly detection, UTC. Only final eligible rows are scored."""
import hashlib,json
from pathlib import Path
import numpy as np
import pandas as pd
from sklearn.impute import SimpleImputer
from sklearn.ensemble import IsolationForest
from sklearn.pipeline import Pipeline
from sklearn.metrics import precision_recall_fscore_support,average_precision_score

ROOT=Path(__file__).resolve().parents[2]
GOLD=ROOT/'data/streaming/live/gold'
VERSION='events_v1_20261109'
MODEL=ROOT/'models'/VERSION
STATE=ROOT/'checkpoints/scoring'
START,VAL,TEST,END=map(pd.Timestamp,['2026-11-09','2026-11-27','2026-12-03','2026-12-09'])
FEATURES=['log_event_count','global_share','avg_tone','conflict_share','article_mean','source_mean',
          'log_lag_1h','log_lag_24h','change_1h','change_24h','robust_z','hour_sin','hour_cos','weekday_sin','weekday_cos']

def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()

def write_json(path,data):
    tmp=path.with_suffix('.tmp')
    tmp.write_text(json.dumps(data,indent=2,default=str,allow_nan=False),encoding='utf8')
    tmp.replace(path)

def load():
    p=GOLD/'country_hour.parquet'
    sig=sha(p)
    d=pd.read_parquet(p)
    if sig!=sha(p): raise RuntimeError('Gold changed during read. Retry next cycle.')
    x=d.loc[d.eligible_for_scoring].copy()
    if x.empty or not (x.complete_hour & x.hour_status.eq('final') & x.country.ne('Unknown')).all():
        raise ValueError('Invalid scoring eligibility')
    if x.duplicated(['country','hour_utc']).any(): raise ValueError('Duplicate country-hour')
    return x,sig

def features(d):
    x=d.copy()
    x['log_event_count']=np.log1p(x.event_count)
    x['global_share']=x.event_count/x.global_events.replace(0,np.nan)
    delta=x.log_event_count-x.log_rolling_median
    scale=x.log_rolling_mad/0.6745
    fallback=np.log1p(np.sqrt(x.rolling_median+1)/(x.rolling_median+1))
    x['robust_z']=delta/scale.where(scale.gt(0),fallback)
    x['deviation']=x.event_count-x.rolling_median
    for lag in ['1h','24h']:
        x['log_lag_'+lag]=np.log1p(x['lag_'+lag])
        x['change_'+lag]=x.log_event_count-x['log_lag_'+lag]
    return x

def fit(d):
    x=features(d)[FEATURES]
    pipe=Pipeline([('impute',SimpleImputer(strategy='median',add_indicator=True)),
                   ('forest',IsolationForest(n_estimators=100,contamination='auto',random_state=42,n_jobs=1))])
    pipe.fit(x)
    med=x.median()
    scale=(x-med).abs().median()*1.4826
    scale=scale.where(scale.gt(0),x.std()).replace(0,1).fillna(1)
    return dict(version=VERSION,pipeline=pipe,order=FEATURES,center=med,scale=scale,min_change=3)

def score(model,d):
    x=features(d)
    x['isolation_score']=-model['pipeline'].score_samples(x[model['order']])
    return x

def inject(d,seed):
    # Independent one-hour counterfactuals. Scale the selected hour's reporting
    # volume with unchanged composition. Earlier lags and baselines remain fixed.
    rng=np.random.default_rng(seed)
    pool=d[d.event_count.ge(3)]
    n=min(len(pool),3000)
    chosen=pool.sample(n=n,random_state=seed).copy()
    chosen['factor']=rng.permutation(np.resize([2,3,5],n))
    chosen['original_count']=chosen.event_count
    changed=chosen.copy()
    changed['event_count']=changed.event_count*changed.factor
    changed['global_events']+=changed.event_count-changed.original_count
    chosen['injected']=False
    changed['injected']=True
    return pd.concat([chosen,changed],ignore_index=True)

def values(model,x,key):
    if key=='robust_z':
        return x.robust_z.where(x.deviation.ge(model['min_change']),-1e6).to_numpy()
    return x[key].to_numpy()

def tune(model,base,pairs):
    out={}
    for key in ['robust_z','isolation_score']:
        y=pairs.injected.to_numpy()
        scores=values(model,pairs,key)
        orig=values(model,base,key)
        thresholds=np.unique(np.r_[np.quantile(scores,np.linspace(.05,.999,200)),np.quantile(orig,.96),orig.max()+1e-6])
        if key=='robust_z': thresholds=np.unique(np.r_[thresholds[thresholds>0],3.5])
        choices=[]
        for cutoff in thresholds:
            rate=(orig>=cutoff).mean()
            if rate>.05: continue
            pred=scores>=cutoff
            f=2*(pred & y).sum()/(pred.sum()+y.sum())
            choices.append((float(f),-float(rate),float(cutoff)))
        out[key]=max(choices)[2]
    return out

def evaluate(model,base,pairs):
    out={}
    for key,c in model['thresholds'].items():
        scores=values(model,pairs,key)
        y=pairs.injected.to_numpy()
        pred=scores>=c
        p,r,f,_=precision_recall_fscore_support(y,pred,average='binary',zero_division=0)
        flags=values(model,base,key)>=c
        out[key]=dict(precision=float(p),recall=float(r),f1=float(f),
            average_precision=float(average_precision_score(y,scores)),
            recall_by_factor={str(i):float(pred[y & pairs.factor.eq(i).to_numpy()].mean()) for i in (2,3,5)},
            original_flags=int(flags.sum()),original_alert_rate=float(flags.mean()))
    return out

def predict(model,d):
    x=score(model,d)
    for key,name in [('robust_z','robust'),('isolation_score','isolation')]:
        x[name+'_threshold']=model['thresholds'][key]
        x[name+'_alert']=values(model,x,key)>=model['thresholds'][key]
    x['alert']=x.robust_alert | x.isolation_alert
    x['model_version']=model['version']
    x['period']=np.select([x.hour_utc<VAL,x.hour_utc<TEST,x.hour_utc<END],['training','validation','test'],default='post_test')
    x['feature_deviations']=''
    # Descriptive departures from the training distribution, not model attribution.
    z=((x.loc[x.alert,FEATURES]-model['center'])/model['scale'])
    x.loc[x.alert,'feature_deviations']=[' | '.join(f'{FEATURES[i]} {row[i]:+.2f}' for i in np.argsort(-np.nan_to_num(abs(row)))[:3] if np.isfinite(row[i])) for row in z.to_numpy()]
    return x[['hour_utc','country','event_count','rolling_median','deviation','robust_z','robust_threshold',
              'robust_alert','isolation_score','isolation_threshold','isolation_alert','alert','feature_deviations',
              'period','model_version','global_share','avg_tone','conflict_share','article_mean','lag_1h','lag_24h']]
