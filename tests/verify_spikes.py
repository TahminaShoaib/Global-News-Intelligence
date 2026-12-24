"""Reproduce held-out metrics, check causal features and compare saved scores."""
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src/models'))
from spike_model import *
from sklearn.metrics import f1_score,precision_score,recall_score
meta=json.loads((FOLDER/'metrics.json').read_text())
assert meta['chosen']==max(['logistic','boosting'],key=lambda k:meta['results']['validation'][k]['f1'])
model=joblib.load(FOLDER/'model.joblib')
assert sha(FOLDER/'model.joblib')==meta['model_sha256']
results=[]
for split,reports in meta['results'].items():
    d=pd.read_parquet(FOLDER/(split+'.parquet'))
    for k,r in reports.items():
        pred=d[k]>=meta['thresholds'][k]
        for key,func in [('f1',f1_score),('recall',recall_score),('precision',precision_score)]:
            assert np.isclose(func(d.injected,pred),r[key])
        results.append(dict(split=split,model=k,threshold=meta['thresholds'][k],**{a:b for a,b in r.items() if a!='by_factor'},**{'recall_'+a+'x':b for a,b in r.get('by_factor',{}).items()}))
    if split=='validation':
        assert reports['logistic']['control_rate']<=.12 and reports['logistic']['original_rate']<=.05
    if split in ['test','later']:
        q=d[d.injected].copy()
        z=(q.logistic>=meta['thresholds']['logistic']).astype(int)-(q.robust_z>=meta['thresholds']['robust_z']).astype(int)
        stats=z.groupby(q.hour_utc.dt.date).agg(['sum','size']).to_numpy()
        draws=stats[np.random.default_rng(44).integers(0,len(stats),(5000,len(stats)))].sum(axis=1)
        print(split,'recall difference and 95% day bootstrap',z.mean(),np.quantile(draws[:,0]/draws[:,1],[.025,.975]))
x,sig=context()
m=json.loads((GOLD/'count_spikes.json').read_text())
assert m['gold_sha256']==sig and m['output_sha256']==sha(GOLD/'count_spikes.parquet')
v=pd.read_parquet(GOLD/'count_spikes.parquet')
assert len(x)==len(v) and not v.duplicated(['country','hour_utc']).any()
pd.testing.assert_frame_equal(x[['country','hour_utc']].reset_index(drop=True),v[['country','hour_utc']])
assert (v.spike_alert==(v.spike_score>=meta['thresholds'][meta['chosen']])).all()
assert v.spike_threshold.eq(meta['thresholds'][meta['chosen']]).all()
np.testing.assert_allclose(apply(model,x),v.spike_score)
history=pd.read_parquet(GOLD/'country_hour.parquet',columns=['hour_utc','country','event_count','global_events'])
for code in ['PK','US','IN']:
    grid=history[history.country==code].set_index('hour_utc').sort_index()
    for row in x[x.country==code].sample(n=12,random_state=30).itertuples():
        past=grid[grid.index<row.hour_utc]
        for hours in [6,48,168]:
            w=past.tail(hours)
            assert np.isclose(np.log1p(w.event_count).mean(),getattr(row,'count'+str(hours)))
            assert np.isclose(np.log((1+w.event_count)/(1+w.global_events)).mean(),getattr(row,'share'+str(hours)))
pd.DataFrame(results).to_csv(FOLDER/'comparison.csv',index=False)
print('PASS rows',len(v),'last UTC',v.hour_utc.max(),'latest alerts',int(v[v.hour_utc==v.hour_utc.max()].spike_alert.sum()))
