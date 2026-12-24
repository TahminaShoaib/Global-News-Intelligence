"""Check the frozen fit, scoring gates and synthetic test metrics independently."""
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src/models'))
from detectors import *
import joblib
from sklearn.metrics import f1_score,precision_recall_curve,auc

model=joblib.load(MODEL/'model.joblib')
meta=json.loads((MODEL/'metrics.json').read_text())
source,sig=load()
receipt=json.loads((GOLD/'anomaly_scores.json').read_text())
assert receipt['gold_sha256']==sig and receipt['model_sha256']==sha(MODEL/'model.joblib')
assert receipt['output_sha256']==sha(GOLD/'anomaly_scores.parquet')
scores=pd.read_parquet(GOLD/'anomaly_scores.parquet')
assert not scores.duplicated(['hour_utc','country']).any()
pd.testing.assert_frame_equal(scores[['hour_utc','country']],source[['hour_utc','country']].reset_index(drop=True))
train=source.loc[source.hour_utc<VAL]
np.testing.assert_allclose(model['pipeline']['impute'].statistics_,features(train)[FEATURES].median().to_numpy())
assert train.hour_utc.max()<VAL<TEST<END
assert len(scores.query("period=='test'"))==meta['eligible_rows']['test']
assert np.array_equal(scores.robust_alert,(scores.robust_z>=model['thresholds']['robust_z'])&(scores.deviation>=3))
assert np.array_equal(scores.isolation_alert,scores.isolation_score>=model['thresholds']['isolation_score'])
sample=source.sample(n=250,random_state=15)
expected=score(model,sample)
for col in ['robust_z','isolation_score']:
    np.testing.assert_allclose(scores.loc[sample.index.map(dict(zip(source.index,range(len(source))))),col],expected[col])
for name in ['validation','test']:
    d=pd.read_parquet(MODEL/(name+'_pairs.parquet'))
    assert len(d)==6000 and d.injected.sum()==3000
    for key,threshold in model['thresholds'].items():
        metric=values(model,d,key)
        p,r,_=precision_recall_curve(d.injected,metric)
        assert np.isclose(f1_score(d.injected,metric>=threshold),meta[name][key]['f1'])
        print(name,key,'trapezoidal PR-AUC',round(auc(r,p),5))
print('PASS',len(scores),'rows. Latest scored UTC hour',scores.hour_utc.max())
