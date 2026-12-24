"""Count-spike challenger. Keep operational scores and thresholds independent."""
import os
for key in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS'):
    os.environ[key]='1'
import joblib,sklearn
from detectors import ROOT,GOLD,MODEL,START,VAL,TEST,END,sha,write_json,inject,score,values
import pandas as pd,numpy as np,json
from sklearn.metrics import average_precision_score
from sklearn.pipeline import make_pipeline
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.preprocessing import StandardScaler
from sklearn.ensemble import HistGradientBoostingClassifier
VERSION='count_spikes_v2'
FOLDER=ROOT/'models'/VERSION
STOP=pd.Timestamp('2026-12-16')
def context():
    file=GOLD/'country_hour.parquet'
    sig=sha(file)
    x=pd.read_parquet(file)
    if sha(file)!=sig:raise RuntimeError('Gold changed')
    if x.duplicated(['hour_utc','country']).any():raise ValueError('Duplicate keys')
    order=x.sort_values(['country','hour_utc'])
    if order.groupby('country').hour_utc.diff().dropna().ne(pd.Timedelta(hours=1)).any():raise ValueError('Gaps in grid')
    # Only previous hours contribute to rolling predictors.
    for key,v in [('count',np.log1p(order.event_count)),('share',np.log((1+order.event_count)/(1+order.global_events)))]:
        grouped=v.groupby(order.country)
        for hours in (6,48,168):
            x[key+str(hours)]=grouped.transform(lambda s:s.shift(1).rolling(hours,min_periods=hours//2).mean())
        x[key+'week']=grouped.shift(168)
    x=x[x.eligible_for_scoring].copy()
    assert (x.complete_hour & x.hour_status.eq('final') & x.country.ne('Unknown')).all()
    return x,sig

def predictors(x):
    c=np.log1p(x.event_count)
    s=c-np.log1p(x.global_events)
    f=pd.DataFrame(index=x.index)
    f['log_excess']=c-x.log_rolling_median
    f['standard_excess']=f.log_excess/(.25+x.log_rolling_mad*1.4826)
    for lag in ('1h','24h'):f['vs_'+lag]=c-np.log1p(x['lag_'+lag])
    for h in ('6','48','168','week'):
        f['count_vs_'+h]=c-x['count'+h]
        f['share_vs_'+h]=s-x['share'+h]
    f['log_median']=x.log_rolling_median
    f['dispersion']=x.log_rolling_mad
    return f

def simulated(d,seed):
    d=d[d.event_count>=1].copy()
    r=np.random.default_rng(seed)
    z=d.copy()
    z['event_count']=d.event_count+np.maximum(3,r.poisson(d.event_count*r.uniform(.5,5,len(d))))
    z['global_events']+=z.event_count-d.event_count
    return pd.concat([d,z],ignore_index=True),np.repeat([False,True],len(d))

def metric(y,a,t,raw):
    p=a>=t
    tp=int((p&y).sum())
    return dict(precision=tp/max(1,int(p.sum())),recall=tp/int(y.sum()),f1=2*tp/int(p.sum()+y.sum()),
        ap=float(average_precision_score(y,a)),control_rate=float(p[~y].mean()),original_rate=float((raw>=t).mean()),
        tp=tp,fp=int((p&~y).sum()),fn=int((~p&y).sum()))

def tune(y,a,raw):
    candidates=np.unique(np.quantile(a,np.linspace(.35,1,651)))
    def objective(t):
        pred=a>=t
        return (2*int((pred&y).sum())/int(pred.sum()+y.sum()),float(t))
    return max(objective(t) for t in candidates if (raw>=t).mean()<=.05 and (a[~y]>=t).mean()<=.12)[1]

def apply(m,x):
    return m.predict_proba(predictors(x))[:,1]

def train():
    if FOLDER.exists():raise FileExistsError(FOLDER)
    x,sig=context()
    train=x[x.hour_utc.between(START,VAL,inclusive='left')]
    val=x[x.hour_utc.between(VAL,TEST,inclusive='left')]
    test=x[x.hour_utc.between(TEST,END,inclusive='left')]
    later=x[x.hour_utc.between(END,STOP,inclusive='left')]
    assert [q.hour_utc.nunique() for q in [train,val,test,later]]==[96,144,144,168]
    assert sha(MODEL/'model.joblib')==json.loads((MODEL/'metrics.json').read_text())['model_sha256']
    baseline=joblib.load(MODEL/'model.joblib')
    d,y=simulated(train,49)
    f=predictors(d)
    candidates={'logistic':make_pipeline(SimpleImputer(strategy='median'),StandardScaler(),LogisticRegression(C=.5,max_iter=500)),
        'boosting':HistGradientBoostingClassifier(max_iter=85,learning_rate=.07,max_leaf_nodes=9,min_samples_leaf=100,l2_regularization=3,early_stopping=False,random_state=42)}
    for m in candidates.values():m.fit(f,y)
    del d,y,f
    thresholds=baseline['thresholds'].copy()
    results={}
    stage=FOLDER.with_name(VERSION+'.building')
    stage.mkdir(exist_ok=True)
    for name,base,seed in [('validation',val,101),('test',test,202),('later',later,303),('stress',later,404)]:
        if name=='stress':
            pairs,y=simulated(base,seed)
        else:
            pairs=inject(base,seed)
            y=pairs.injected.to_numpy()
            if name in ['validation','test']:
                frozen=pd.read_parquet(MODEL/(name+'_pairs.parquet'))
                for col in ('hour_utc','country','event_count','injected','factor'):
                    assert np.array_equal(frozen[col].to_numpy(),pairs[col].to_numpy()),col
        a,b=score(baseline,pairs),score(baseline,base)
        report={}
        pred=pairs[['hour_utc','country','event_count']].copy()
        pred['injected']=y
        if name!='stress':pred['factor']=pairs.factor
        for k in [*baseline['thresholds'],*candidates]:
            if k in candidates:
                s,raw=apply(candidates[k],pairs),apply(candidates[k],base)
                if name=='validation':thresholds[k]=tune(y,s,raw)
            else:s,raw=values(baseline,a,k),values(baseline,b,k)
            cutoff=thresholds[k]
            pred[k]=s
            report[k]=metric(y,s,cutoff,raw)
            if name!='stress':report[k]['by_factor']={str(i):float((s[y&(pairs.factor==i)]>=cutoff).mean()) for i in [2,3,5]}
        if name=='validation':
            chosen=max(candidates,key=lambda k:report[k]['f1'])
            joblib.dump(candidates[chosen],stage/'model.joblib')
            candidates[chosen]=joblib.load(stage/'model.joblib')
        results[name]=report
        pred.to_parquet(stage/(name+'.parquet'),index=False)
        print(name,chosen,[(k,round(v['f1'],3),round(v['recall'],3),round(v['original_rate'],3)) for k,v in report.items()],flush=True)
        del a,b,pairs,pred
    write_json(stage/'metrics.json',dict(version=VERSION,chosen=chosen,thresholds=thresholds,sklearn=sklearn.__version__,
        features=list(predictors(train).columns),gold_sha256=sig,model_sha256=sha(stage/'model.joblib'),
        rows=[len(i) for i in (train,val,test,later)],results=results))
    stage.rename(FOLDER)
if __name__=='__main__':train()
