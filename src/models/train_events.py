"""Train once on the fixed proposal split. Never replace a frozen release."""
from detectors import *
import joblib,sklearn
from datetime import datetime,timezone

def main():
    data,sig=load()
    train=data.loc[data.hour_utc.between(START,VAL,inclusive='left')]
    val=data.loc[data.hour_utc.between(VAL,TEST,inclusive='left')]
    test=data.loc[data.hour_utc.between(TEST,END,inclusive='left')]
    if [x.hour_utc.nunique() for x in (train,val,test)]!=[96,144,144]:
        raise ValueError('Unexpected input coverage')
    if MODEL.exists(): raise FileExistsError('Choose a new release version')
    stage=MODEL.with_name(VERSION+'.building')
    stage.mkdir(parents=True,exist_ok=True)
    m=fit(train)
    original=score(m,val)
    injected=score(m,inject(val,101))
    m['thresholds']=tune(m,original,injected)
    m['sklearn']=sklearn.__version__
    joblib.dump(m,stage/'model.joblib')
    m=joblib.load(stage/'model.joblib')
    report=dict(version=VERSION,trained_utc=datetime.now(timezone.utc).isoformat(),sklearn=m['sklearn'],
        model_sha256=sha(stage/'model.joblib'),gold_sha256=sig,features=FEATURES,
        boundaries_utc=[str(v) for v in [START,VAL,TEST,END]],warmup_days=14,
        eligible_rows=dict(training=len(train),validation=len(val),test=len(test)),
        thresholds=m['thresholds'],minimum_robust_increase=m['min_change'],
        selection='Max paired validation F1 with <=5% flag rate on unmodified validation rows per detector',
        synthetic='Independent paired copies of hours with >=3 events. Balanced 2x, 3x, 5x count multipliers. No real-world labels.',
        validation=evaluate(m,original,injected))
    for name,seed,part in [('validation',101,val),('test',202,test)]:
        pairs=score(m,inject(part,seed))
        report[name]=evaluate(m,score(m,part),pairs)
        report[name]['pairs']=len(pairs)//2
        pairs[['country','hour_utc','injected','factor','original_count','event_count','global_share','deviation','robust_z','isolation_score']].to_parquet(stage/(name+'_pairs.parquet'),index=False)
    write_json(stage/'metrics.json',report)
    stage.rename(MODEL)
    print(json.dumps(report,indent=2))

if __name__=='__main__': main()
