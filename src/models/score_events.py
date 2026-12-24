"""Rescore final hours on Gold revisions, including late corrections."""
import msvcrt,traceback,json,hashlib
from pathlib import Path
from datetime import datetime,timezone
ROOT=Path(__file__).resolve().parents[2]
STATE=ROOT/'checkpoints/scoring'
MODEL=ROOT/'models/events_v1_20261109'
GOLD=ROOT/'data/streaming/live/gold'

def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()

def write_json(path,data):
    temp=path.with_suffix('.tmp')
    temp.write_text(json.dumps(data,indent=2,allow_nan=False))
    temp.replace(path)

def now():
    return datetime.now(timezone.utc).isoformat()

def run():
    path=MODEL/'model.joblib'
    meta=json.loads((MODEL/'metrics.json').read_text())
    if sha(path)!=meta['model_sha256']:
        raise RuntimeError('Frozen model integrity mismatch')
    output=GOLD/'anomaly_scores.parquet'
    receipt=GOLD/'anomaly_scores.json'
    source=GOLD/'country_hour.parquet'
    if receipt.exists() and output.exists():
        last=json.loads(receipt.read_text())
        if last['model_sha256']==meta['model_sha256'] and last['gold_sha256']==sha(source) and last['output_sha256']==sha(output):
            return dict(state='current',updated=False,last_hour=last['last_hour'])
    # Avoid loading the ML environment every two minutes when Gold is unchanged.
    import joblib,sklearn,numpy as np,pandas as pd
    from detectors import FEATURES,VERSION,features,load,predict
    if sklearn.__version__!=meta['sklearn'] or VERSION!=MODEL.name:
        raise RuntimeError('Frozen model environment mismatch')
    model=joblib.load(path)
    if model['order']!=FEATURES or model['thresholds']!=meta['thresholds']:
        raise ValueError('Feature order or threshold mismatch')
    data,sig=load()
    result=predict(model,data)
    if not np.isfinite(result[['robust_z','isolation_score']]).all().all():
        raise ValueError('Nonfinite scores')
    tmp=output.with_suffix('.partial')
    result.to_parquet(tmp,index=False)
    again=pd.read_parquet(tmp)
    if len(again)!=len(data) or again.duplicated(['country','hour_utc']).any() or sig!=sha(source):
        raise RuntimeError('Gold changed or output is inconsistent')
    last=result.hour_utc.max()
    recent=result[result.hour_utc.eq(last)]
    summary=dict(version=VERSION,model_sha256=meta['model_sha256'],gold_sha256=sig,output_sha256=sha(tmp),
        published_utc=now(),last_hour=str(last),rows=len(result),latest_countries=len(recent),
        latest_flagged=int(recent.alert.sum()),latest_robust=int(recent.robust_alert.sum()),
        latest_isolation=int(recent.isolation_alert.sum()),thresholds=model['thresholds'],
        latest_feature_missing_rate=features(data.loc[data.hour_utc.eq(last)])[FEATURES].isna().mean().to_dict(),
        period_counts=result.groupby('period').agg(rows=('country','size'),robust=('robust_alert','sum'),
            isolation=('isolation_alert','sum'),either=('alert','sum')).to_dict('index'))
    tmp.replace(output)
    write_json(receipt,summary)
    return dict(state='current',updated=True,last_hour=str(last),rows=len(result))

if __name__=='__main__':
    STATE.mkdir(exist_ok=True,parents=True)
    with (STATE/'scoring.lock').open('a+b') as f:
        f.seek(0)
        msvcrt.locking(f.fileno(),msvcrt.LK_NBLCK,1)
        try:
            status=run()
            # Preserve both baseline outputs if the separate comparison fails.
            try:
                from score_spikes import run as score_count_spikes
                status['count_spikes']=score_count_spikes(sha)
            except Exception:
                status['count_spikes']='error'
                status['spike_error']=traceback.format_exc()
                status['state']='degraded'
        except Exception:
            status=dict(state='error',error=traceback.format_exc())
            raise
        finally:
            status['checked_utc']=now()
            write_json(STATE/'status.json',status)
            print(status)
