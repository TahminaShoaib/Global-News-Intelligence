"""Additional independent scores, keyed to the same Gold fingerprint as v1."""
import json
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
def run(sha):
    folder=ROOT/'models/count_spikes_v2'
    gold=ROOT/'data/streaming/live/gold'
    path=folder/'model.joblib'
    meta=json.loads((folder/'metrics.json').read_text())
    sig=sha(path)
    if sig!=meta['model_sha256']:raise ValueError('Spike model checksum mismatch')
    source=gold/'country_hour.parquet'
    output=gold/'count_spikes.parquet'
    receipt=gold/'count_spikes.json'
    if output.exists() and receipt.exists():
        last=json.loads(receipt.read_text())
        if last.get('model_sha256')==sig and last.get('metadata_sha256')==sha(folder/'metrics.json') and last.get('gold_sha256')==sha(source) and last.get('output_sha256')==sha(output):
            return 'current'
    from spike_model import context,apply,predictors,VERSION,sklearn,joblib,np,pd,write_json
    if sklearn.__version__!=meta['sklearn'] or VERSION!=meta['version']:raise ValueError('Spike environment mismatch')
    m=joblib.load(path)
    x,source_sig=context()
    if list(predictors(x.head()).columns)!=meta['features']:raise ValueError('Spike feature mismatch')
    out=x[['hour_utc','country']].copy()
    out['spike_score']=apply(m,x)
    out['spike_threshold']=meta['thresholds'][meta['chosen']]
    out['spike_alert']=out.spike_score>=out.spike_threshold
    out['spike_version']=VERSION
    if not np.isfinite(out.spike_score).all():raise ValueError('Invalid score')
    tmp=output.with_suffix('.partial')
    out.to_parquet(tmp,index=False)
    check=pd.read_parquet(tmp)
    pd.testing.assert_frame_equal(check,out.reset_index(drop=True))
    if sha(source)!=source_sig:raise RuntimeError('Gold changed, retry on next cycle')
    tmp.replace(output)
    write_json(receipt,dict(version=VERSION,model_sha256=sig,metadata_sha256=sha(folder/'metrics.json'),gold_sha256=source_sig,
        output_sha256=sha(output),last_hour=str(out.hour_utc.max()),rows=len(out),alerts=int(out.spike_alert.sum()),
        published_utc=pd.Timestamp.now('UTC').isoformat()))
    return 'updated'
if __name__=='__main__':
    from score_events import sha
    print(run(sha))
