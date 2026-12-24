"""Read-only one-shot demonstration gate, exit 0 on green and 2 if catching up."""
import json,hashlib,sqlite3,socket,sys,urllib.request
from pathlib import Path
from datetime import datetime,timezone,timedelta
R=Path(__file__).resolve().parents[1]
G=R/'data/streaming/live/gold'
C=R/'checkpoints'
def read(p):return json.loads(p.read_text(encoding='utf-8-sig'))
def sha(p):return hashlib.file_digest(p.open('rb'),'sha256').hexdigest()
def age(t):return (datetime.now(timezone.utc)-datetime.fromisoformat(t).replace(tzinfo=timezone.utc)).total_seconds()
def run():
    checks=[]
    def check(label,state,detail):
        checks.append(bool(state))
        print('OK  ' if state else 'WAIT',label,detail)
    f=read(C/'gdelt_events/status.json')
    p=read(C/'gdelt_events/publisher.json')
    s=read(C/'silver/live.json')
    g=read(G/'snapshot.json')
    m=read(C/'scoring/status.json')
    latest=datetime.strptime(f['source_utc'],'%Y%m%d%H%M%S')
    pkt=lambda t:(t+timedelta(hours=5)).strftime('%Y-%m-%d %H:%M PKT')
    check('Collector',f['state']=='current' and not f['missing'] and not f['stale'] and not f['errors'] and f['source_utc']==f['last_verified_utc'] and age(f['checked_utc'])<300,f"{f['live_files']} live files, latest {pkt(latest)}, missing {f['missing']}")
    with socket.create_connection(('127.0.0.1',9092),timeout=5):pass
    check('Kafka',p['state']=='current' and not p['pending'] and p['acknowledged_rows']==f['live_rows'] and age(p['checked_utc'])<300,f"{p['acknowledged_rows']} acknowledged of {f['live_rows']}")
    db=sqlite3.connect((C/'silver/live/sink.sqlite').as_uri()+'?mode=ro',uri=True)
    n,k=db.execute('select count(*),count(distinct file_id) from accepted').fetchone()
    db.close()
    check('Spark Silver',s['active'] and age(s['checked'])<150 and k==f['live_files'] and n==f['live_rows'],f"{n} unique live rows in {k} intervals, heartbeat {int(age(s['checked']))} s ago")
    check('Gold',datetime.fromisoformat(g['latest_event_utc'])==latest and not g['unconfirmed'] and g['intervals_received']==g['expected_intervals'] and not g['hours'].get('gap'),f"{g['intervals_received']}/{g['expected_intervals']} intervals, {g['observed_events']:,} events, latest {pkt(datetime.fromisoformat(g['latest_event_utc']))}")
    h=sha(G/'country_hour.parquet')
    for name in ['anomaly_scores','count_spikes']:
        a=read(G/(name+'.json'))
        check(name,a['gold_sha256']==h and a['output_sha256']==sha(G/(name+'.parquet')), 'verified against current Gold and output files' if a['gold_sha256']==h else 'await next scoring cycle')
    check('Scoring',m['state']=='current' and age(m['checked_utc'])<420,'last eligible hour '+pkt(datetime.fromisoformat(m['last_hour'])))
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open('http://127.0.0.1:8501/_stcore/health',timeout=8) as res:
        check('Streamlit',res.read().strip()==b'ok','http://127.0.0.1:8501/')
    return all(checks)
try: ok=run()
except Exception as exc:
    print('WAIT',type(exc).__name__,str(exc))
    ok=False
print('READY FOR CLASS' if ok else 'CHECK AGAIN - review the first WAIT line')
sys.exit(0 if ok else 2)
