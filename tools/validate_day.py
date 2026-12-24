"""Read-only validation of collector logs and publication receipts. Does not modify pipeline state."""
import json, statistics, re, zipfile, os
from pathlib import Path
from datetime import datetime,timedelta,timezone
ROOT=Path(__file__).resolve().parents[1]
OUT=ROOT/'reports'/'validation'
OUT.mkdir(exist_ok=True)
def put(name,obj):
    p=OUT/name
    tmp=p.with_suffix('.tmp')
    tmp.write_text(json.dumps(obj,indent=2),encoding='utf8')
    os.replace(tmp,p)
def audit():
    if (OUT/'validated_24h.zip').exists():return
    snap=json.loads((ROOT/'data/streaming/live/gold/snapshot.json').read_text())
    polls=[]
    for line in (ROOT/'checkpoints/gdelt_events/poll.log').read_text(errors='replace').splitlines():
        try:
            rec=json.loads(line[line.index('{'):])
            if rec.get('state')=='current' and not rec.get('stale') and not rec.get('errors'):
                polls.append(datetime.fromisoformat(rec['checked_utc']).astimezone(timezone.utc).replace(tzinfo=None))
        except (KeyError,ValueError):continue
    polls=sorted(set(polls))
    now=datetime.now(timezone.utc).replace(tzinfo=None)
    p=OUT/'publications.json'
    history=json.loads(p.read_text()) if p.exists() else {}
    for item in snap['freshness']['samples']:history[item['interval']]=item
    put(p.name,history)
    if not polls:raise RuntimeError('No successful checks')
    end=polls[-1]
    start=end-timedelta(days=1)
    recent=[x for x in polls if x>=start]
    gaps=[(a,b) for a,b in zip(recent,recent[1:]) if b-a>timedelta(minutes=5)]
    run=next((b for a,b in reversed(list(zip(polls,polls[1:]))) if b-a>timedelta(minutes=5)),polls[0])
    # Require a full conservative 96-slot window. Allow one interval for publication.
    last=(end-timedelta(minutes=15)).replace(minute=end.minute//15*15,second=0,microsecond=0)
    slots=[(last-timedelta(minutes=15*i)).strftime('%Y%m%d%H%M%S') for i in reversed(range(96))]
    sample=[history[k] for k in slots if k in history]
    med=statistics.median(r['minutes'] for r in sample) if sample else None
    delay=statistics.median((datetime.fromisoformat(r['first_gold_utc']).replace(tzinfo=None)-datetime.fromisoformat(r['verified_utc']).replace(tzinfo=None)).total_seconds()/60 for r in sample) if sample else None
    passed=(now-end<timedelta(minutes=5) and run<=start and len(sample)>=92 and med<=20 and not snap['unconfirmed'] and not snap['freshness']['holes'])
    result=dict(status='PASS' if passed else 'PENDING',checked_utc=str(now),last_poll_utc=str(end),continuous_since_utc=str(run),
        observed_hours=round((end-run).total_seconds()/3600,3),max_allowed_success_gap_minutes=5,
        gaps_utc=[[str(a),str(b)] for a,b in gaps],first_slot_utc=slots[0],last_slot_utc=slots[-1],
        published=len(sample),expected=96,coverage_percent=100*len(sample)/96,
        missing=[k for k in slots if k not in history],source_to_gold_median_min=med,verification_to_gold_median_min=delay,
        unconfirmed=snap['unconfirmed'],freshness_holes=snap['freshness']['holes'],
        rule='24 h of successful polling with no gap over 5 minutes, at least 95% of 96 nominal exports published and median label-to-Gold delay at most 20 minutes. Early labels can yield negative delays.')
    put('status.json',result)
    if passed:
        with zipfile.ZipFile(OUT/'evidence.tmp','w',zipfile.ZIP_DEFLATED) as z:
            z.write(OUT/'status.json','status.json')
            z.writestr('polls_utc.txt','\n'.join(map(str,[max(p for p in polls if p<=start),*recent])))
            z.writestr('samples.json',json.dumps(sample,indent=2))
        os.replace(OUT/'evidence.tmp',OUT/'validated_24h.zip')
if __name__=='__main__':audit()
