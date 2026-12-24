"""Estimate file-to-Gold freshness using complete prefixes in retained publication logs."""
from pathlib import Path
import json,sqlite3,re,statistics,csv
from datetime import datetime,timezone,timedelta
out=Path('reports/experiments')
base=json.loads(Path('data/history_202612162115/silver.json').read_text())
raw=sum(d['raw'] for d in base[:30])
assert sum(d['files'] for d in base[:30])==2880 and raw==sum(d['silver'] for d in base[:30])==3000779
def query(name,sql):
    con=sqlite3.connect('file:checkpoints/'+name+'?mode=ro',uri=True)
    try:return con.execute(sql).fetchall()
    finally:con.close()
ledger=query('gdelt_events/ledger.sqlite','select interval_utc,rows,verified_utc from exports order by 1')
accepted=dict(query('silver/live/sink.sqlite','select file_id,count(*) from accepted group by 1'))
batches=[json.loads(r[0]) for r in query('silver/live/sink.sqlite','select report from batches')]
pubs=[]
for path in Path('logs').glob('gold-*.log'):
    b=path.read_bytes()
    for line in b.decode('utf-16' if b.startswith(b'\xff\xfe') else 'utf-8-sig',errors='replace').splitlines():
        if "'mode': 'live'" not in line or "'unconfirmed': []" not in line:continue
        ts=re.findall(r"Timestamp\('([^']+)'\)",line)
        def number(k):return int(re.search("'"+k+"': ([0-9]+)",line)[1])
        if len(ts)==2 and number('intervals_received')==number('expected_intervals'):
            pubs.append((datetime.fromisoformat(ts[0]),datetime.fromisoformat(ts[1]),number('observed_events')))
def utc(t):return datetime.fromisoformat(t).astimezone(timezone.utc).replace(tzinfo=None)
events=sum(x['silver'] for x in base)
diff=[];rows=[]
for i,(t,n,verified) in enumerate(ledger):
    events+=n
    source=datetime.strptime(t,'%Y%m%d%H%M%S')
    assert source==datetime(2026,12,16,21,30)+timedelta(minutes=15*i)
    first=min((p for p,last,total in pubs if last>=source and total>=events and p>=utc(verified)),default=None)
    minutes=round((first-source).total_seconds()/60,3) if first else None
    if first:diff.append(minutes)
    rows.append([source,n,accepted.get(t,0),verified,first,minutes])
with open(out/'publication.csv','w',newline='') as f:
    w=csv.writer(f);w.writerow(['interval_utc','raw','silver','verified_utc','first_observed_gold_utc','minutes']);w.writerows(rows)
summary=dict(asof=datetime.now(timezone.utc).isoformat(),exports=len(rows),first=str(rows[0][0]),last=str(rows[-1][0]),raw=sum(r[1] for r in rows),silver=sum(r[2] for r in rows),matched=sum(r[1]==r[2] for r in rows),samples=len(diff),median_min=statistics.median(diff),p95_min=statistics.quantiles(diff,n=100,method='inclusive')[94],max_min=max(diff),negative=sum(t<0 for t in diff),within20=sum(t<=20 for t in diff),**{k:sum(r[k] for r in batches) for k in ['duplicates','late','quarantine']})
print(summary)
(out/'publication.json').write_text(json.dumps(summary,indent=2))
