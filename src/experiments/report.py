"""Rebuild the offline experiment brief after running the four studies."""
import csv,json,statistics,zipfile
from datetime import datetime
from pathlib import Path
base=Path('reports/experiments')
def obj(name):return json.loads((base/(name+'.json')).read_text())
def rows(name):
    with open(base/(name+'.csv'),newline='',encoding='utf8') as f:return list(csv.DictReader(f))
def table(header,data):
    return '<div><table><thead><tr>'+''.join('<th>'+x+'</th>' for x in header.split('|'))+'</tr></thead><tbody>'+''.join('<tr>'+''.join('<td>'+str(x)+'</td>' for x in line)+'</tr>' for line in data)+'</tbody></table></div>'
def plot(data,k):
    peak=max(int(x['events']) for x in data)
    return '<section>'+''.join(f"""<i title="{d[k]} UTC · {int(d['events']):,} events" style="height:{100*int(d['events'])/peak}%;background:{'#bb5729' if d.get('weekday') in ('Saturday','Sunday') else '#00796f'}"></i>""" for d in data)+'</section>'
eda=obj('eda');total=eda['total'];days=rows('daily');countries=rows('countries')
store=rows('storage_summary');live=obj('publication');replay=obj('replay');sql=obj('spark_sql')
t=lambda s:datetime.fromisoformat(s.rstrip('Z'))
pub=rows('publication')
collection=[(t(r['verified_utc'])-t(r['interval_utc'])).total_seconds()/60 for r in pub if r['minutes']]
processing=[(t(r['first_observed_gold_utc'])-t(r['verified_utc'])).total_seconds()/60 for r in pub if r['minutes']]
pairs=[]
for i in range(0,len(store),2):
    a,b=store[i:i+2]
    assert a['format']=='CSV' and b['format']=='Parquet'
    pairs.append([a['query'].replace('_',' ')]+[f"{float(x[k]):.3f}" for x in [a,b] for k in ['first_seconds','repeat_median_seconds','repeat_iqr_seconds']]+[f"{float(a['repeat_median_seconds'])/float(b['repeat_median_seconds']):.1f}×"])
def quart(x):
    a,b,c=statistics.quantiles(x[1:],method='inclusive')
    return [f'{n:.3f}' for n in [x[0],b,c-a]]
def peak(data):return max(data,key=lambda r:int(r['events']))
hours=rows('hour_of_day')
doc=f"""<!doctype html><html lang=en><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1"><title>GDELT | Research results</title>
<style>body{{max-width:960px;margin:auto;padding:4%;font:16px/1.55 system-ui;color:#172f40;background:#fafaf7}}h1{{font: bold 42px/1.1 Georgia}}h2{{margin-top:36px;border-top:2px solid;padding-top:12px}}strong,small{{color:#007269}}small{{font-weight:bold;letter-spacing:2px}}div{{overflow:auto}}table{{width:100%;font-size:14px;text-align:right;border-collapse:collapse}}td,th{{padding:8px;border-bottom:1px solid #c9d4d8}}th{{background:#183348;color:white}}td:first-child,th:first-child{{text-align:left}}section{{height:145px;display:flex;align-items:end;gap:4px}}i{{flex:1}}i:hover{{opacity:.5}}footer{{display:flex;justify-content:space-between;font-size:13px}}@media print{{h2{{break-after:avoid}}div,section{{break-inside:avoid}}*{{print-color-adjust:exact}}}}</style>
<small>GLOBAL NEWS INTELLIGENCE &nbsp; / &nbsp; 17 DEC 2026</small><h1>GDELT event coverage and pipeline performance</h1>
<p><strong>{total['events']:,} distinct events</strong> across 2,880 quarter-hour exports from 9 November through 8 December 2026 UTC. All 720 reporting hours were present. All 81,073 country-hour counts matched the historical Gold layer. The live observation below uses a separate window.</p>
<h2>01 &nbsp; When did coverage peak?</h2>
{plot(days,'utc_date')}<footer><span>9 Nov</span><span>Daily events · weekends in orange</span><span>8 Dec</span></footer>
<p>The busiest day was {peak(days)['utc_date']} with {int(peak(days)['events']):,} events. Weekdays averaged {eda['weekday_means']['weekday']:,.0f} versus {eda['weekday_means']['weekend']:,.0f} on weekends. Compare alerts against the same hour and weekday to account for reporting cycles.</p>
{plot(hours,'hour_utc')}<footer><span>00 UTC</span><span>Events by reporting hour · 30 days combined</span><span>23 UTC</span></footer>
<p>Volume peaked at {int(peak(hours)['hour_utc']):02}:00 UTC across days. The single busiest hour began {eda['peak_hour']['hour_utc']} UTC with {eda['peak_hour']['events']:,} records. Reporting time comes from DATEADDED. The underlying event date preceded the reporting day for {total['prior_date']:,} records.</p>
<h2>02 &nbsp; Geography, tone and event type</h2>
{table('Action location|Events|Share %|Mean tone|25th|Median|75th|Conflict %',[[x['country'],f"{int(x['events']):,}"]+[x[k] for k in ['global_pct','tone','tone_q25','tone_median','tone_q75','conflict_pct']] for x in countries[:8]])}
<p>GDELT action codes describe locations of reported events. {total['unknown_geo']:,} events lacked a country code. Mean tone was {total['tone']} and median tone was {total['tone_median']}. Missing tone affected {total['events']-total['tone_n']:,} events. The most frequent CAMEO root was {rows('cameo')[0]['root_code']} with {int(rows('cameo')[0]['events']):,} records. Conflict includes QuadClass 3 and 4.</p>
{table('QuadClass|Events|Share %|Mean tone',[[x['quad'],f"{int(x['events']):,}",round(int(x['events'])*100/total['events'],2),x['tone']] for x in rows('quad')])}
<p>Coverage counts reflect news reporting and can include the same article across several events. They cannot establish real-world incident rates or public opinion.</p>
{table('Per event|Min|Median|90th|99th|Max|Exactly one', [x.values() for x in rows('distributions')])}
<h2>03 &nbsp; Storage and query cost</h2>
<p>Snappy Parquet used 244.1 MB against 1,500.9 MB for cleaned CSV, saving <strong>83.7%</strong>. All four queries returned matching checksums. Times are seconds. Each format has a first timed pass followed by three repeats. IQR measures the spread of those repeats. The OS cache remained enabled.</p>
{table('Query|CSV first|Median|IQR|Parquet first|Median|IQR|Speedup',pairs)}
<p>DuckDB 2.0.1 used one thread and a 256 MB limit on Windows 11 with eight logical processors and 8.35 GB RAM. Both formats used the same schema. The scan hashed all 63 fields. The filter selected PK during 1–7 December UTC. Projection summed mentions, sources and articles. The grouped query counted events and summed mentions. Ratios apply only to this setup.</p>
<h2>04 &nbsp; Spark shuffle comparison</h2>
{table('Partitions|First (s)|Median (s)|IQR (s)',[[k]+quart(v) for k,v in sql['seconds'].items()])}
<p>Spark {sql['version']} on {sql['master']} with {sql['heap']} driver memory and adaptive execution disabled. Both configurations read the same Parquet files and produced identical checksums for country-hour counts. Order alternated across four passes. JVM warmup and concurrent services can affect results.</p>
<h2>05 &nbsp; Kafka to Spark replay</h2>
{table('Target/s|Sent/s|Committed/s|Peak pending|Batch times (ms)|Host CPU %|Peak MiB',[[r['target'],round(r['producer'],1),round(r['throughput'],1),r['max_pending'],', '.join(map(str,r['batch_ms'])),round(r['cpu_mean'],1),round(r['peak_mib'])] for r in replay['rates']])}
<p>Each isolated two-partition topic carried the same 2,000 valid IDs. All matched Silver Parquet exactly. After a checkpoint restart the final stream contained 2,001 unique IDs. The consumer suppressed 50 duplicates, retained one flagged late event and quarantined one invalid message.</p>
<p>Sent rate includes acknowledgments. Committed rate covers first send through observed sink commit. Pending estimates acknowledged messages less committed rows. Samples every 0.4 seconds measured host CPU and summed resident memory for the benchmark process tree. The first trial includes JVM warmup. Short bursts with a 3-second trigger cannot establish sustained capacity. Live uses 5,000 offsets per 45 seconds, a nominal ceiling of about 111 records/s.</p>
<h2>06 &nbsp; Live publication delay</h2>
<p>{live['first']} through {live['last']} UTC. All {live['matched']} contiguous files matched Silver by row count ({live['silver']:,} events). Median source-to-Gold delay was <b>{live['median_min']:.1f} minutes</b> against a 20-minute target. The 95th percentile was {live['p95_min']:.1f} minutes. Median verification-to-Gold time was {statistics.median(processing):.1f} minutes.</p>
<p>The median interval-to-verification delay was {statistics.median(collection):.1f} minutes. Only {live['within20']} of {live['samples']} measured files reached Gold within 20 minutes of the label. The larger delay occurred before processing. Continuous operation on an awake host is the next test.</p>
<p>For each interval we used the earliest retained complete Gold publication covering its timestamp and cumulative row count after verification. {live['negative']} publications preceded their interval labels and were retained. Sleep and catch-up affected this window. Gold is a proxy for dashboard availability. Browser rendering and uninterrupted 24-hour uptime remain unverified.</p>
<details><summary>Show file timings in UTC</summary>{table('Interval|Rows|Verified|Gold|Minutes',[[r['interval_utc'],r['raw'],r['verified_utc'],r['first_observed_gold_utc'][:19],r['minutes']] for r in pub])}</details></html>"""
(base/'results.html').write_text(doc,encoding='utf8')
with zipfile.ZipFile(base/'evidence.zip','w',zipfile.ZIP_DEFLATED) as z:
    for path in [*base.glob('*.csv'),*base.glob('*.json'),base/'results.html',Path('src/experiments/README.md'),*Path('src/experiments').glob('*.py')]:
        if path.name.startswith(('bench_','manifest_')) and replay['run'] not in path.name:continue
        z.write(path)

with zipfile.ZipFile(base/'evidence.zip') as z:assert z.testzip() is None
