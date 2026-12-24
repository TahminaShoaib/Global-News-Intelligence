"""Publish committed Bronze files, or replay an explicit historical interval."""
import argparse, hashlib, io, json, msvcrt, sqlite3, zipfile
from datetime import datetime, timezone
from pathlib import Path
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

ROOT=Path(__file__).resolve().parents[2]
STATE=ROOT/'checkpoints/gdelt_events'
HOST='127.0.0.1:9092'
FIELDS=[f['name'] for f in json.loads((ROOT/'config/gdelt_raw_spark_schema.json').read_text(encoding='utf-8-sig'))['fields']]
if len(set(FIELDS))!=61:
    raise ValueError('Expected 61 raw GDELT fields')

def utc():
    return datetime.now(timezone.utc).isoformat()

def batches(replay):
    if replay:
        datetime.strptime(replay,'%Y%m%d%H%M%S')
        for name in ['historical_download_2026-11-09_2026-12-08','backfill_20261209_20261216211500']:
            for item in json.loads((ROOT/'reports/phase_1'/(name+'.json')).read_text())['files']:
                if item['interval_utc']==replay and item['status']=='verified':
                    return [(replay,item['md5'],item['rows'],ROOT/item['archive'],item['verified_utc'])]
        raise ValueError('Expected a verified historical interval')
    db=sqlite3.connect((STATE/'ledger.sqlite').as_uri()+'?mode=ro',uri=True)
    try:
        return [(t,h,n,ROOT/'data/bronze/events/live'/f'{t[:4]}-{t[4:6]}-{t[6:8]}'/(t+'.export.CSV.zip'),v)
                for t,h,n,v in db.execute('select interval_utc,md5,rows,verified_utc from exports order by interval_utc')]
    finally:
        db.close()

def records(batch,run):
    t,checksum,count,path,verified=batch
    data=path.read_bytes()
    if hashlib.md5(data).hexdigest()!=checksum:
        raise ValueError(f'{t} checksum mismatch')
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        raw=z.read(t+'.export.CSV')
    lines=raw.decode('utf-8').split('\n')
    if lines[-1]=='': lines.pop()
    if len(lines)!=count or not count: raise ValueError('Row count mismatch')
    stamp=utc()
    for row,line in enumerate(lines,1):
        event=dict(zip(FIELDS,line.rstrip('\r').split('\t'),strict=True))
        key=event['GLOBALEVENTID']
        if not key.isascii() or not key.isdigit(): raise ValueError(f'Invalid ID at {t}:{row}')
        event.update(schema_version=1,file_id=t,source_file=path.stem,source_row=row,
                     ingested_at=verified,published_at=stamp,replay_flag=run!='live',run_id=run)
        yield key.encode(),json.dumps(event,ensure_ascii=False,separators=(',',':')).encode()

def deliver(p,topic,messages):
    failures=[]
    offsets={}
    def ack(error,msg):
        if error:
            failures.append(str(error))
            return
        part=offsets.setdefault(msg.partition(),[msg.offset(),msg.offset(),0])
        part[1]=msg.offset()
        part[2]+=1
    for key,value in messages:
        while True:
            try:
                p.produce(topic,key=key,value=value,on_delivery=ack)
                break
            except BufferError:
                p.poll(.5)
        p.poll(0)
    left=p.flush(65)
    if left or failures or sum(a[2] for a in offsets.values())!=len(messages):
        raise RuntimeError(f'Incomplete delivery: {left} pending, {failures[:1]}')
    return offsets

def publish(replay,run,status):
    topic='gdelt.events.replay' if replay else 'gdelt.events.raw'
    admin=AdminClient({'bootstrap.servers':HOST})
    meta=admin.list_topics(timeout=10)
    props=(ROOT/'data/kafka_live/meta.properties').read_text().splitlines()
    if 'cluster.id='+str(meta.cluster_id) not in props:
        raise RuntimeError('Unexpected Kafka cluster on localhost')
    if topic not in meta.topics:
        admin.create_topics([NewTopic(topic,2,1)],request_timeout=15)[topic].result()
    db=sqlite3.connect(STATE/'publication.sqlite')
    db.execute('''create table if not exists published(cluster text,topic text,run text,file_id text,
        md5 text,rows integer,offsets text,acked_utc text,primary key(cluster,topic,run,file_id))''')
    prefix=(meta.cluster_id,topic,run)
    sent=dict(db.execute('select file_id,md5 from published where cluster=? and topic=? and run=?',prefix))
    jobs=batches(replay)
    if any(t in sent and sent[t]!=h for t,h,*_ in jobs):
        raise ValueError('Previously published checksum changed')
    pending=[b for b in jobs if b[0] not in sent]
    status.update(topic=topic,run=run,pending=len(pending),new_rows=0)
    if pending:
        p=Producer({'bootstrap.servers':HOST,'enable.idempotence':True,'acks':'all',
                    'compression.type':'lz4','delivery.timeout.ms':60000,'linger.ms':10})
        for batch in pending[:96]:
            t,h,n,*_=batch
            status['file_id']=t
            offsets=deliver(p,topic,list(records(batch,run)))
            with db:
                db.execute('insert into published values(?,?,?,?,?,?,?,?)',prefix+(t,h,n,json.dumps(offsets),utc()))
            status['new_rows']+=n
            status['pending']-=1
    status['acknowledged_rows']=db.execute('select coalesce(sum(rows),0) from published where cluster=? and topic=? and run=?',prefix).fetchone()[0]
    db.close()
    status['state']='catching_up' if status['pending'] else 'current'

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--replay')
    ap.add_argument('--run-id')
    args=ap.parse_args()
    if bool(args.replay)!=bool(args.run_id) or args.run_id=='live':
        ap.error('Replay requires both --replay UTC_INTERVAL and --run-id NAME, excluding live')
    STATE.mkdir(parents=True,exist_ok=True)
    mode='replay' if args.replay else 'publisher'
    with (STATE/(mode+'.lock')).open('a+b') as f:
        f.seek(0)
        try: msvcrt.locking(f.fileno(),msvcrt.LK_NBLCK,1)
        except OSError: return
        status={'state':'error'}
        try:
            publish(args.replay,args.run_id or 'live',status)
        except Exception as e:
            status['error']=str(e)
            raise
        finally:
            status['checked_utc']=utc()
            out=STATE/(mode+'.json')
            tmp=out.with_suffix('.tmp')
            tmp.write_text(json.dumps(status,indent=2))
            tmp.replace(out)
            print(status)

if __name__=='__main__':
    main()
