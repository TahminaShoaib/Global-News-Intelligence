"""Verify retained broker messages directly, without committing consumer offsets."""
import sys, json, sqlite3, time
from pathlib import Path
from confluent_kafka import Consumer, TopicPartition
root=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/'src/ingestion'))
from publish_events import STATE,HOST,FIELDS,batches

def check(t,topic,run,c,db):
    replay=run!='live'
    batch=next(b for b in batches(t if replay else None) if b[0]==t)
    rows=batch[3].with_suffix('').read_text(encoding='utf8').splitlines()
    expected=dict(enumerate(rows,1))
    offsets=json.loads(db.execute('select offsets from published where topic=? and run=? and file_id=?',
                                  (topic,run,t)).fetchone()[0])
    for partition,(first,last,count) in offsets.items():
        c.assign([TopicPartition(topic,int(partition),first)])
        deadline=time.monotonic()+35
        while time.monotonic()<deadline:
            msg=c.poll(1)
            if msg is None: continue
            if msg.error(): raise RuntimeError(msg.error())
            event=json.loads(msg.value())
            assert msg.key().decode()==event['GLOBALEVENTID']
            assert event['replay_flag']==replay and event['run_id']==run and event['file_id']==t
            assert '\t'.join(event[f] for f in FIELDS)==expected.pop(event['source_row'])
            count-=1
            if msg.offset()>=last: break
        assert count==0
    assert not expected
    print('Verified',topic,t,len(rows))

if __name__=='__main__':
    db=sqlite3.connect((STATE/'publication.sqlite').as_uri()+'?mode=ro',uri=True)
    c=Consumer({'bootstrap.servers':HOST,'group.id':'gdelt-audit-readonly','enable.auto.commit':False,
                'auto.offset.reset':'error','enable.auto.offset.store':False})
    try:
        for run in ['live','audit01']:
            t,topic=db.execute('select file_id,topic from published where run=? order by file_id desc limit 1',(run,)).fetchone()
            check(t,topic,run,c,db)
    finally:
        c.close()
        db.close()
