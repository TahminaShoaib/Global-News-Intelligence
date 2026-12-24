"""Exercise checkpoint reuse with a dedicated, synthetic Kafka topic."""
import json,sys,uuid
from pathlib import Path
from confluent_kafka.admin import AdminClient,NewTopic
from confluent_kafka import Producer
root=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/'src/streaming'))
from silver_stream import TOPICS,session,start
topic=TOPICS['test']
admin=AdminClient({'bootstrap.servers':'127.0.0.1:9092'})
if topic not in admin.list_topics(timeout=10).topics:
    admin.create_topics([NewTopic(topic,1,1)])[topic].result()
p=Producer({'bootstrap.servers':'127.0.0.1:9092','acks':'all'})
run=uuid.uuid4().hex
key=str(int(run[:12],16))
folder=root/'checkpoints/silver/test'
def send(i,t):
    k=key+str(i)
    p.produce(topic,key=k,value=json.dumps(dict(GLOBALEVENTID=k,DATEADDED=t,SQLDATE=t[:8],
        schema_version=1,replay_flag=True,run_id=run,file_id=t,source_row=1,source_file=t+'.export.CSV',
        ingested_at='2026-12-16T21:00:00Z',published_at='2026-12-16T21:01:00Z')))
def drain():
    assert p.flush(20)==0
    q=start(spark,'test',True)
    assert q.awaitTermination(180)
    return str(q.id),json.loads((folder/'last_batch.json').read_text())
spark=session()
spark.sparkContext.setLogLevel('ERROR')
try:
    send(1,'20261216150000')
    send(2,'20261216200000')
    first,a=drain()
    send(1,'20261216150000')
    send(2,'20261216200000')
    send(3,'20261216140000')
    p.produce(topic,key='invalid',value='{}')
    second,b=drain()
    print(first,second,a,b,flush=True)
    assert first==second and b['batch']==a['batch']+1
    assert (b['received'],b['duplicates'],b['late'],b['silver'],b['quarantine'])==(4,2,1,1,1)
    (folder/'passed.json').write_text(json.dumps(dict(query_id=first,first=a,restart=b),indent=2))
finally:
    spark.stop()
