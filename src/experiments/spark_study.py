"""Run from the activated project. Only new isolated Kafka topics and checkpoints."""
import sys,time,json,uuid,sqlite3,threading,statistics,hashlib
from pathlib import Path
import psutil,pyarrow.parquet as pq
root=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(root/'src'/x) for x in ['streaming','ingestion']]
import publish_events as pub
import silver_stream as ss
from confluent_kafka.admin import AdminClient,NewTopic
from confluent_kafka import Producer
out=root/'reports/experiments'
run='bench_'+uuid.uuid4().hex[:10]
clock=time.monotonic
def save(name,obj):
    (out/(name+'.json')).write_text(json.dumps(obj,indent=2))
    print(name,str(obj)[-350:],flush=True)
def replay():
    def read(t):return list(pub.records(pub.batches(t)[0],run))
    data=(read('20261208000000')+read('20261208001500'))[:2000]
    late=read('20261207000000')[0]
    ids={k.decode() for k,v in data}
    assert len(ids)==2000 and late[0].decode() not in ids
    save('manifest_'+run,dict(ids=sorted(ids),late=late[0].decode(),digest=hashlib.sha256(b''.join(v for k,v in data)).hexdigest()))
    admin=AdminClient({'bootstrap.servers':pub.HOST})
    p=Producer({'bootstrap.servers':pub.HOST,'enable.idempotence':True,'compression.type':'lz4','acks':'all'})
    results=dict(run=run,trigger_seconds=3,rates=[])
    for rate in [100,500,1000]:
        mode=run+'_'+str(rate)
        topic='gdelt.'+mode
        admin.create_topics([NewTopic(topic,2,1)])[topic].result(timeout=25)
        ss.TOPICS[mode]=topic
        folder=root/'checkpoints/silver'/mode
        folder.mkdir(parents=True)
        raw=(spark.readStream.format('kafka').option('kafka.bootstrap.servers',pub.HOST)
            .option('subscribe',topic).option('startingOffsets','earliest')
            .option('maxOffsetsPerTrigger',5000).option('failOnDataLoss','true').load())
        q=(ss.transform(raw,mode).writeStream.queryName('silver_'+mode)
           .option('checkpointLocation',(folder/'spark').as_uri())
           .foreachBatch(lambda df,i:ss.sink(df,i,mode,folder)).trigger(processingTime='3 seconds').start())
        q.processAllAvailable()
        qid=str(q.id)
        def reports():
            if not (folder/'sink.sqlite').exists():return []
            con=sqlite3.connect((folder/'sink.sqlite').as_uri()+'?mode=ro',uri=True)
            try:return [json.loads(r[0]) for r in con.execute('select report from batches order by id')]
            except sqlite3.OperationalError:return []
            finally:con.close()
        def verify(expected):
            found=[]
            for f in (root/'data/streaming'/mode/'silver').glob('*/*.parquet'):
                found.extend(pq.ParquetFile(f).read(columns=['GLOBALEVENTID']).column(0).to_pylist())
            assert len(found)==len(expected) and set(found)==expected
        ack=[];errors=[];samples=[];stop=threading.Event()
        def monitor():
            proc=psutil.Process()
            psutil.cpu_percent()
            while not stop.wait(.4):
                rss=0
                for child in [proc]+proc.children(recursive=True):
                    try:rss+=child.memory_info().rss
                    except psutil.Error:pass
                committed=sum(x['received'] for x in reports())
                samples.append([round(clock()-begin,3),psutil.cpu_percent(),rss,len(ack)-committed])
        def send(k,v):
            p.produce(topic,key=k,value=v,on_delivery=lambda e,m:(errors if e else ack).append(e))
            p.poll(0)
        begin=clock()
        th=threading.Thread(target=monitor,daemon=True);th.start()
        for i,(k,v) in enumerate(data):
            delay=begin+i/rate-clock()
            if delay>0:time.sleep(delay)
            send(k,v)
        assert p.flush(30)==0 and not errors and len(ack)==len(data)
        sent=clock()-begin
        while sum(x['received'] for x in reports())<len(data):
            if not q.isActive or clock()-begin>180:raise RuntimeError(str(q.exception()))
            time.sleep(.1)
        elapsed=clock()-begin
        stop.set();th.join()
        q.processAllAvailable()
        batches=[json.loads(x.json) for x in q.recentProgress if x.numInputRows]
        q.stop()
        verify(ids)
        save(mode,dict(samples=samples,progress=batches,reports=reports()))
        results['rates'].append(dict(target=rate,producer=2000/sent,elapsed=elapsed,throughput=2000/elapsed,
            max_pending=max(x[3] for x in samples),cpu_mean=statistics.mean(x[1] for x in samples),
            peak_mib=max(x[2] for x in samples)/1048576,batch_ms=[x['durationMs']['triggerExecution'] for x in batches],verified=len(ids)))
        save('replay_partial',results)
    for k,v in data[:50]+[late,(b'invalid',b'{}')]:send(k,v)
    assert p.flush(30)==0 and not errors
    q=ss.start(spark,mode,True)
    assert q.awaitTermination(120) and str(q.id)==qid
    verify(ids|{late[0].decode()})
    totals={k:sum(x[k] for x in reports()) for k in ['received','silver','duplicates','late','quarantine']}
    assert list(totals.values())==[2052,2001,50,1,1],totals
    results.update(restart=totals,query_id=qid)
    save('replay',results)
def configs():
    spark.conf.set('spark.sql.adaptive.enabled','false')
    files=sorted(p for p in (root/'data/history_202612162115/silver').glob('date=*/*.parquet') if '2026-11-09'<=p.parent.name[5:]<='2026-12-08')
    assert len(files)==30
    spark.read.parquet(*[p.as_uri().replace('%3D','=') for p in files]).createOrReplaceTempView('events')
    sql="""select count(*),sum(n),sum(n*n),sum(cast(xxhash64(h,c,n) as decimal(38,0))) from
      (select date_trunc('hour',DATEADDED) h,coalesce(ActionGeo_CountryCode,'Unknown') c,count(*) n from events group by 1,2)"""
    timings={'2':[],'8':[]}
    ref=None
    for i in range(4):
        for n in (['2','8'] if i%2==0 else ['8','2']):
            spark.conf.set('spark.sql.shuffle.partitions',n)
            start=clock()
            row=spark.sql(sql).collect()[0]
            timings[n].append(clock()-start)
            print(n,row,timings[n],flush=True)
            assert row[1]==3000779 and (ref is None or row==ref)
            ref=row
    save('spark_sql',dict(version=spark.version,master=spark.sparkContext.master,heap=spark.sparkContext.getConf().get('spark.driver.memory'),adaptive=False,sql=sql,checksum=str(ref),seconds=timings))
spark=ss.session()
spark.sparkContext.setLogLevel('ERROR')
try:
    if 'sql' not in sys.argv:replay()
finally:
    try:
        if 'stream' not in sys.argv:configs()
    finally:spark.stop()
