"""Spark Kafka -> date-partitioned Silver. One checkpoint and transactional sink per mode."""
import argparse, json, msvcrt, os, sqlite3, time, math, traceback
from pathlib import Path
from datetime import datetime,timezone,timedelta
import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession,functions as F,types as T

ROOT=Path(__file__).resolve().parents[2]
def schema(name):
    return T.StructType.fromJson(json.loads((ROOT/'config'/name).read_text(encoding='utf-8-sig')))
wire=schema('kafka_events_v1.json')
typed=schema('gdelt_analytical_spark_schema.json')
TOPICS={'live':'gdelt.events.raw','replay':'gdelt.events.replay','test':'gdelt.stream.validation.v1'}
def utc():
    return datetime.now(timezone.utc).isoformat()
def save(path,obj):
    temp=path.with_suffix('.tmp')
    temp.write_text(json.dumps(obj,indent=2))
    # On Windows, a dashboard read can briefly prevent an atomic rename.
    for attempt in range(9):
        try:
            temp.replace(path)
            return
        except PermissionError:
            if attempt==8:
                if path.parent==ROOT/'checkpoints/silver':
                    print('Heartbeat file busy; retrying on next status cycle',path,flush=True)
                    return
                raise
            time.sleep(min(.5,.02*2**attempt))

def transform(raw,mode):
    flat=raw.selectExpr('CAST(key AS STRING) AS message_key','CAST(value AS STRING) AS payload',
        'partition AS kafka_partition','offset AS kafka_offset','topic AS kafka_topic')
    flat=flat.select('*',F.from_json('payload',wire).alias('event')).select('event.*','*').drop('event')
    event=F.try_to_timestamp('DATEADDED',F.lit('yyyyMMddHHmmss'))
    parsed=flat.withColumn('report_time',event)
    invalid=(F.when(F.col('schema_version').isNull() | (F.col('schema_version')!=1),'schema')
        .when(~F.col('GLOBALEVENTID').rlike('^[0-9]+$') | F.expr('try_cast(GLOBALEVENTID as bigint) is null'),'id')
        .when(~F.col('GLOBALEVENTID').eqNullSafe(F.col('message_key')),'key')
        .when(~F.col('replay_flag').eqNullSafe(F.lit(mode!='live')),'mode')
        .when(F.col('report_time').isNull() | ~F.col('DATEADDED').rlike('^[0-9]{14}$'),'timestamp')
        .when(F.col('file_id').isNull() | F.col('source_row').isNull() | F.col('source_file').isNull()
              | F.col('ingested_at').isNull() | F.col('run_id').isNull(),'provenance'))
    cols=[]
    for field in typed:
        n=field.name
        if n=='DATEADDED': v=F.col('report_time')
        elif n=='SQLDATE': v=F.try_to_timestamp(n,F.lit('yyyyMMdd')).cast('date')
        elif n=='GLOBALEVENTID': v=F.col(n)
        elif isinstance(field.dataType,T.StringType): v=F.when(F.length(F.trim(n))>0,F.col(n))
        else: v=F.expr(f'try_cast(`{n}` as {field.dataType.simpleString()})')
        cols.append(v.alias(n))
    return parsed.select(*cols,*wire.names[61:],'message_key','payload','kafka_topic','kafka_partition','kafka_offset',
                         invalid.alias('reason')).withWatermark('DATEADDED','2 hours')

def sink(df,batch_id,mode,folder):
    started=time.monotonic()
    db=sqlite3.connect(folder/'sink.sqlite')
    try:
        db.executescript("""
        create table if not exists batches(id integer primary key, report text);
        create table if not exists active(id text primary key, ts text);
        create index if not exists expire on active(ts);
        create table if not exists accepted(id text primary key, file_id text, batch integer);
        """)
        db.execute('begin immediate')
        if db.execute('select 1 from batches where id=?',(batch_id,)).fetchone(): return
        prev=db.execute('select report from batches order by id desc limit 1').fetchone()
        latest=json.loads(prev[0])['max_event'] if prev else None
        watermark=(datetime.fromisoformat(latest)-timedelta(hours=2)).isoformat() if latest else ''
        db.execute('delete from active where ts<=?',(watermark,))
        groups={}
        stats=dict(batch=int(batch_id),mode=mode,received=0,silver=0,quarantine=0,duplicates=0,
                   late=0,watermark=watermark,files=[],started=utc())
        # Spark bounds each Kafka batch. Use the UTC JSON representation to avoid host timezone conversion.
        rows=df.select(F.to_json(F.struct('*'),{'ignoreNullFields':'false','timestampFormat':"yyyy-MM-dd'T'HH:mm:ss"})).collect()
        for item in rows:
            r=json.loads(item[0])
            stats['received']+=1
            if r['reason']:
                group=('quarantine','unassigned')
                r={k:r[k] for k in ['payload','message_key','kafka_topic','kafka_partition','kafka_offset','reason']}
            else:
                ts=r['DATEADDED']
                key=r['GLOBALEVENTID']
                if db.execute('select 1 from active where id=?',(key,)).fetchone():
                    stats['duplicates']+=1
                    continue
                if not db.execute('insert or ignore into accepted values(?,?,?)',(key,r['file_id'],batch_id)).rowcount:
                    stats['duplicates']+=1
                    continue
                latest=max(latest or '',ts)
                r['late_arrival']=ts<=watermark
                if r['late_arrival']: stats['late']+=1
                else: db.execute('insert into active values(?,?)',(key,ts))
                group=('silver',ts[:10])
                for k in ['payload','reason','message_key']: r.pop(k)
                r['DATEADDED']=datetime.fromisoformat(ts)
                r['SQLDATE']=datetime.fromisoformat(r['SQLDATE']).date() if r['SQLDATE'] else None
                r['source_interval_utc']=r['file_id']
                for field in typed:
                    if isinstance(field.dataType,T.DoubleType) and isinstance(r[field.name],str): r[field.name]=None
            groups.setdefault(group,[]).append(r)
            stats[group[0]]+=1
        types={'string':pa.string(),'long':pa.int64(),'integer':pa.int32(),'double':pa.float64(),
               'date':pa.date32(),'timestamp':pa.timestamp('us'),'boolean':pa.bool_()}
        fields={f.name:types[f.dataType.typeName()] for f in list(typed)+list(wire)[61:]}
        fields.update(GLOBALEVENTID=pa.string(),kafka_partition=pa.int32(),kafka_offset=pa.int64(),
                      kafka_topic=pa.string(),late_arrival=pa.bool_(),source_interval_utc=pa.string())
        for (layer,day),group in groups.items():
            path=ROOT/'data/streaming'/mode/layer/('date='+day)/f'part-{batch_id:012d}.parquet'
            path.parent.mkdir(parents=True,exist_ok=True)
            tmp=path.with_suffix('.partial')
            table=pa.Table.from_pylist(group,schema=pa.schema(fields) if layer=='silver' else None)
            pq.write_table(table,tmp,compression='snappy')
            if pq.ParquetFile(tmp).metadata.num_rows!=len(group): raise RuntimeError('Parquet mismatch')
            tmp.replace(path)
            stats['files'].append(str(path.relative_to(ROOT)))
        stats.update(max_event=latest,seconds=round(time.monotonic()-started,3),finished=utc())
        if stats['received']!=stats['silver']+stats['quarantine']+stats['duplicates']: raise RuntimeError('Unbalanced batch')
        db.execute('insert into batches values(?,?)',(batch_id,json.dumps(stats)))
        db.commit()
        save(folder/'last_batch.json',stats)
    finally:
        db.close()

def session():
    jars=[ROOT/'cache/windows-local.jar']+[x for x in (ROOT/'cache/ivy/jars').glob('*.jar')
          if any(s in x.name for s in ['spark-sql-kafka','spark-token-provider','kafka-clients','commons-pool2'])]
    spark=(SparkSession.builder.master('local[2]').appName('GDELT Silver')
        .config('spark.driver.extraClassPath',os.pathsep.join(str(x) for x in jars))
        .config('spark.sql.streaming.checkpointFileManagerClass',
                'org.apache.spark.sql.execution.streaming.FileSystemBasedCheckpointFileManager')
        .config('spark.sql.session.timeZone','UTC').config('spark.sql.shuffle.partitions','2')
        .config('spark.driver.bindAddress','127.0.0.1').config('spark.driver.host','127.0.0.1')
        .config('spark.ui.enabled','false').config('spark.ui.showConsoleProgress','false').getOrCreate())
    conf=spark.sparkContext._jsc.hadoopConfiguration()
    conf.set('fs.file.impl','gdelt.WindowsLocal')
    conf.setBoolean('fs.file.impl.disable.cache',True)
    return spark

def start(spark,mode,once):
    folder=ROOT/'checkpoints/silver'/mode
    folder.mkdir(parents=True,exist_ok=True)
    raw=(spark.readStream.format('kafka').option('kafka.bootstrap.servers','127.0.0.1:9092')
         .option('subscribe',TOPICS[mode]).option('startingOffsets','earliest')
         .option('maxOffsetsPerTrigger',5000).option('failOnDataLoss','true').load())
    writer=(transform(raw,mode).writeStream.queryName('silver_'+mode)
            .option('checkpointLocation',(folder/'spark').as_uri())
            .foreachBatch(lambda df,i:sink(df,i,mode,folder)))
    return (writer.trigger(availableNow=True) if once else writer.trigger(processingTime='45 seconds')).start()

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--once',action='store_true')
    parser.add_argument('--mode',choices=['both',*TOPICS],default='both')
    args=parser.parse_args()
    modes=['live','replay'] if args.mode=='both' else [args.mode]
    state=ROOT/'checkpoints/silver'
    state.mkdir(exist_ok=True,parents=True)
    locks=[]
    for mode in modes:
        lock=(state/(mode+'.lock')).open('a+b')
        lock.seek(0)
        msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
        locks.append(lock)
    spark=session()
    spark.sparkContext.setLogLevel('ERROR')
    try:
        queries=[start(spark,m,args.once) for m in modes]
        while True:
            for m,q in zip(modes,queries):
                if q.exception(): raise q.exception()
                save(state/(m+'.json'),dict(checked=utc(),active=q.isActive,id=str(q.id),status=q.status,
                     progress=json.loads(q.lastProgress.json) if q.lastProgress else None))
            if all(not q.isActive for q in queries): break
            time.sleep(5)
    finally:
        spark.stop()
