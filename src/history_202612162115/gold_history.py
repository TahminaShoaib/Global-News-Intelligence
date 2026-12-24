"""Spark aggregation for the reconciled snapshot. Run from the project root."""
from pathlib import Path
import json,time
import pandas as pd
from pyspark.sql import SparkSession, functions as F
base=Path('data/history_202612162115')
if not (base/'silver.json').exists():
    raise RuntimeError('Complete clean_history.py first')
days=json.loads((base/'silver.json').read_text())
spark=(SparkSession.builder.master('local[2]').appName('GDELT historical country hours')
       .config('spark.ui.enabled','false').config('spark.ui.showConsoleProgress','false')
       .config('spark.sql.session.timeZone','UTC').config('spark.sql.shuffle.partitions','8')
       .config('spark.sql.parquet.enableVectorizedReader','false').getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
try:
    paths=[p.resolve().as_uri().replace('%3D','=') for p in (base/'silver').glob('date=*/*.parquet')]
    events=spark.read.parquet(*paths)
    quad=F.col('QuadClass')
    grouped=events.groupBy(F.date_trunc('hour','DATEADDED').alias('hour_utc'),
        F.trim('ActionGeo_CountryCode').alias('action_country_code')).agg(
        F.count('*').alias('recorded_events'),F.sum('NumMentions').alias('media_mentions'),
        F.count('NumMentions').alias('events_with_mentions'),F.round(F.avg('AvgTone'),8).alias('average_event_tone'),
        F.count('AvgTone').alias('events_with_tone'),
        *[F.count_if(quad==i).alias(f'quad{i}_events') for i in range(1,5)],
        F.count_if(quad.isNull() | ~quad.isin(1,2,3,4)).alias('unknown_quad_events'))
    grouped=grouped.withColumn('country_label',F.coalesce('action_country_code',F.lit('Unknown')))
    for i in range(1,5):
        grouped=grouped.withColumn(f'quad{i}_share',F.round(F.try_divide(F.col(f'quad{i}_events'),
            F.col('recorded_events')-F.col('unknown_quad_events')),8))
    print('Computing Spark indicators',flush=True)
    data=grouped.toPandas()
    assert data.filter(regex='^.*quad.*_events$').sum(axis=1).eq(data.recorded_events).all()
    assert not data.duplicated(['hour_utc','action_country_code']).any()
    hours=pd.date_range('2026-11-09','2026-12-16 21:00',freq='h')
    assert list(sorted(data.hour_utc.unique()))==list(hours)
    data['complete_hour']=data.hour_utc<hours[-1]
    for d in days:
        part=data[data.hour_utc.dt.strftime('%Y-%m-%d')==d['day']]
        assert part.recorded_events.sum()==d['silver']
        assert part.loc[part.action_country_code.isna(),'recorded_events'].sum()==d['unknown']
        folder=base/'gold'/'hourly'/('date='+d['day'])
        folder.mkdir(exist_ok=True,parents=True)
        part.sort_values(['hour_utc','country_label']).to_parquet(folder/'part-000.parquet',index=False)
    print(len(data),data.recorded_events.sum(),data.media_mentions.sum(),spark.version)
finally:
    spark.stop()
