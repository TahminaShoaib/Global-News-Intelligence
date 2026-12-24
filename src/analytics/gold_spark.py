"""Aggregate immutable Silver parts with local Spark SQL. Called by refresh_gold.py."""
import json,sys
from pathlib import Path
import pandas as pd
from pyspark.sql import SparkSession

SQL="""
select date_trunc('hour', DATEADDED) hour_utc,
       coalesce(nullif(trim(ActionGeo_CountryCode),''),'Unknown') country,
       count(*) event_count, sum(NumMentions) media_mentions,
       count(NumMentions) events_with_mentions,
       sum(AvgTone) tone_sum,count(AvgTone) events_with_tone,
       sum(NumArticles) articles_sum,count(NumArticles) events_with_articles,
       sum(NumSources) sources_sum,count(NumSources) events_with_sources,
       count_if(QuadClass=1) quad1_events,count_if(QuadClass=2) quad2_events,
       count_if(QuadClass=3) quad3_events,count_if(QuadClass=4) quad4_events,
       count_if(QuadClass is null or QuadClass not in (1,2,3,4)) unknown_quad_events,
       count_if(DATEADDED is null) invalid_time
from events group by 1,2
"""

def run(jobs):
    spark=(SparkSession.builder.master('local[2]').appName('GDELT Gold refresh')
        .config('spark.sql.session.timeZone','UTC').config('spark.ui.enabled','false')
        .config('spark.ui.showConsoleProgress','false').config('spark.sql.shuffle.partitions','4')
        .config('spark.driver.host','127.0.0.1').config('spark.driver.bindAddress','127.0.0.1')
        .config('spark.sql.parquet.enableVectorizedReader','false').getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    try:
        for job in jobs:
            files=[Path(p).resolve().as_uri().replace('%3D','=') for p in job['files']]
            spark.read.parquet(*files).createOrReplaceTempView('events')
            result=spark.sql(SQL).toPandas()
            if result.invalid_time.sum() or result.event_count.sum()!=job['rows']:
                raise ValueError('Unbalanced Spark result')
            path=Path(job['out'])
            tmp=path.with_suffix('.partial')
            result.drop(columns='invalid_time').to_parquet(tmp,index=False)
            tmp.replace(path)
            print(path,len(result),result.event_count.sum(),flush=True)
    finally:
        spark.stop()

if __name__=='__main__':
    run(json.loads(Path(sys.argv[1]).read_text()))
