"""Compare all accepted Kafka file IDs and unique event IDs against Bronze."""
from pathlib import Path
import json,sqlite3,sys
import pyarrow.parquet as pq
root=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/'src/ingestion'))
from publish_events import batches
out={}
for mode in ['live','replay']:
    folder=root/'checkpoints/silver'/mode
    db=sqlite3.connect((folder/'sink.sqlite').as_uri()+'?mode=ro',uri=True)
    reports=[json.loads(x[0]) for x in db.execute('select report from batches order by id')]
    files=[root/f for r in reports for f in r['files'] if '/silver/' in (root/f).as_posix()]
    seen={}
    for f in files:
        data=pq.ParquetFile(f).read(columns=['GLOBALEVENTID','file_id','replay_flag','kafka_offset','kafka_partition'])
        for row in data.to_pylist():
            assert row['replay_flag']==(mode=='replay')
            key=row['GLOBALEVENTID']
            assert key not in seen
            seen[key]=row['file_id']
    assert seen==dict(db.execute('select id,file_id from accepted'))
    source=batches(None) if mode=='live' else [batches(t)[0] for t in sorted(set(seen.values()))]
    expected=set()
    for t,_,n,path,_ in source:
        ids=[line.split(b'\t',1)[0].decode() for line in path.with_suffix('').read_bytes().splitlines()]
        assert len(ids)==n
        expected.update(ids)
    assert expected==set(seen),(len(expected),len(seen))
    out[mode]=dict(distinct_ids=len(seen),files=len(source),batches=len(reports),
        duplicates=sum(x['duplicates'] for x in reports),quarantine=sum(x['quarantine'] for x in reports))
    db.close()
print(json.dumps(out,indent=2))
