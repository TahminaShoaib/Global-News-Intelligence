"""Offline restart, gap and integrity tests using three real historical archives."""
import json,sqlite3,sys,tempfile
from datetime import datetime
from pathlib import Path
root=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/'src/ingestion'))
from live_events import poll,FMT,STEP

def test_recovery():
    samples=json.loads((root/'reports/phase_1/backfill_20261209_20261216211500.json').read_text())['files'][-3:]
    start=datetime.strptime(samples[0]['interval_utc'],FMT)-STEP
    manifest=[f"{x['compressed_bytes']} {x['md5']} {x['url']}" for x in samples]
    blobs={Path(x['archive']).name:(root/x['archive']).read_bytes() for x in samples}
    middle=Path(samples[1]['archive']).name
    def fetch(name,tail=None):
        if name=='lastupdate.txt': return manifest[-1].encode()
        if name=='masterfilelist.txt': return '\n'.join(manifest).encode()
        return blobs[name]
    with tempfile.TemporaryDirectory(dir=root/'temp') as tmp:
        folder=Path(tmp)
        good=blobs[middle]
        blobs[middle]=good[:-1]+bytes([good[-1]^1])
        def run():
            db=sqlite3.connect(folder/'test.sqlite')
            try: return poll(db,folder,start,fetch)
            finally: db.close()
        first=run()
        assert first['missing']==1 and first['added']==2 and first['errors']
        assert not list(folder.rglob(middle))
        blobs[middle]=good
        second=run()
        assert second['added']==1 and second['missing']==0
        assert second['live_rows']==sum(x['rows'] for x in samples)
        blobs.clear()
        assert run()['added']==0 and len(list(folder.rglob('*.CSV')))==3

if __name__=='__main__':
    test_recovery()
    print('PASS checksum rejection, restart, missing interval recovery and duplicate prevention')
