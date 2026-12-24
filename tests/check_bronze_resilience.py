import sys, io, zipfile
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src/ingestion'))
import live_events as m
from unittest.mock import patch
import tempfile,sqlite3,hashlib
from pathlib import Path
import requests
k="20261219223000"
name=k+".export.CSV.zip"
buffer=io.BytesIO()
with zipfile.ZipFile(buffer,'w') as archive:
 archive.writestr(name[:-4],b'1'+b'\t'*60+b'\n')
blob=buffer.getvalue()
meta=len(blob),hashlib.md5(blob).hexdigest()
with patch.object(m,'download',side_effect=[requests.HTTPError('404'),blob]) as d:
 assert m.get(name,expected=meta)==blob and d.call_args.args[0]==m.ORIGIN
with patch.object(m,'download',side_effect=[b'wrong',blob]):
 assert m.get(name,expected=meta)==blob
with patch.object(m,'download',side_effect=[b'wrong',b'bad']):
 try:m.get(name,expected=meta)
 except ValueError:pass
 else:raise AssertionError()
with tempfile.TemporaryDirectory() as t:
 db=sqlite3.connect(':memory:')
 folder=Path(t)
 fetch=lambda f: (f'{meta[0]} {meta[1]} {m.BASE}{name}'.encode() if f=='lastupdate.txt' else blob)
 run=lambda:m.poll(db,folder,m.datetime.strptime(k,m.FMT)-m.STEP,fetch)
 assert run()['added']==1
 next(folder.rglob('*.CSV')).write_bytes(b'bad')
 assert run()['repaired']==1
 next(folder.rglob('*.zip')).write_bytes(b'bad')
 assert run()['repaired']==1 and run()['added']==0
 db.close()
print('PASS 404, digest mismatch, double failure, damaged CSV/ZIP, idempotence')
