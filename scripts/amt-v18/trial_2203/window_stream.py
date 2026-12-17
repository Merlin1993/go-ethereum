"""Regenerate LOWDXA01 windows in RAM, compare counts, retain only digests."""
import os,sys,time,struct,hashlib,json,datetime,shutil,concurrent.futures,collections
from pathlib import Path as P
home=P(__file__).resolve().parent
os.chdir(home)
ref=P('..')
manifest=ref/'files.jsonl'
def sha(file):return hashlib.sha256(P(file).read_bytes()).hexdigest()
files=sha(manifest)
assert files==json.loads((ref/'files_status.json').read_text())['manifest_sha256']
countsum=sha(ref/'expected_counts.json')
assert countsum==json.loads((ref/'reconcile.json').read_text())['counts_sha256']
windows=json.loads((ref/'expected_counts.json').read_text())['windows']
prefix=json.loads((ref/'prefix_105/windows.json').read_text())
assert len(windows)==611
id=sha(__file__)+':'+sha('make_joint.py')+':'+files+':'+countsum
out=P('stream')
out.mkdir(exist_ok=True)
def save(p,v):
 q=p.with_suffix('.part')
 q.write_text(json.dumps(v,indent=2));q.replace(p)
def now():return datetime.datetime.now(datetime.timezone.utc).isoformat()
def check(ok,x):
 if not ok:raise ValueError(x)
inputs={}
for line in manifest.read_text().splitlines():
 for t,k,n,size,h,rows in json.loads(line):
  if k in ('projected','input'):inputs[n,t]=h
def initialize():
 global m,db,duckdb
 import make_joint as m
 import duckdb
 m.db.close()
 db=duckdb.connect(config=dict(threads=1,memory_limit='4GB'))
 db.execute("set temp_directory=''")
def tables(n):
 paths={}
 decoded=json.loads((ref/'decoded'/f'{n}.json').read_text())
 check(decoded['ok'],n)
 for t in ('balance_reads','balance_diffs','nonce_reads','nonce_diffs','storage_reads','storage_diffs'):
  if t.startswith('storage'):p=m.stor/('raw' if t=='storage_diffs' else 'storage_reads_projected')/f'{n}.parquet'
  else:p=m.acct/'projected'/t/f'{n}.parquet'
  check(m.digest(p)==inputs[n,t],(n,t))
  addr='contract_address' if t=='storage_reads' else 'address'
  more=''
  if t.startswith('storage'):more=',from_hex(substr(decode(slot),3)) s'
  if t=='storage_diffs':more+=',from_hex(substr(decode(to_value),3)) v'
  if t in ('balance_diffs','nonce_diffs'):more+=',to_value v'
  paths[t]=f"select block_number b, transaction_index tx,from_hex(substr(decode({addr}),3)) a {more} from '{p}'"
 return paths,sum(decoded['tables'].values())
def generate(i,emitfile=None):
 dst=out/f'w{i:03}.json'
 w=windows[i-1]
 if dst.exists() and emitfile is None:
  r=json.loads(dst.read_text());check(r['id']==id and r['i']==i,'different build');return r
 start=time.time();lo=w['first'];hi=w['last']
 whole=hashlib.sha256();h=hashlib.sha256()
 def send(b):
  whole.update(b)
  if emitfile:emitfile.write(b)
 send(struct.pack('>8sII',b'LOWDXA01',lo,hi))
 stats=collections.Counter()
 batchbuf=bytearray()
 def flush():
  if batchbuf:
   h.update(batchbuf);send(batchbuf);batchbuf.clear()
 for n in range(lo//1000*1000,hi+1,1000):
  paths,rows=tables(n)
  stride=max(20,min(1000,1300000000//max(rows,1)))
  for first in range(max(lo,n),min(n+999,hi)+1,stride):
   last=min(first+stride-1,n+999,hi)
   for t,q in paths.items():
    db.execute(f"create or replace temp view {t} as {q} where block_number between {first} and {last}")
   cur=db.execute(m.sql)
   block=first;buf=bytearray();prev=None
   def closeblock():
    count=len(buf)//97
    batchbuf.extend(struct.pack('>II',block,count));batchbuf.extend(buf)
    if len(batchbuf)>=1<<20:flush()
    stats['blocks']+=1;stats['ops']+=count
    if not count:stats['empty']+=1
    buf.clear()
   while batch:=cur.fetchmany(8192):
    for b,tx,phase,typ,a,s,bal,nonce,v in batch:
     while block<b:closeblock();block+=1
     order=(b,tx,phase,typ,a,s)
     if block!=b or b>last or (prev is not None and prev>=order):raise ValueError(('sequence',order))
     prev=order
     if not phase:
      op=4 if typ else 0;raw=b''
      stats['slot_read' if typ else 'account_read']+=1
     elif typ:
      op=6 if v==bytes(32) else 5;raw=v
      stats['slot_delete' if op==6 else 'slot_write']+=1
     else:
      op=int(bal is not None)+2*int(nonce is not None)
      raw=(bal[::-1] if bal is not None else bytes(32))+struct.pack('>Q',nonce or 0)
      stats['account_write']+=1;stats['account_mask_'+str(op)]+=1
     buf.extend(m.frame.pack(tx,op,a,s or b'',raw))
   while block<=last:closeblock();block+=1
 flush();send(struct.pack('>8sQ',b'LOWDEND1',stats['ops']))
 for k,v in w.items():
  if k not in ('first','last','compact'):check(stats[k]==v,(i,k,stats[k],v))
 if i<=len(prefix):check(h.hexdigest()==prefix[i-1]['framed_input_sha256'],('prefix digest',i))
 r=dict(i=i,id=id,first=lo,last=hi,counts=dict(stats),sha256=whole.hexdigest(),framed_input_sha256=h.hexdigest(),seconds=time.time()-start)
 if emitfile:
  old=json.loads(dst.read_text())
  check(old['id']==id and old['sha256']==r['sha256'],'stream drift')
 else:save(dst,r)
 return r
if __name__=='__main__':
 if sys.argv[1:]:
  initialize()
  if sys.argv[1]=='emit':
   p=P(sys.argv[3])
   with p.with_suffix('.bin').open('xb') as f:r=generate(int(sys.argv[2]),f)
   save(p.with_suffix('.json'),r)
  else:
   for k in sys.argv[1:]:
    r=generate(int(k));print(k,r['counts']['ops'],r['seconds'],flush=True)
  sys.exit()
 s=dict(status='running',start=now(),pid=os.getpid(),verified=0,ops=0,errors=[],workers=6,formal_launch=False,id=id)
 def update():
  s.update(updated=now(),free_gib=round(shutil.disk_usage('.').free/2**30,1))
  save(P('stream_status.json'),s)
  check(s['free_gib']>50,'space')
 update()
 order=[1,3,32,105,147,611,550,306]
 order+=sorted(set(range(1,612))-set(order))
 try:
  with concurrent.futures.ProcessPoolExecutor(max_workers=6,initializer=initialize) as pool:
   for k in range(0,len(order),24):
    jobs={pool.submit(generate,i):i for i in order[k:k+24]}
    for f in concurrent.futures.as_completed(jobs):
     try:r=f.result()
     except Exception as e:
      s['errors'].append([jobs[f],repr(e)]);print('error',jobs[f],repr(e),flush=True)
     else:
      s['verified']+=1;s['ops']+=r['counts']['ops']
     update()
    check(len(s['errors'])<3,'multiple errors')
  check(s['verified']==611 and not s['errors'] and s['ops']==9209270749,'incomplete')
  save(P('stream_all.json'),[json.loads((out/f'w{i:03}.json').read_text()) for i in range(1,612)])
  s.update(status='pass',sha256=sha('stream_all.json'))
 except BaseException:
  s['status']='stopped';raise
 finally:update()
