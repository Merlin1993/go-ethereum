from pathlib import Path as P
import json,sys,os,subprocess,hashlib,time,struct,csv,base64,shutil,datetime
lab=P(__file__).resolve().parent
trial=lab.parent
sys.path.insert(0,str(trial))
import window_stream as w
os.chdir(trial)
def read(p):return json.loads(P(p).read_text())
def save(p,data):
    p=P(p)
    tmp=p.with_suffix('.partial')
    tmp.write_text(json.dumps(data,indent=2))
    tmp.replace(p)
def chk(ok,detail):
    if not ok:raise RuntimeError(detail)
def stamp():return datetime.datetime.now(datetime.timezone.utc).isoformat()
def space():return round(shutil.disk_usage(lab).free/2**30,3)
def sha(p):
    h=hashlib.sha256()
    with open(p,'rb') as f:
        while b:=f.read(2**20):h.update(b)
    return h.hexdigest()
binary=lab/'amt.test'
binsha=sha(binary)
ref=read(trial/'stream_reconciled.json')
check=read(trial/'stream_final_status.json')
chk(check['status']=='pass' and check['ops']==9209270749 and check['id']==w.id and check['verified']==len(ref)==611 and check['sha256']==sha(trial/'stream_reconciled.json'),'stream')
prefix=trial.parent/'prefix_105/joint_0_1720319.bin'
dense=trial.parent.parent/'xatu_joint_lowd_20261214/joint_9000000_9000999'
for i,(m,u) in enumerate(zip(ref,w.windows),1):
    chk(m['id']==w.id and m['i']==i and m['first']==u['first']==(i-1)*16384 and m['last']==u['last']==min(i*16384,10000000)-1,i)
    chk(all(m['counts'].get(k,0)==v for k,v in u.items() if k not in ['compact','first','last']),i)
def feed(pipe,m):
    i=m['i']
    if i==0:
        with open(str(dense)+'.bin','rb') as f:shutil.copyfileobj(f,pipe,2**20)
    elif i<=105:
        n=m['counts']['ops']
        size=m['counts']['blocks']*8+n*97
        with prefix.open('rb') as f:
            f.seek(16+8*m['first']+97*sum(x['counts']['ops'] for x in ref[:i-1]))
            pipe.write(struct.pack('>8sII',b'LOWDXA01',m['first'],m['last']))
            while size:
                b=f.read(min(2**20,size))
                chk(b,'truncated prefix')
                pipe.write(b)
                size-=len(b)
            pipe.write(struct.pack('>8sQ',b'LOWDEND1',n))
    else:
        if not hasattr(w,'db'):
            w.initialize()
            w.db.execute("SET enable_progress_bar=false")
            w.db.execute("set memory_limit='12GB'")
        r=w.generate(i,pipe)
        chk(all(r[k]==m[k] for k in ['sha256','framed_input_sha256','counts','id']),i)
    pipe.flush()
def rows(out):
    with (out/'results/asct_trace_stress.csv').open() as f:return list(csv.DictReader(f))
def verify(row,m,ops,first,offset=0):
    i=m['i']
    c=m['counts']
    r=c.get('account_read',0)+c.get('slot_read',0)
    a=c.get('account_write',0)+c.get('slot_write',0)
    d=c.get('slot_delete',0)
    end=m['last']+1
    want=dict(First_Block=m['first'],Last_Block=end-1,Total_Batches=end-first,Window_Operations=c['ops'],Total_Operations=ops,Reads=r,Writes=a,Deletes=d,Executed_Gets=r,Executed_Puts=a,Executed_Deletes=d,Path_Buffered_Bytes=0,Path_Diff_Bytes=0,Block_All_N=c['blocks'],Proof_Verify_Count=int(row['Block_Unique_Buckets_Total']))
    if i:want.update(Archive_Round_Completed=(end-offset)//524288,Archive_Round_Progress=(end-offset)%524288)
    for k,v in want.items():chk(int(row[k])==v,(i,k,row[k],v))
    chk(row['Input_SHA256']==m['framed_input_sha256'] and row['Manual_Compact']==str(end%524288==0 or end==10000000).lower(),(i,'hash/compact'))
def run(path,seq,prev=None,report=lambda **args:None):
    path.mkdir()
    inp=path/'input'
    inp.mkdir()
    out=path/'replay'
    first=seq[0]['first']
    last=seq[-1]['last']
    normal=seq[0]['i']>0
    save(inp/'manifest.json',seq)
    for m in seq:save(inp/('b%d.json'%m['first']),m)
    args=read(trial/('r35' if normal else 'r2')/'amt_continuous.json')['args']
    opts={'-traceStress'+k:str(v) for k,v in dict(BaseDir=out,InputDir=inp,StartBlock=first,EndBlock=last).items()}
    args=[str(binary)]+[x for x in args[1:] if x.split('=')[0] not in opts]+[k+'='+v for k,v in opts.items()]
    env=os.environ.copy()
    env.update(JOINT_RESUME=str(prev or ''),GOMAXPROCS='20',GOMEMLIMIT='36GiB')
    for x in ('MPT_OP_TRACE','JOINT_KILL_TEST'):env.pop(x,None)
    chk(space()>56 and sha(binary)==binsha,'space/binary')
    info=dict(start=stamp(),binary=binsha,args=args,resume=str(prev or ''),free=space(),gomaxprocs=20,gomemlimit='36GiB')
    save(path/'command.json',info)
    print(stamp(),path,first,last,flush=True)
    with (path/'replay.log').open('x') as log:
        p=subprocess.Popen(args,env=env,stdin=subprocess.PIPE,stdout=log,stderr=subprocess.STDOUT)
        try:
            total=0
            for index,m in enumerate(seq,1):
                chk(space()>55,('reserve before window',m['i']))
                report(stage='running',pid_go=p.pid,current=m['i'],segment=path.name)
                feed(p.stdin,m)
                total+=m['counts']['ops']
                if index==len(seq):p.stdin.close()
                while True:
                    try:
                        data=rows(out)
                        if len(data)==index and data[-1].get('Window_Root') is not None and (out/'results/asct_trace_stress.csv').read_bytes().endswith(bytes([10])):break
                    except FileNotFoundError:pass
                    chk(p.poll() is None,('stopped',m['i'],p.returncode))
                    time.sleep(0.5)
                row=data[-1]
                verify(row,m,total,first,0 if prev else first)
                print(stamp(),'verified',m['i'],m['last'],total,space(),flush=True)
                report(stage='window_checked',checked=m['i'],last_block=m['last'],operations=sum(x['counts']['ops'] for x in ref[:m['i']]),root=row['Window_Root'])
            report(stage='saving_checkpoint')
            rc=p.wait()
            chk(rc==0,('AMT exit',rc))
        finally:
            if p.poll() is None:
                p.terminate()
                p.wait()
            info.update(end=stamp(),exit=p.returncode,free_end=space())
            save(path/'command.json',info)
    s=read(out/'results/summary.json')
    cp=read(out/'checkpoint.json')
    chk('PASS' in (path/'replay.log').read_text() and read(out/'run_status.json')['status']=='completed','completion')
    chk(s['first_block']==first and s['last_block']==last and s['operations']==total and s['block_count']==last-first+1,'summary')
    chk(s['prunes_done']==cp['Blocks']==(last+1 if prev else last-first+1) and cp['Next']==last+1,'prunes')
    chk(cp['Ops']==(sum(x['counts']['ops'] for x in ref[:seq[-1]['i']]) if prev else total),'operations')
    chk(sum(int(x['Proof_Verify_Count']) for x in data)==s['block_redemption_distributions']['distinct_buckets_total'],'proofs')
    chk(base64.b64decode(cp['Root']).hex()==row['Window_Root'] and cp['Accounts']==sha(out/'accounts.bin') and len(cp['Digest'])==64,'checkpoint')
    if prev:chk('REOPENED next='+str(first) in (path/'replay.log').read_text(),'reopen')
    save(path/'checked.json',cp)
    return out
if __name__=='__main__':
    root=lab/sys.argv[1]
    root.mkdir()
    x=run(root/'first',ref[:32])
    y=run(root/'restart',ref[32:35],x)
    chk(read(y/'checkpoint.json')==read(trial/'r35/amt_continuous/checkpoint.json'),'prefix state')
    chk([r['Window_Root'] for r in rows(x)+rows(y)]==[r['Window_Root'] for r in rows(trial/'r35/amt_continuous')],'window roots')
    m=read(str(dense)+'.json')
    m.update(i=0,framed_input_sha256=rows(trial/'r2/amt_continuous')[0]['Input_SHA256'])
    z=run(root/'dense',[m])
    chk(read(z/'checkpoint.json')==read(trial/'r2/amt_continuous/checkpoint.json'),'active state')
    save(root/'pass.json',dict(status='pass',binary=binsha,windows=35,proofs=rows(z)[0]['Proof_Verify_Count']))
    print('PILOT PASS')
