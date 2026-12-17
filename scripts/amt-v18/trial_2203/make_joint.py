"""Six-table transactional workload for a bounded joint correctness test.
Empty-start, net changes only. An unknown account field stays unknown until an explicit diff.
"""
from pathlib import Path
import duckdb, hashlib, struct, sys, json, collections, time
base=Path('/root/asct_codex')
acct=base/'xatu_accounts_20261212'
stor=base/'xatu_first10m_20261209'
db=duckdb.connect(config={'threads':2,'memory_limit':'3GB'})
db.execute("set temp_directory=''")
frame=struct.Struct('>IB20s32s40s')
def digest(p):
    h=hashlib.sha256()
    with p.open('rb') as f:
        for chunk in iter(lambda:f.read(1024*1024),b''):h.update(chunk)
    return h.hexdigest()

def tables(n):
    sources={}
    for t in ['balance_reads','balance_diffs','nonce_reads','nonce_diffs','storage_reads','storage_diffs']:
        if t.startswith('storage'):
            p=stor/('raw' if t=='storage_diffs' else 'storage_reads_projected')/f'{n}.parquet'
            sha=digest(p)
        else:
            p=acct/'projected'/t/f'{n}.parquet'
            sha=digest(p)
            meta=json.loads((acct/'metadata'/t/f'{n}.json').read_text())
            if sha!=meta['projected_sha256']:raise ValueError(p)
        addr='contract_address' if t=='storage_reads' else 'address'
        more=''
        if t.startswith('storage'):more=',from_hex(substr(decode(slot),3)) s'
        if t=='storage_diffs':more+=',from_hex(substr(decode(to_value),3)) v'
        if t in ('balance_diffs','nonce_diffs'):more+=',to_value v'
        db.execute(f"""create or replace temp table {t} as select block_number b, transaction_index tx,
            from_hex(substr(decode({addr}),3)) a {more} from '{p}'""")
        keys='b,tx,a,s' if t.startswith('storage') else 'b,tx,a'
        rows,unique,invalid=db.execute(f"""select count(*), count(distinct ({keys})),
            count(*) filter(where b is null or b not between {n} and {n+999} or tx is null or a is null or octet_length(a)!=20) from {t}""").fetchone()
        if rows!=unique or invalid:raise ValueError((p,rows,unique,invalid))
        sources[t]=dict(path=str(p),rows=rows,sha256=sha)
    return sources

sql="""
with ar as (select b,tx,a from balance_reads union select b,tx,a from nonce_reads),
ad as (select b,tx,a,x.v bal,y.v nonce from balance_diffs x full join nonce_diffs y using (b,tx,a))
select b,tx,phase,typ,a,s,bal,nonce,slotval from (
select b,tx,0 phase,0 typ,a,NULL::blob s,NULL::blob bal,NULL::ubigint nonce,NULL::blob slotval from ar
union all select b,tx,0,1,a,s,null,null,null from storage_reads
union all select b,tx,1,0,a,null,bal,nonce,null from ad
union all select b,tx,1,1,a,s,null,null,v from storage_diffs
) order by b,tx,phase,typ,a,s
"""
def make(lo,hi):
    t0=time.time()
    stats=collections.Counter()
    paths={}
    name=f'joint_{lo}_{hi}'
    out=Path(name+'.bin')
    with out.open('xb') as f:
        f.write(b'LOWDXA01'+struct.pack('>II',lo,hi))
        for n in range(lo//1000*1000,hi+1,1000):
            paths[n]=tables(n)
            cursor=db.execute(sql)
            block=max(n,lo)
            buf=bytearray()
            def emit():
                f.write(struct.pack('>II',block,len(buf)//frame.size))
                f.write(buf)
                stats['blocks']+=1
                stats['ops']+=len(buf)//frame.size
                if not buf:stats['empty']+=1
                buf.clear()
            while batch:=cursor.fetchmany(32768):
                for b,tx,phase,typ,a,s,bal,nonce,v in batch:
                    if b<lo or b>hi:continue
                    while block<b:
                        emit()
                        block+=1
                    if b!=block:raise ValueError(b)
                    if typ and (s is None or len(s)!=32):raise ValueError('slot')
                    if not phase:
                        op=4 if typ else 0
                        raw=b''
                        stats['slot_read' if typ else 'account_read']+=1
                    elif typ:
                        if v is None or len(v)!=32:raise ValueError('storage value')
                        op=6 if v==bytes(32) else 5
                        raw=v
                        stats['slot_delete' if op==6 else 'slot_write']+=1
                    else:
                        op=int(bal is not None)+2*int(nonce is not None)
                        if not op or (bal is not None and len(bal)!=32):raise ValueError('account')
                        raw=(bal[::-1] if bal is not None else bytes(32))+struct.pack('>Q',nonce or 0)
                        stats['account_write']+=1
                        stats['account_mask_'+str(op)]+=1
                    buf+=frame.pack(tx,op,a,s or b'',raw)
            while block<=min(hi,n+999):
                emit()
                block+=1
        f.write(b'LOWDEND1'+struct.pack('>Q',stats['ops']))
    info=dict(first=lo,last=hi,sha256=digest(out),counts=dict(stats),source=paths,seconds=time.time()-t0)
    Path(name+'.json').write_text(json.dumps(info,indent=2))
    print(name,stats,flush=True)
if __name__=='__main__':
    make(int(sys.argv[1]),int(sys.argv[2]))
