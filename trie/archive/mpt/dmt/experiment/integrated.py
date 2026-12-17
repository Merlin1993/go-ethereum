"""Exercise both native AMT schemes and a closed DB restart, without an overlay."""
import argparse
import base64
import csv
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time

cli = argparse.ArgumentParser()
cli.add_argument('lock', type=Path)
cli.add_argument('inputs', type=Path)
cli.add_argument('out', type=Path)
args = cli.parse_args()
out = args.out.resolve()
out.mkdir(parents=True, exist_ok=False)
inp = args.inputs.resolve()
repo = Path(__file__).resolve().parents[5]
binary = out / 'v20.test.exe'
subprocess.run(['go','test','-c','-o',str(binary),'./trie/archive'],cwd=repo,check=True)
params = json.loads(args.lock.read_text(encoding='utf-8-sig'))['segments'][0]['args'][1:]
stream = (inp/'joint.bin').read_bytes()
windows = json.loads((inp/'manifest.json').read_text())
sha = lambda data: hashlib.sha256(data).hexdigest()


def require(ok, message):
    if not ok:
        raise ValueError(message)


def save(path, obj):
    path.write_text(json.dumps(obj, indent=2), encoding='utf-8')


require(len(windows)==5 and windows[-1]['last']==81919, 'expected five V18 windows')
parts = []
pos = 0
for w in windows:
    end = pos + 32 + 8*w['blocks'] + 97*w['ops']
    frame = stream[pos:end]
    meta = json.loads((inp / ('b%d.json' % w['first'])).read_text())
    require(sha(frame) == meta['sha256'] and sha(frame[16:-16]) == w['framed_input_sha256'], 'input hash')
    parts.append(frame)
    pos = end
require(pos == len(stream), 'trailing bytes')
save(out/'build.json',dict(binary=sha(binary.read_bytes()),stream=sha(stream),lock=sha(args.lock.read_bytes()),
     go=subprocess.check_output(['go','version'],text=True).strip(),GOMAXPROCS=8,GOMEMLIMIT='4GiB'))


def run(scheme, depth, first=0, end=5, resume=None):
    name = f'{scheme}_d{depth}_w{first+1}_{end}'
    target = out/name
    overrides = {'traceStressBaseDir':target, 'traceStressInputDir':inp,
                 'traceStressShardDepthBits':depth, 'traceStressStartBlock':windows[first]['first'],
                 'traceStressEndBlock':windows[end-1]['last'], 'test.timeout':'8m'}
    cmd = [str(binary)]
    if scheme=='dmt':
        overrides['traceStressCuckooSlots']=5
    for arg in params:
        key = arg[1:].split('=')[0]
        cmd.append(f'-{key}={overrides[key]}' if key in overrides else arg)
    cmd.append('-traceStressBucketScheme='+scheme)
    cmd.append('-traceStressCheckValues=true')
    require([v for v in cmd if v.startswith('-test.run')] == ['-test.run=^TestArchiveStemTraceStress$'], 'wrong test')
    require(all(f'-{k}={v}' in cmd for k,v in overrides.items()), 'settings')
    env = {k:v for k,v in os.environ.items() if not k.startswith(('MPT_', 'JOINT_'))}
    env.update(GOMAXPROCS='8', GOMEMLIMIT='4GiB')
    if resume:
        env['JOINT_RESUME']=str(out/resume)
    start = time.time()
    with (out/(name+'.log')).open('xb') as log:
        r = subprocess.run(cmd, cwd=out, env=env, input=b''.join(parts[first:end]), stdout=log, stderr=subprocess.STDOUT)
    save(out/(name+'.json'),dict(command=cmd,resume=resume,exit=r.returncode,start=start,end=time.time()))
    require(r.returncode==0, name+' failed, see '+name+'.log')
    check = json.loads((target/'checkpoint.json').read_text())
    metadata = json.loads((target/'metadata.json').read_text())
    require(metadata['bucket_scheme']==scheme and metadata['check_values'] and check['Depth']==depth, 'configuration')
    require((metadata['archive_bucket_capacity'],metadata['cuckoo_buckets'],metadata['cuckoo_slots'])==
            ((128,32,5) if scheme=='dmt' else (100,32,4)), 'filter geometry')
    require(check['Blocks']==end*16384 and check['Ops']==sum(w['ops'] for w in windows[:end]), 'totals')
    with (target/'results/asct_trace_stress.csv').open() as f:
        rows = list(csv.DictReader(f))
    require(len(rows)==end-first, 'window count')
    for row, w in zip(rows,windows[first:end]):
        require(row['Input_SHA256']==w['framed_input_sha256'] and int(row['Window_Operations'])==w['ops'], 'window digest')
    print(name, check['Entries'], check['Digest'], flush=True)
    return name, check, rows


results = {}
for depth in (8,12,19):
    name, d, rows = run('dmt', depth)
    _, e, baseline = run('ecmh', depth)
    ref = json.loads((inp.parent / f'check_d{depth}' / 'replay/checkpoint.json').read_text())
    require(e['Root']==ref['Root'], 'ECMH regression')
    for field in ('Digest','Accounts','Entries','Hot','Ops','Blocks','Version'):
        require(d[field]==e[field]==ref[field], field)
    # Compare epoch and rotation cursor. Bucket sequence and payload sizes depend on capacity.
    require(base64.b64decode(d['Schedule'])[1:6]==base64.b64decode(e['Schedule'])[1:6] and d['Entries']==9140, 'schedule or entries')
    for row,old in zip(rows,baseline):
        for key in ('Reads','Writes','Deletes','Proof_Redemptions'):
            require(row[key]==old[key],key)
        for observation in (row,old):
            require(int(observation['Proof_Verify_Count'])==int(observation['Block_Unique_Buckets_Total']), 'audit count')
    if depth==8:
        require(max(int(row['Bucket_Occupancy_Max']) for row in rows)==128,'no full DMT bucket')
    if depth!=19:
        require(d['Root']!=e['Root'], 'no DMT commitment in root')
    else:
        require(d['Root']==e['Root'], 'hot-only root')
    keys = ('Proof_Redemptions','Proof_Verify_Count','Block_Unique_Proof_Bytes_Total')
    results[depth] = dict(dmt=d,ecmh=e,metrics={
        k:[sum(int(row[k]) for row in group) for group in (rows,baseline)] for k in keys})
    if depth==8:
        part,_,before = run('dmt',depth,0,4)
        _,continued,after = run('dmt',depth,4,5,part)
        require(continued==d,'reopen checkpoint mismatch')
        require([r['Window_Root'] for r in before+after]==[r['Window_Root'] for r in rows], 'reopen roots')
        results[depth]['restart_matches']=True
    save(out/'checked.json',results)
print('PASS')
