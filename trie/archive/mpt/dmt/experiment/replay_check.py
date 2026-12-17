"""Run only five validated V18 Xatu windows with a test-only DMT shadow."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess

here = Path(__file__).resolve().parent
repo = here.parents[4]
archive = repo / 'trie/archive'
parser = argparse.ArgumentParser()
parser.add_argument('lock', type=Path)
parser.add_argument('inputs', type=Path)
parser.add_argument('output', type=Path)
parser.add_argument('--depth', type=int, choices=[8, 12, 19], default=12)
a = parser.parse_args()
out = a.output.resolve()
inp = a.inputs.resolve()
out.mkdir(parents=True, exist_ok=False)
overlay = {}


def replace(path, edits):
    src = archive / path
    dst = out / src.name
    code = src.read_text(encoding='utf-8')
    for old, new in edits:
        if code.count(old) != 1:
            raise ValueError(f'unexpected source: {path}, {old}')
        code = code.replace(old, new)
    dst.write_text(code, encoding='utf-8')
    overlay[str(src)] = str(dst)


replace('mpt/mpt.go', [
    ('type Trie struct {', 'type Trie struct {\nshadow shadowRun'),
    ('mp, err := t.hot.MountStub(logicalPathMount(logicalPath), b.stub())',
     't.shadow.insert(b,entries[:consumed],true)\nmp, err := t.hot.MountStub(logicalPathMount(logicalPath), b.stub())'),
    ('b.count += newKeys', 'b.count += newKeys\nt.shadow.insert(b,entries[:consumed],false)'),
    ('b.count--', 'b.count--\nt.shadow.remove(b,key,value)'),
    ('if _, ok := b.entries[string(key)]; ok {',
     't.shadow.lookup(b,key)\nif _, ok := b.entries[string(key)]; ok {')
])
shadow = out / 'shadow.go'
shadow.write_bytes((here / 'shadow.go.in').read_bytes())
overlay[str(archive / 'mpt/v20_shadow.go')] = str(shadow)
replace('trace_stress_hotlayer_test.go', [
    ('func (h mptHotLayer) TrialSchedule()',
     'func (h mptHotLayer) ShadowReport(m map[string]string) any {return h.trie.ShadowReport(m)}\nfunc (h mptHotLayer) TrialSchedule()')
])
replace('trace_stress_test.go', [
    ('arm := hotBackend.(interface {', 'arm := hotBackend.(interface {\nShadowReport(map[string]string) any'),
    ('getValue := hotBackend.Get', 'oracle:=map[string]string{}\ngetValue := hotBackend.Get'),
    ('_, err := getValue(op.key)', '''actual, err := getValue(op.key)
    want, ok := oracle[string(op.key)]
    if (err==nil)!=ok || string(actual)!=want {t.Fatalf("block %d read mismatch %x",op.block,op.key)}'''),
    ('err := putValue(op.key, op.value)', 'oracle[string(op.key)]=string(op.value)\nerr := putValue(op.key, op.value)'),
    ('err := deleteValue(op.key)', 'delete(oracle,string(op.key))\nerr := deleteValue(op.key)'),
    ('rec.save(t, j, *traceStressBaseDir,', '''report:=arm.ShadowReport(oracle)
    arm.TrialEach(func(k,v []byte)bool{
        want,ok:=oracle[string(k)]
        if !ok || want!=string(v){t.Fatalf("terminal mismatch %x",k)}
        delete(oracle,string(k))
        return true
    })
    if len(oracle)!=0{t.Fatalf("missing %d keys",len(oracle))}
    mustOK(t,writeTraceStressJSON(filepath.Join(*traceStressBaseDir,"shadow.json"),report))
    rec.save(t, j, *traceStressBaseDir,''')
])
subprocess.run(['gofmt', '-w', *overlay.values()], check=True)
config = out / 'overlay.json'
config.write_text(json.dumps({'Replace': overlay}, indent=2))
binary = out / 'replay.test.exe'
subprocess.run(['go', 'test', '-c', '-overlay', str(config), '-o', str(binary), './trie/archive'],
               cwd=repo, check=True)
settings = json.loads(a.lock.read_text(encoding='utf-8-sig'))['segments'][0]
overrides = {'traceStressBaseDir': out / 'replay', 'traceStressInputDir': inp,
             'traceStressShardDepthBits': a.depth, 'traceStressEndBlock': 81919,
             'test.timeout': '8m'}
cmd = [str(binary)]
for arg in settings['args'][1:]:
    name = arg[1:].split('=')[0]
    cmd.append(f'-{name}={overrides[name]}' if name in overrides else arg)
for name, value in overrides.items():
    if f'-{name}={value}' not in cmd:
        raise ValueError(name)
if '-test.run=^TestArchiveStemTraceStress$' not in cmd:
    raise ValueError('wrong test')
env = {k:v for k,v in os.environ.items() if not k.startswith(('JOINT_', 'MPT_'))}
env.update(GOMAXPROCS='8', GOMEMLIMIT='4GiB')
def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()
(out/'config.json').write_text(json.dumps(dict(command=cmd, binary=digest(binary),
    stream=digest(inp/'joint.bin'), GOMAXPROCS=8, GOMEMLIMIT='4GiB'), indent=2))
with (inp/'joint.bin').open('rb') as data, (out/'test.log').open('xb') as log:
    r = subprocess.run(cmd, cwd=out, stdin=data, stdout=log, stderr=subprocess.STDOUT, env=env)
(out/'exit.txt').write_text(str(r.returncode))
r.check_returncode()
checkpoint = json.loads((out/'replay/checkpoint.json').read_text())
if (checkpoint['Blocks'],checkpoint['Ops'])!=(81920,154997):
    raise ValueError('unverified replay totals')
print((out/'replay/shadow.json').read_text(), checkpoint['Digest'])
