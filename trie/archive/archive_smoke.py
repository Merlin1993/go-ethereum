"""Run the archive experiment on deterministic synthetic V20 input."""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import struct
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[2]


def fixture(directory, first=0, last=71, offset=0):
    ops = {
        0: [(5, i) for i in range(1, 1025)],
        33: [(4, i) for i in range(10001, 50001)],
        34: [(4, i) for i in range(1, 65)],
        35: [(5, 65), (6, 66), (4, 1), (4, 66)],
        70: [(4, i) for i in range(1, 71)],
        71: [(4, 34), (4, 33), (4, 66)],
    }
    payload = bytearray(struct.pack(">8sII", b"LOWDXA01", first, last))
    count = 0
    for h in range(first, last + 1):
        seq = ops.get(h-offset, [])
        payload.extend(struct.pack(">II", h, len(seq)))
        for tx, (op, i) in enumerate(seq):
            slot = hashlib.sha256(struct.pack(">I", i)).digest()
            value = (i + h - offset if op == 5 else 0).to_bytes(32, "big") + bytes(8)
            payload.extend(struct.pack(">IB20s32s40s", tx, op, bytes(20), slot, value))
            count += 1
    payload.extend(struct.pack(">8sQ", b"LOWDEND1", count))
    meta = dict(first=first, last=last, sha256=hashlib.sha256(payload).hexdigest(),
                counts=dict(blocks=last-first+1, ops=count))
    (directory / f"b{first}.json").write_text(json.dumps(meta), encoding="utf8")
    return payload


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, help="Existing native test executable")
    parser.add_argument("--out", type=Path, help="Fresh directory for logs and JSONL")
    parser.add_argument("--resume", action="store_true", help="Start at a populated split pathdb checkpoint")
    args = parser.parse_args()
    env = {k:v for k,v in os.environ.items() if not k.startswith("JOINT_")}
    env["CGO_ENABLED"] = "0"
    if args.out:
        args.out.mkdir(parents=True, exist_ok=False)
    with tempfile.TemporaryDirectory(prefix="amt-rpc-") as tmp:
        base = Path(tmp)
        exe = base / ("archive.test.exe" if os.name == "nt" else "archive.test")
        if args.binary:
            exe = args.binary.resolve()
        else:
            subprocess.run(["go", "test", "-c", "-o", exe, "./trie/archive"],
                       check=True, cwd=ROOT, env=env)
        flags = [f"-traceStressInputDir={base}", "-traceStressOps=0", "-traceStressBatchByBlock",
                 "-traceStressMetricsBatches=16384", "-traceStressShardDepthBits=4",
                 "-traceStressBucketScheme=dmt", "-traceStressSplitArchiveDB",
                 "-traceStressTrieBackend=pathdb", "-traceStressActivateArchivedKeyOnRead",
                 "-traceStressAccessSampleEvery=0", "-traceStressMPTVerifyAtCommit",
                 "-traceStressBlockCache=true", "-traceStressMPTIntermediateRoot=false",
                 "-traceStressAsyncPrune=false", "-traceStressFinalStats=false"]
        first, offset = (16384, 16351) if args.resume else (0, 0)
        last = offset + 71
        if args.resume:
            seed = fixture(base, 0, first-1, offset)
            env["JOINT_RUN_LAST"] = str(last)
            seed_cmd = [exe, "-test.run=^TestArchiveStemTraceStress$", "-test.v", *flags,
                        "-traceStressStartBlock=0", f"-traceStressEndBlock={first-1}",
                        f"-traceStressBaseDir={base / 'seed'}"]
            subprocess.run(seed_cmd, input=seed, cwd=ROOT, env=env, timeout=180, check=True)
            env["JOINT_RESUME"] = str(base / "seed")
        data = fixture(base, first, last, offset)
        flags += [f"-traceStressStartBlock={first}", f"-traceStressEndBlock={last}"]
        reference = None
        runs = [("base", 0, 8), ("local", 0, 8)]
        # Checkpoint identity includes the worker count.
        if not args.resume:
            runs.extend([("witness", 0, 1), ("witness", 0, 4)])
        runs.extend([("witness", 0, 8), ("remote", 1, 8), ("batch", 1, 8),
                     ("remote", 5, 8), ("batch", 5, 8)])
        for mode, delay, workers in runs:
            name = mode + (str(workers) if mode == "witness" else str(delay))
            folder = base / name
            test = "TestArchiveBatch" if mode == "batch" else "TestArchiveStemTraceStress"
            cmd = [exe, f"-test.run=^{test}$", "-test.v", *flags,
                   f"-traceStressBaseDir={folder}", f"-archiveMode={mode if mode != 'base' else ''}",
                   f"-archiveSample={base / 'local0'}", f"-archiveDelay={delay}ms",
                   f"-traceStressMPTVerifyBucketWorkers={workers}"]
            if name == "witness1":
                cmd.append("-traceStressMPTVerifyItemWorkers=1")
            run = subprocess.run(cmd, input=data if mode != "batch" else b"", cwd=ROOT,
                                 env=dict(env, GOMAXPROCS="1") if name == "witness1" else env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=180)
            if args.out:
                (args.out / f"{name}.log").write_bytes(run.stdout)
            if run.returncode:
                raise RuntimeError(run.stdout.decode(errors="replace")[-3500:])
            if mode != "batch":
                path = folder / "results/asct_trace_stress.csv"
                metrics = list(csv.DictReader(path.read_text().splitlines()))
                assert len(metrics) == 1 and int(metrics[0]["Block_All_N"]) == last-first+1
                charges = tuple(int(metrics[0][k]) for k in ("Resurrection_Proof_Bytes", "False_Positive_Proof_Bytes"))
                assert all(x > 0 for x in charges), charges
                if mode == "base":
                    expected_charges = charges
                assert charges == expected_charges
                if args.out:
                    (args.out / f"{name}.csv").write_bytes(path.read_bytes())
            if mode in ("base", "local"):
                checkpoint = (folder / "checkpoint.json").read_bytes()
                if args.out:
                    (args.out / f"{name}.checkpoint.json").write_bytes(checkpoint)
                if mode == "base":
                    original = json.loads(checkpoint)
                    continue
                assert json.loads(checkpoint) == original, "Local changed the baseline checkpoint"
            raw = (folder / "archive.jsonl").read_bytes()
            if args.out:
                (args.out / f"{name}.jsonl").write_bytes(raw)
            rows = [json.loads(row) for row in raw.splitlines()]
            assert [r["Block"] for r in rows] == list(range(first, last + 1))
            sizes = [(r["Requests"], r["ListBytes"], r["BundleBytes"]) for r in rows]
            if reference is None:
                reference = sizes
                i = offset + 33 - first
                assert rows[i]["Absent"] == rows[i]["Requests"] > 0
                assert rows[i+1]["Requests"] >= 64 and rows[i+2]["Requests"] >= 2
                assert sum(r["Coverage"] for r in rows) > 0
            assert sizes == reference
            if mode in ("witness","remote"):
                assert all((r["ResurrectionProofs"]>0) == bool(r["ResurrectionNS"]) for r in rows)
                assert rows[i]["ResurrectionVerifyNS"] == 0 and rows[i+1]["ResurrectionProofs"] >= 64
                assert rows[i+2]["ResurrectionProofs"] == 0
                if os.name != "nt":
                    assert rows[i]["FalsePositiveVerifyNS"] > 0 and rows[i+1]["ResurrectionVerifyNS"] > 0
            if mode in ("remote", "witness"):
                assert not any((folder / "archive_db").iterdir())
                assert not (folder / "checkpoint.json").exists()
            for r in rows:
                calls = {"remote":r["Requests"], "batch":int(r["Requests"]>0)}.get(mode, 0)
                assert r["Calls"] == calls
            print(name, "blocks", len(rows), "requests", sum(r["Requests"] for r in rows),
                  "RPCs", sum(r["Calls"] for r in rows), "fetch_ms",
                  round(sum(r["FetchNS"] for r in rows)/1e6, 3), flush=True)


if __name__ == "__main__":
    main()
