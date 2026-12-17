"""Check V18 reference windows and V20 shadow reports. Print the compact evidence."""
import base64
import csv
import hashlib
import json
from pathlib import Path
import sys

base = Path(sys.argv[1])
def rows(path):
    with path.open(encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))

def require(condition, label):
    if not condition:
        raise ValueError(label)

source = rows(base / "v18_first5.csv")
windows = json.loads((base / "input/manifest.json").read_text())
runs = {}
for depth in [19, 12, 8]:
    path = base / f"check_d{depth}"
    require((path / "exit.txt").read_text() == "0", path)
    config = json.loads((path / "config.json").read_text())
    require(config["stream"] == hashlib.sha256((base / "input/joint.bin").read_bytes()).hexdigest(), "stream")
    replay = path / "replay"
    checkpoint = json.loads((replay / "checkpoint.json").read_text())
    shadow = json.loads((replay / "shadow.json").read_text())
    data = rows(replay / "results/asct_trace_stress.csv")
    require(len(data) == len(source) == len(windows) == 5, "window count")
    for row, old, meta in zip(data, source, windows):
        require(row["Window_Operations"] == old["Window_Operations"] == str(meta["ops"]), "ops")
        require(row["Input_SHA256"] == old["Input_SHA256"] == meta["framed_input_sha256"], "input")
        if depth == 19:
            require(row["Window_Root"] == old["Window_Root"], "V18 window root")
    require(checkpoint["Depth"] == depth and checkpoint["Next"] == checkpoint["Blocks"] == 81920, "blocks")
    require(checkpoint["Ops"] == 154997, "total ops")
    require(checkpoint["Entries"] == checkpoint["Hot"] + shadow["FinalMembers"], "terminal size")
    require(shadow["ArchivedKeys"] == shadow["FinalMembers"], "proof coverage")
    require(shadow["ForcedAbsences"] == shadow["CorruptRejected"] == shadow["TruncatedRejected"]
            == (0 if depth == 19 else 12), "forced negatives")
    totals = {k: sum(int(row[k]) for row in data) for k in
              ["Reads", "Writes", "Deletes", "Proof_Redemptions", "Archive_Filter_False_Positives"]}
    require(totals["Reads"] + totals["Writes"] + totals["Deletes"] == checkpoint["Ops"], "operation split")
    require(totals["Proof_Redemptions"] == shadow["Deleted"], "redemptions for this prefix")
    root = base64.b64decode(checkpoint["Root"]).hex()
    require(root == data[-1]["Window_Root"], "checkpoint root")
    runs[depth] = dict(binary=config["binary"], ecmh_root=root, hot=checkpoint["Hot"],
                       digest=checkpoint["Digest"], accounts=checkpoint["Accounts"],
                       entries=checkpoint["Entries"], totals=totals, dmt_shadow=shadow)
for key in ("digest", "accounts", "entries"):
    require(len({run[key] for run in runs.values()}) == 1, key)
print(json.dumps(dict(blocks=[0, 81919], ops=154997, stream=config["stream"],
                      matching_v18_windows=5, runs=runs), indent=2))
