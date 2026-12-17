"""Recompute the V20 bucket comparison. Python 3.10+, standard library only."""
import csv
import json
import statistics
from collections import defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
SIZES = (1, 5, 10, 20, 50, 80, 100)


def metadata(scheme, n):
    # Common prefix bytes are unknown in the histogram. Use prefixBits = 0.
    if scheme == "ECMH":
        return 11 + 24 + 2*n + 33
    return 11 + 24 + 3*n + 32 + 32*n.bit_count()


def bench(scheme):
    runs = defaultdict(list)
    for line in (HERE / (scheme + ".txt")).read_text(encoding="utf-8-sig").splitlines():
        if not line.startswith("Benchmark" + scheme + "/"):
            continue
        name, _, *rest = line.split()
        _, size, op = name.rsplit("-", 1)[0].split("/")
        n = int(size[1:])
        values = {k: float(v) for v, k in zip(rest[::2], rest[1::2])}
        assert values["meta-B"] == metadata(scheme, n)
        runs[n, op].append(values)
    assert len(runs) == len(SIZES) * (9 if scheme == "DMT" else 6)
    for (n, op), group in sorted(runs.items()):
        assert n in SIZES and len(group) == 3
        med = {k: statistics.median(row[k] for row in group) for k in group[0]}
        yield [scheme, n, op, int(med["meta-B"]), int(med.get("proof-B", 0)),
               round(med["ns/op"]/1000, 5), med["B/op"], med["allocs/op"]]


def storage():
    with (HERE / "v16_bucket_histogram.csv").open(encoding="utf-8-sig") as f:
        hist = {int(row["entries_per_bucket"]): int(row["bucket_count"])
                for row in csv.DictReader(f)}
    assert set(hist) == set(range(101)) and sum(hist.values()) == 2816728
    # figures/v16/v16_window_metrics.csv, final window 507, block 10,000,000.
    amt, mpt = 4230640563, 21966874698
    buckets = sum(hist.values())
    indices = sum(n*c for n, c in hist.items())
    peaks = sum(n.bit_count()*32*c for n, c in hist.items())
    ec, dmt = [sum(metadata(s, n)*c for n, c in hist.items()) for s in ("ECMH", "DMT")]
    delta = dmt - ec
    assert delta == indices + peaks - buckets
    return dict(buckets=buckets, entries=indices, mean_occupancy=indices/buckets,
                frontier_bytes=peaks, mean_frontier_bytes=peaks/buckets,
                extra_index_bytes=indices, ecmh_meta_excl_prefix_bytes=ec,
                dmt_meta_excl_prefix_bytes=dmt, extra_bytes=delta,
                mean_extra_bytes=delta/buckets, v16_full_bytes=amt, mpt_bytes=mpt,
                projected_full_bytes=amt+delta, increase_pct=100*delta/amt,
                v16_saving_pct=100*(1-amt/mpt),
                projected_saving_pct=100*(1-(amt+delta)/mpt))


if __name__ == "__main__":
    with (HERE / "medians.csv").open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["scheme", "n", "operation", "metadata_B", "proof_B",
                         "us_per_op", "B_per_op", "allocs_per_op"])
        for scheme in ("ECMH", "DMT"):
            writer.writerows(bench(scheme))
    (HERE / "storage.json").write_text(json.dumps(storage(), indent=2)+"\n", encoding="utf-8")
