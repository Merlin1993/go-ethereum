"""Summarize checked trace_stress windows, optionally validating amtaccess output."""
import argparse
import csv
import json
from collections import Counter
from pathlib import Path

KINDS = ("Read", "Write", "Delete")
SOURCES = ("Hot", "Archived", "Missing")
FIELDS = ("kind", "hot", "archived", "missing", "classified", "hot_pct_existing", "hot_pct_all")


def ratio(n, d):
    return round(100 * n / d, 8) if d else ""


def rates(kind, counts):
    hot, archived, missing = counts
    total = sum(counts)
    return (kind, hot, archived, missing, total,
            ratio(hot, hot + archived), ratio(hot, total))


def save(path, fields, rows):
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(fields)
        writer.writerows(rows)


def summarize(out, name, windows):
    totals = [[0] * 3 for _ in KINDS]
    rows = []
    for i, (first, last, counts) in enumerate(windows, 1):
        for j, kind in enumerate(KINDS):
            for k, n in enumerate(counts[j]):
                totals[j][k] += n
            rows.append((i, first, last, *rates(kind, counts[j])))
    save(out / (name + "_windows.csv"), ("window", "first", "last", *FIELDS), rows)
    save(out / (name + ".csv"), FIELDS, [rates(k, n) for k, n in zip(KINDS, totals)])


def check(ok, window, field):
    if not ok:
        raise ValueError(f"window {window}: inconsistent {field}")


def report(csv_path, out, exact=None, every=1000):
    with csv_path.open(newline="", encoding="utf-8-sig") as f:
        refs = list(csv.DictReader(f))
    if not refs or every <= 0:
        raise ValueError("empty CSV or invalid sampling period")
    sampled, complete = [], []
    ops = samples = next_block = 0
    for i, r in enumerate(refs, 1):
        first, last = int(r["First_Block"]), int(r["Last_Block"])
        check(first == next_block and last >= first, i, "block range")
        next_block = last + 1
        groups = [[int(r[f"Sampled_{k}_{s}"]) for s in SOURCES] for k in KINDS]
        check(int(r["Sampled_Access_Errors"]) == 0, i, "classification errors")
        check(sum(map(sum, groups)) == int(r["Access_Samples"]), i, "sample totals")
        check(sum(int(r[k + "s"]) for k in KINDS) == int(r["Window_Operations"]), i, "operations")
        samples += int(r["Access_Samples"])
        ops += int(r["Window_Operations"])
        check(samples == (ops + every - 1) // every, i, "sampling phase")
        sampled.append((first, last, groups))
    summary = dict(sampled_windows=len(refs), sampled_last=last, operations=ops,
                   sample_every=every, samples=samples)
    hist = Counter()
    if exact:
        with exact.open(encoding="utf-8") as f:
            for i, line in enumerate(f, 1):
                check(i <= len(refs), i, "missing reference CSV")
                a, r = json.loads(line), refs[i - 1]
                first, last, groups = sampled[i - 1]
                check((a["First"], a["Last"]) == (first, last), i, "bounds")
                check(a["InputSHA256"] == r["Input_SHA256"], i, "trace SHA-256")
                check(a["Sampled"] == groups, i, "nine sample cells")
                counts = a["Exact"]
                for k, row in zip(KINDS, counts, strict=True):
                    check(len(row) == 3 and sum(row) == int(r[k + "s"]), i, k)
                check(counts[0][1] == int(r["Proof_Redemptions"]), i, "promotions")
                check(a["HotBeforeLastOps"] == int(r["Live_Hot_Leaves"]), i, "hot leaves")
                events = {int(k): v for k, v in a["Histogram"].items()}
                check(sum(events.values()) == int(r["Prune_Extracted"]), i, "pruned leaves")
                hist.update(events)
                complete.append((first, last, counts))
        check(bool(complete), 0, "empty offline stream")
        summary.update(exact_windows=len(complete), exact_last=complete[-1][1],
                       exact_operations=sum(sum(map(sum, w[2])) for w in complete),
                       archive_events=sum(hist.values()), end_hot=a["Hot"], end_cold=a["Cold"])
    out.mkdir(parents=True, exist_ok=True)
    summarize(out, "sampled", sampled)
    if complete:
        summarize(out, "exact", complete)
        total, cdf, rows = sum(hist.values()), 0, []
        for reads, n in sorted(hist.items()):
            cdf += n
            rows.append((reads, n, ratio(n, total), cdf, ratio(cdf, total)))
        save(out / "archive_reads.csv", ("reads", "events", "percent", "cumulative", "cdf_pct"), rows)
    (out / "coverage.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary))
    return summary


def plot(out, summary):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.ticker import PercentFormatter

    with (out / "archive_reads.csv").open() as f:
        rows = list(csv.DictReader(f))
    if not rows:
        raise ValueError("no archive events yet")
    x = [int(r["reads"]) + 1 for r in rows]
    y = [float(r["cdf_pct"]) for r in rows]
    fig, ax = plt.subplots(figsize=(8, 4.5), layout="constrained")
    ax.set_xscale("log")
    ax.step(x + [x[-1]*1.12], y + [100], where="post", lw=2, color="#086763")
    ax.set_xlim(0.95, x[-1]*1.14)
    ticks = sorted({0, 1, 2, *[10**i for i in range(1, len(str(x[-1]))+1) if 10**i < x[-1]]})
    ax.set_xticks([t+1 for t in ticks], [f"{t:,}" for t in ticks])
    ax.set_ylim(max(0, int(y[0]//5)*5-5), 100.6)
    ax.yaxis.set_major_formatter(PercentFormatter())
    ax.grid(axis="y", alpha=.24)
    ax.set_ylabel("Cumulative share of archive events")
    ax.set_xlabel("Active reads since last write or reactivation (log scale on 1 + reads)")
    ax.set_title(f"Blocks 0–{summary['exact_last']:,}    /    {summary['archive_events']:,} archive events",
                 loc="left", fontsize=11, pad=12)
    for a, b in zip(x, y):
        if a in (1, 2, 3):
            ax.scatter(a, b, color="#086763", zorder=3)
            ax.annotate(f"{b:.2f}%", (a, b), xytext=(5, -16), textcoords="offset points", fontsize=9)
    fig.savefig(out / "archive_reads.png", dpi=200)
    fig.savefig(out / "archive_reads.pdf")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--exact", type=Path)
    parser.add_argument("--sample-every", type=int, default=1000)
    parser.add_argument("--plot", action="store_true")
    args = parser.parse_args()
    data = report(args.csv, args.out, args.exact, args.sample_every)
    if args.plot:
        if not args.exact:
            parser.error("--plot requires --exact")
        plot(args.out, data)
