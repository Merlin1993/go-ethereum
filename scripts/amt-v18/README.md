# AMT V18 — Xatu six-table replay

This source release materializes the 13 formal.json replacements from the
2026-12-17 seal directly in the Go tree. It includes the cold-write fixes,
non-membership proofs, atomic filter insertion, persistent scheduling,
checkpoint scans, joint readers and replay scripts. Base: amt-v16.

The sealed run covers blocks 0–9,999,999 (611 windows, 9,209,270,749
operations). It consumes Xatu balance, nonce and storage reads and diffs.
It does not reconstruct the Ethereum consensus root.

## Reproduction

Use the offline V18_config.tar.gz and V18.lock.json for the input manifests,
original layout and segment arguments. The data, databases and binaries are
not tracked. The existing go-verkle gitlink has no configured remote.
In a fresh checkout, restore source/coldwrite_repair_20261212/go-verkle
from the verified archive to ./go-verkle before building.

On Linux amd64 with Go 1.26.0 and CGO enabled, run from the repository root:

    go test ./trie/archive/mpt/... ./trie/archive/cuckoo -count=1
    go test -c -o amt.test ./trie/archive
    go test -c -o mpt.test ./core/tree_test

No overlay is needed. The MPT disk accounting uses syscall.Stat_t and
does not compile natively on Windows. The Python scripts expect the sealed
directory layout, input manifests and DuckDB. Run in a fresh output directory.
Use the lock for the original binary identity; rebuilt binaries may differ.

## SHA-256

- V18_config.tar.gz: e84bdbda8f64695c6933bd17640e5fd151a40d943017941d76421c7b23dddd23
- formal.json: 2fba970bfee5593c20eded47196f8149653e1086b4e3ccd59f760ab8be5c7190
- Original amt.test: 13abc7e5168fe525372b6ab6aaf7109cb254bb6d447d6893d2b6564f582b21cc
