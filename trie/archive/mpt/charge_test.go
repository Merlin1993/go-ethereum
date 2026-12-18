package mpt

import (
	"github.com/ethereum/go-ethereum/trie/archive/mpt/dmt"
	"testing"
)

func TestDMTChargeBytes(t *testing.T) {
	tr, _, _, b := archivedDense(t, 8, BackendHash)
	if err := tr.BeginBlock(); err != nil {
		t.Fatal(err)
	}
	check := func(r, f int64) {
		t.Helper()
		if a, b := tr.PendingDMTProofBytes(); a != r || b != f {
			t.Fatalf("got %d/%d want %d/%d", a, b, r, f)
		}
	}
	check(0, 0)
	key := denseKey(0)
	want, err := b.dense.archive.ProveAt(&b.dense.full, dmt.Key(key), 0)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := tr.Get(key); err != nil {
			t.Fatal(err)
		}
		check(int64(len(want)), 0)
	}
	if _, legacy := tr.PendingProofStats(); legacy != int64(len(want)+len(b.metaBytes)) || len(b.metaBytes) == 0 {
		t.Fatal("metadata", legacy)
	}
	if err := tr.Put(denseKey(1), []byte("replacement")); err != nil {
		t.Fatal(err)
	}
	check(int64(len(want)), 0)
	denseCommit(t, tr)
	check(0, 0)
	// Separate bucket proofs for the same key are independent. One Absent
	// witness opens all matching positions. Only the raw byte slices count.
	other := &bucket{path: []byte{4, 5}, metaBytes: make([]byte, 72)}
	tr.captureDenseProof(other, denseProof{key: dmt.Key(key), kind: dmt.Absent, proof: make([]byte, 192)})
	check(0, 192)
	tr.captureDenseProof(b, denseProof{key: dmt.Key(key), kind: dmt.Removal, proof: want})
	check(int64(len(want)), 192)
	check(int64(len(want)), 192)
	tr.rollbackUncommittedLocked()
	check(0, 0)
}
