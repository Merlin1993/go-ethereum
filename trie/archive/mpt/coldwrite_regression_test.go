package mpt

import (
	"bytes"
	"github.com/ethereum/go-ethereum/ethdb/memorydb"
	"testing"
)

// This test uses only the public update/read/prune API. No corrupt duplicate
// is inserted by the fixture; the implementation must preserve newest values.
func TestHistoryPublicOverwriteAfterPrune(t *testing.T) {
	for _, backend := range []string{BackendHash, BackendPath} {
		t.Run(backend, func(t *testing.T) {
			tr, err := New(nil, &testStore{memorydb.New()}, &Config{ShardDepthBits: 4, BucketCapacity: 2, CuckooBuckets: 32, CuckooSlots: 4, ActivateArchivedKeyOnRead: true, Backend: backend})
			if err != nil {
				t.Fatal(err)
			}
			mk := func(v byte) []byte { k := make([]byte, 32); k[0] = v; return k }
			a, b, key := mk(0xb8), mk(0xbf), mk(0xbd)
			for _, k := range [][]byte{a, b} {
				if err := tr.Put(k, []byte("filler")); err != nil {
					t.Fatal(err)
				}
			}
			expirePrune(t, tr, 11)
			if err := tr.Put(key, []byte("old")); err != nil {
				t.Fatal(err)
			}
			expirePrune(t, tr, 11)
			if _, err := tr.Get(b); err != nil {
				t.Fatal(err)
			}
			if err := tr.Put(key, []byte("new")); err != nil {
				t.Fatal(err)
			}
			if v, err := tr.Get(key); err != nil || !bytes.Equal(v, []byte("new")) {
				t.Fatalf("before prune got %q err=%v", v, err)
			}
			expirePrune(t, tr, 11)
			if v, err := tr.Get(key); err != nil || !bytes.Equal(v, []byte("new")) {
				t.Fatalf("after prune got %q, want new; err=%v", v, err)
			}
		})
	}
}
func TestHistoryPublicBlindDelete(t *testing.T) {
	tr := newTestTrie(t, &testStore{memorydb.New()}, true)
	key := make([]byte, 32)
	key[0] = 0xbd
	if err := tr.Put(key, []byte("old")); err != nil {
		t.Fatal(err)
	}
	expirePrune(t, tr, 11)
	if err := tr.Delete(key); err != nil {
		t.Fatal(err)
	}
	if v, err := tr.Get(key); err != ErrNotFound {
		t.Fatalf("deleted key got %q err=%v", v, err)
	}
}
