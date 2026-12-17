package mpt

import (
	"bytes"
	"github.com/ethereum/go-ethereum/ethdb/memorydb"
	"testing"
)

func TestWriteFixColdMutationAudit(t *testing.T) {
	for _, tamper := range []bool{false, true} {
		name := "valid"
		if tamper {
			name = "tampered"
		}
		t.Run(name, func(t *testing.T) {
			tr := newTestTrie(t, &testStore{memorydb.New()}, true)
			key := make([]byte, 32)
			key[0] = 0xbd
			if err := tr.Put(key, []byte("old")); err != nil {
				t.Fatal(err)
			}
			expirePrune(t, tr, 11)
			if _, err := tr.Commit(); err != nil {
				t.Fatal(err)
			}
			if err := tr.ensureHotLocked(); err != nil {
				t.Fatal(err)
			}
			if tamper {
				for _, b := range tr.buckets {
					if b.count > 0 {
						if err := tr.loadBucketLocked(b); err != nil {
							t.Fatal(err)
						}
						b.entries[string(key)] = []byte("bad")
					}
				}
			}
			tr.config.VerifyAtCommit = true
			if err := tr.Put(key, []byte("new")); err != nil {
				t.Fatal(err)
			}
			if n, _ := tr.PendingProofStats(); n != 1 {
				t.Fatalf("pending buckets=%d want 1", n)
			}
			_, err := tr.Commit()
			if tamper {
				if err == nil {
					t.Fatal("tampered original bucket passed audit")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if v, err := tr.Get(key); err != nil || !bytes.Equal(v, []byte("new")) {
				t.Fatalf("Get=%q err=%v", v, err)
			}
			if err := tr.Delete(key); err != nil {
				t.Fatal(err)
			}
			if _, err := tr.Commit(); err != nil {
				t.Fatal(err)
			}
			if _, err := tr.Get(key); err != ErrNotFound {
				t.Fatalf("deleted key err=%v", err)
			}
		})
	}
}
