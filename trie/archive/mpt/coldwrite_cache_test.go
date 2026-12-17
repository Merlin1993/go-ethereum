package mpt

import (
	"bytes"
	"fmt"
	"github.com/ethereum/go-ethereum/ethdb/memorydb"
	"math/rand"
	"testing"
)

// Exercise cache invalidation against an independent map model, including the
// first lookup after pruning, commits, missing deletes and repeated writes.
func TestColdWriteCacheMatchesUncachedModel(t *testing.T) {
	for _, backend := range []string{BackendHash, BackendPath} {
		for _, disabled := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/cache_disabled=%v", backend, disabled), func(t *testing.T) {
				tr := newTestTrieWithBackend(t, &testStore{memorydb.New()}, backend, false)
				tr.disableCleanMutationCache = disabled
				model := map[string][]byte{}
				key := func(i int) []byte { k := make([]byte, 32); k[0] = byte(i%16) << 4; k[31] = byte(i); return k }
				for i := 0; i < 48; i++ {
					k := key(i)
					v := []byte{byte(i + 1)}
					if err := tr.Put(k, v); err != nil {
						t.Fatal(err)
					}
					model[string(k)] = bytes.Clone(v)
				}
				if _, err := tr.Commit(); err != nil {
					t.Fatal(err)
				}
				rng := rand.New(rand.NewSource(2701))
				check := func() {
					for i := 0; i < 64; i++ {
						k := key(i)
						v, e := tr.Get(k)
						want, present := model[string(k)]
						if !present {
							if e != ErrNotFound {
								t.Fatalf("missing key %x got %x err=%v", k, v, e)
							}
						} else if e != nil || !bytes.Equal(v, want) {
							t.Fatalf("key %x got %x err=%v want %x", k, v, e, want)
						}
					}
				}
				for batch := 0; batch < 192; batch++ {
					if err := tr.PruneNextShard(); err != nil {
						t.Fatal(err)
					}
					check()
					for op := 0; op < 4; op++ {
						k := key(rng.Intn(64))
						if rng.Intn(4) == 0 {
							if e := tr.Delete(k); e != nil {
								t.Fatal(e)
							}
							delete(model, string(k))
						} else {
							v := []byte{byte(batch), byte(op), 1}
							if e := tr.Put(k, v); e != nil {
								t.Fatal(e)
							}
							model[string(k)] = bytes.Clone(v)
							if e := tr.Put(k, v); e != nil {
								t.Fatal(e)
							}
						}
					}
					if _, err := tr.Commit(); err != nil {
						t.Fatal(err)
					}
					check()
				}
			})
		}
	}
}

func TestColdWriteCacheClearedAtRollback(t *testing.T) {
	tr := newTestTrie(t, &testStore{memorydb.New()}, false)
	seed := bytes.Repeat([]byte{0x11}, 32)
	if err := tr.Put(seed, []byte("seed")); err != nil {
		t.Fatal(err)
	}
	expirePrune(t, tr, 1)
	if _, err := tr.Commit(); err != nil {
		t.Fatal(err)
	}
	key := bytes.Repeat([]byte{0xbd}, 32)
	if err := tr.Put(key, []byte("v")); err != nil {
		t.Fatal(err)
	}
	if len(tr.cleanMutationKeys) == 0 {
		t.Fatal("cache not populated")
	}
	tr.mu.Lock()
	tr.rollbackUncommittedLocked()
	tr.mu.Unlock()
	if len(tr.cleanMutationKeys) != 0 {
		t.Fatal("rollback retained cache")
	}
}
