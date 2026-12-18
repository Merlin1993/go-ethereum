package mpt

import (
	"bytes"
	"errors"
	"github.com/ethereum/go-ethereum/ethdb/memorydb"
	"math/rand"
	"testing"
)

func blockTestTrie(t *testing.T, scheme string) *Trie {
	t.Helper()
	tr, err := New(nil, &testStore{memorydb.New()}, &Config{BucketScheme: scheme, Backend: BackendPath, ShardDepthBits: 4, ActivateArchivedKeyOnRead: true, VerifyAtCommit: true, ArchiveResidentEntries: 512})
	if err != nil {
		t.Fatal(err)
	}
	return tr
}

func TestDeferredBlock(t *testing.T) {
	for _, scheme := range []string{SchemeDMT, SchemeECMH} {
		t.Run(scheme, func(t *testing.T) {
			tr := blockTestTrie(t, scheme)
			for i := 0; i < 5; i++ {
				if err := tr.Put(denseKey(i), denseKey(i+10)); err != nil {
					t.Fatal(err)
				}
			}
			denseCommit(t, tr)
			expirePrune(t, tr, 0)
			root := denseCommit(t, tr)
			if len(tr.buckets) != 1 {
				t.Fatal("initial bucket")
			}
			for _, b := range tr.buckets {
				old := b.commitment
				var original [32]byte
				if b.dense != nil {
					original = b.dense.full.Root()
				}
				for attempt := 0; attempt < 2; attempt++ {
					if err := tr.BeginBlock(); err != nil {
						t.Fatal(err)
					}
					for _, i := range []int{0, 1, 4, 4} {
						v, err := tr.Get(denseKey(i))
						if err != nil || !bytes.Equal(v, denseKey(i+10)) {
							t.Fatal(i, err)
						}
					}
					if err := tr.Put(denseKey(0), []byte("x")); err != nil {
						t.Fatal(err)
					}
					if err := tr.Delete(denseKey(0)); err != nil {
						t.Fatal(err)
					}
					if _, err := tr.Get(denseKey(0)); !errors.Is(err, ErrNotFound) {
						t.Fatal("deleted cached value")
					}
					if err := tr.Put(denseKey(0), []byte("last")); err != nil {
						t.Fatal(err)
					}
					if v, err := tr.Get(denseKey(0)); err != nil || string(v) != "last" {
						t.Fatal("read after write", err)
					}
					if b.count != 5 || b.commitment != old || (b.dense != nil && b.dense.full.Root() != original) || !bytes.Equal(root, tr.Root()) {
						t.Fatal("early update")
					}
					a := tr.pendingAudits[0]
					if len(tr.pendingAudits) != 1 || len(a.changes.removals) != 3 {
						t.Fatal("duplicate request")
					}
					if attempt == 0 {
						if b.dense != nil {
							a.dense[1].proof[5] ^= 1
						} else {
							a.entries[0].Value[0] ^= 1
						}
						if _, err := tr.Commit(); err == nil || !bytes.Equal(root, tr.Root()) {
							t.Fatal("bad proof committed")
						}
						if _, cold, err := tr.GetValueRef(denseKey(0)); err != nil || !cold {
							t.Fatal("rollback", err)
						}
						b = tr.buckets[string(b.path)]
						continue
					}
					denseCommit(t, tr)
					h, w, _ := tr.BlockStats()
					if h != 3 || w != 3 || b.count != 2 {
						t.Fatal(h, w, b.count)
					}
				}
			}
		})
	}
}

func TestBlockMatchesImmediate(t *testing.T) {
	for _, scheme := range []string{SchemeDMT, SchemeECMH} {
		t.Run(scheme, func(t *testing.T) {
			a, b := blockTestTrie(t, scheme), blockTestTrie(t, scheme)
			rng := rand.New(rand.NewSource(194))
			keys := make([][]byte, 2048)
			for i := range keys {
				keys[i] = make([]byte, 32)
				rng.Read(keys[i])
				for _, tr := range []*Trie{a, b} {
					if err := tr.Put(keys[i], denseKey(i+10)); err != nil {
						t.Fatal(err)
					}
				}
			}
			if !bytes.Equal(denseCommit(t, a), denseCommit(t, b)) {
				t.Fatal("seed")
			}
			var removals int
			for h := 0; h < 64; h++ {
				for _, tr := range []*Trie{a, b} {
					if err := tr.PruneNextShard(); err != nil {
						t.Fatal(err)
					}
				}
				denseCommit(t, a)
				if err := b.BeginBlock(); err != nil {
					t.Fatal(err)
				}
				for i := 0; i < 128; i++ {
					k, op := keys[rng.Intn(len(keys))], rng.Intn(4)
					apply := func(tr *Trie) ([]byte, error) {
						if op == 0 {
							return nil, tr.Put(k, denseKey(h*128+i+1))
						}
						if op == 1 {
							return nil, tr.Delete(k)
						}
						return tr.Get(k)
					}
					v, e := apply(a)
					w, f := apply(b)
					if (e != nil && !errors.Is(e, ErrNotFound)) || (f != nil && !errors.Is(f, ErrNotFound)) || (e == nil) != (f == nil) || !bytes.Equal(v, w) {
						t.Fatal(h, i, e, f)
					}
				}
				for _, audit := range b.pendingAudits {
					if audit.changes != nil {
						removals += len(audit.changes.removals)
					}
				}
				if !bytes.Equal(denseCommit(t, a), denseCommit(t, b)) {
					t.Fatal("different state root", h)
				}
			}
			if removals == 0 {
				t.Fatal("no removals")
			}
			t.Logf("64 paired blocks, %d removals", removals)
		})
	}
}
