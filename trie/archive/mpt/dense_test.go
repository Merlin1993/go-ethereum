package mpt

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb/memorydb"
	"github.com/ethereum/go-ethereum/trie/archive/mpt/dmt"
	"github.com/ethereum/go-ethereum/trie/archive/mpt/hx"
)

func denseKey(i int) []byte {
	k := make([]byte, 32)
	binary.BigEndian.PutUint32(k[28:], uint32(i))
	return k
}

func denseCommit(t *testing.T, tr *Trie) []byte {
	t.Helper()
	root, err := tr.Commit()
	if err != nil {
		t.Fatal(err)
	}
	return root
}

func archivedDense(t *testing.T, n int, backend string) (*Trie, *testStore, []byte, *bucket) {
	t.Helper()
	db := &testStore{memorydb.New()}
	tr, err := New(nil, db, &Config{BucketScheme: SchemeDMT, Backend: backend, ShardDepthBits: 4, VerifyAtCommit: true, ActivateArchivedKeyOnRead: true})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		if err := tr.Put(denseKey(i), denseKey(i+100)); err != nil {
			t.Fatal(err)
		}
	}
	denseCommit(t, tr)
	expirePrune(t, tr, 0)
	root := denseCommit(t, tr)
	if len(tr.buckets) != 1 {
		t.Fatal("expected one archived bucket", len(tr.buckets))
	}
	for _, b := range tr.buckets {
		if b.filter != nil || b.dense == nil || b.metaBytes[0] != 5 || !b.commitment.IsZero() {
			t.Fatal("not native DMT")
		}
		return tr, db, root, b
	}
	panic("unreachable")
}

func TestDenseSequentialAuditRollback(t *testing.T) {
	for _, backend := range []string{BackendHash, BackendPath} {
		t.Run(backend, func(t *testing.T) {
			tr, _, root, b := archivedDense(t, 12, backend)
			for _, i := range []int{2, 11, 5} {
				got, err := tr.Get(denseKey(i))
				if err != nil || !bytes.Equal(got, denseKey(i+100)) {
					t.Fatal("redemption", i, err)
				}
			}
			if len(tr.pendingAudits) != 1 || len(tr.pendingAudits[0].dense) != 3 {
				t.Fatal("missing ordered witnesses")
			}
			a := tr.pendingAudits[0]
			size := len(a.metaBytes)
			for _, p := range a.dense {
				size += len(p.proof)
			}
			if n, got := tr.PendingProofStats(); n != 1 || int(got) != size {
				t.Fatal("proof accounting")
			}
			if err := verifyDenseAudit(a); err != nil {
				t.Fatal(err)
			}
			a.dense[1].proof[5] ^= 1
			if _, err := tr.Commit(); err == nil || !bytes.Equal(root, tr.rootBytes()) || len(tr.pendingAudits) != 0 {
				t.Fatal("bad proof committed")
			}
			if _, cold, err := tr.GetValueRef(denseKey(11)); err != nil || !cold {
				t.Fatal("rollback", err)
			}
			for _, i := range []int{2, 11, 5} {
				if _, err := tr.Get(denseKey(i)); err != nil {
					t.Fatal(err)
				}
			}
			denseCommit(t, tr)
			if tr.buckets[string(b.path)].count != 9 {
				t.Fatal("wrong post-state")
			}
		})
	}
}

func TestDenseReopenAndColdMutations(t *testing.T) {
	tr, db, _, b := archivedDense(t, 16, BackendHash)
	if err := tr.Put(denseKey(4), []byte("replacement")); err != nil {
		t.Fatal(err)
	}
	if err := tr.Delete(denseKey(7)); err != nil {
		t.Fatal(err)
	}
	if _, err := tr.Get(denseKey(1)); err != nil {
		t.Fatal(err)
	}
	root := denseCommit(t, tr)
	if _, err := New(root, db, &Config{BucketScheme: SchemeECMH, ShardDepthBits: 4}); err == nil {
		t.Fatal("mixed database accepted")
	}
	cfg := tr.config
	cfg.ActivateArchivedKeyOnRead = false
	again, err := New(root, db, &cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 16; i++ {
		got, err := again.Get(denseKey(i))
		if i == 7 {
			if !errors.Is(err, ErrNotFound) {
				t.Fatal("deleted key reappeared", err)
			}
			continue
		}
		want := denseKey(i + 100)
		if i == 4 {
			want = []byte("replacement")
		}
		if err != nil || !bytes.Equal(got, want) {
			t.Fatal(i, err)
		}
	}
	reopened := again.buckets[string(b.path)]
	if reopened == nil || reopened.dense.full != b.dense.full {
		t.Fatal("index or frontier drift")
	}
	if _, err := again.bucketAppendLocked(reopened, []hx.ExtractedEntry{{Key: denseKey(3), Value: []byte("overwrite")}, {Key: denseKey(17), Value: []byte("new")}}); err != nil {
		t.Fatal(err)
	}
	if reopened.count != 14 {
		t.Fatal("rewrite changed cardinality")
	}
	root = denseCommit(t, again)
	check, err := New(root, db, &cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range map[int]string{3: "overwrite", 17: "new"} {
		if v, err := check.Get(denseKey(i)); err != nil || string(v) != want {
			t.Fatal(i, err)
		}
	}
}

func TestDenseRejectCorruptPayload(t *testing.T) {
	tr, db, root, b := archivedDense(t, 8, BackendHash)
	k := bucketKey(b.path)
	data, err := db.Get(k)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 1
	if err := db.Put(k, data); err != nil {
		t.Fatal(err)
	}
	again, err := New(root, db, &tr.config)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := again.Get(denseKey(3)); !errors.Is(err, dmt.ErrMetadata) {
			t.Fatal("corrupt load cached", err)
		}
	}
}

func TestDenseNonmemberAudit(t *testing.T) {
	tr, _, _, b := archivedDense(t, 50, BackendHash)
	// Broaden coverage using a real top-up. This lets us probe many fresh keys.
	if err := tr.ensureHotLocked(); err != nil {
		t.Fatal(err)
	}
	if _, err := tr.bucketAppendLocked(b, []hx.ExtractedEntry{{Key: denseKey(1 << 31), Value: []byte("top-up")}}); err != nil {
		t.Fatal(err)
	}
	denseCommit(t, tr)
	for i := 100; i < 1000000; i++ {
		k := denseKey(i)
		if len(b.dense.full.Candidates(dmt.Key(k))) == 0 {
			continue
		}
		if _, err := tr.Get(k); !errors.Is(err, ErrNotFound) {
			t.Fatal(err)
		}
		if tr.PendingNonmemberProbes() != 1 || len(tr.pendingAudits) != 1 || tr.pendingAudits[0].dense[0].kind != dmt.Absent {
			t.Fatal("unverified false positive")
		}
		if _, err := tr.Get(denseKey(0)); err != nil {
			t.Fatal(err)
		}
		denseCommit(t, tr)
		return
	}
	t.Fatal("no collision")
}

func TestDenseFullBucketRoundTrip(t *testing.T) {
	tr, db, root, b := archivedDense(t, 128, BackendHash)
	if b.count != 128 || tr.config.BucketCapacity != 128 || tr.cuckooSoftCap() < 128 || tr.config.CuckooSlots != 5 {
		t.Fatal("capacity not reachable")
	}
	if len(b.metaBytes) != 11+(int(b.prefixBits)+7)/8+28+3*128+32 {
		t.Fatal("unexpected full frontier size")
	}
	for _, i := range []int{0, 127, 64} {
		opened, err := New(root, db, &tr.config)
		if err != nil {
			t.Fatal(err)
		}
		key := denseKey(i)
		got, err := opened.Get(key)
		if err != nil || !bytes.Equal(got, denseKey(i+100)) {
			t.Fatal("reopen failed", i, err)
		}
		denseCommit(t, opened)
		expirePrune(t, opened, 0)
		root = denseCommit(t, opened)
		occ, _ := opened.BucketOccupancy()
		if len(occ) != 1 || occ[0] != 128 {
			t.Fatal("failed to refill", occ)
		}
	}
}

func TestDenseConfig(t *testing.T) {
	for _, cfg := range []Config{{BucketScheme: "other"}, {BucketScheme: SchemeDMT, CuckooSlots: 3}, {BucketScheme: SchemeDMT, BucketCapacity: dmt.Capacity + 1}} {
		if _, err := New(nil, &testStore{memorydb.New()}, &cfg); err == nil {
			t.Fatal(cfg.BucketScheme)
		}
	}
	tr, err := New(nil, &testStore{memorydb.New()}, &Config{BucketScheme: SchemeDMT})
	if err != nil {
		t.Fatal(err)
	}
	if err := tr.Put([]byte("short"), []byte("x")); !errors.Is(err, errDenseKey) {
		t.Fatal(err)
	}
}
