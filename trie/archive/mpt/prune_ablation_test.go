package mpt

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethdb/memorydb"
)

func TestV20PruneAblations(t *testing.T) {
	for _, scheme := range []string{SchemeDMT, SchemeECMH} {
		for _, depth := range []int{19, 20, 21} {
			for _, disableReuse := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/D%d/noReuse=%t", scheme, depth, disableReuse), func(t *testing.T) {
					cfg := Config{BucketScheme: scheme, ShardDepthBits: depth, VerifyAtCommit: true,
						ActivateArchivedKeyOnRead: true, DisableBucketReuse: disableReuse}
					root, visits := exercisePruneAblation(t, cfg)
					cfg.DisableSubtreeSkipping = true
					walkRoot, walkVisits := exercisePruneAblation(t, cfg)
					if !bytes.Equal(root, walkRoot) {
						t.Fatal("subtree skipping changed root")
					}
					if walkVisits <= visits {
						t.Fatalf("visited %d without skipping, %d with skipping", walkVisits, visits)
					}
				})
			}
		}
	}
}

// Run two expiries across a reopen. Jump directly to domain zero's next
// eligible visit instead of scanning millions of empty domains.
func exercisePruneAblation(t *testing.T, cfg Config) ([]byte, int64) {
	t.Helper()
	db := &testStore{memorydb.New()}
	tr, err := New(nil, db, &cfg)
	if err != nil {
		t.Fatal(err)
	}
	keys := [][]byte{denseKey(1), denseKey(2), denseKey(3), denseKey(4), denseKey(5), denseKey(6), denseKey(7)}
	// Two siblings beyond the exact bit boundary must stay hot.
	for _, k := range keys[5:] {
		k[2] = 1 << uint(24-cfg.ShardDepthBits)
	}
	put := func(k []byte) {
		if err := tr.Put(k, k); err != nil {
			t.Fatal(err)
		}
	}
	prune := func() {
		if err := tr.PruneNextShard(); err != nil {
			t.Fatal(err)
		}
	}
	for _, i := range []int{0, 1, 5, 6} {
		put(keys[i])
	}
	denseCommit(t, tr)
	prune() // all fresh
	fresh := tr.PruneWorkStats()
	if (fresh.SkippedSubtrees == 0) != cfg.DisableSubtreeSkipping || fresh.CreatedBuckets != 0 {
		t.Fatalf("fresh domain: %+v", fresh)
	}
	tr.baseBit, tr.pruneDomainIdx = 1, 0
	prune()
	root := denseCommit(t, tr)
	tr, err = New(root, db, &cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range keys[2:5] {
		put(k)
	}
	denseCommit(t, tr)
	tr.pruneDomainIdx = 0
	prune()
	root = denseCommit(t, tr)
	work := tr.PruneWorkStats()
	if cfg.DisableBucketReuse {
		if work.ReusedEntries != 0 || work.CreatedBuckets != 1 {
			t.Fatalf("want one packed new bucket, got %+v", work)
		}
	} else if work.ReusedEntries != 3 || work.CreatedBuckets != 0 {
		t.Fatalf("want 3 reused entries, got %+v", work)
	}
	for i, k := range keys {
		ref, archived, err := tr.GetValueRef(k)
		if err != nil || !bytes.Equal(ref, crypto.Keccak256(k)) || archived != (i < 5) {
			t.Fatalf("key %x archived=%t ref=%x err=%v", k, archived, ref, err)
		}
		value, err := tr.Get(k)
		if err != nil || !bytes.Equal(value, k) {
			t.Fatalf("resurrection %x: %x, %v", k, value, err)
		}
	}
	denseCommit(t, tr) // audit all touched buckets
	return root, fresh.VisitedNodes
}
