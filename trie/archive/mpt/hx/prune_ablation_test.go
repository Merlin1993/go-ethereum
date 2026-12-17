package hx

import (
	"bytes"
	"testing"

	"github.com/ethereum/go-ethereum/common"
)

// The two keys below 0x11 branch under an extension with a stub. Shrinking
// that branch and the root together must not leave the stub on the sole leaf.
func TestPruneNestedShrinkPreservesBucket(t *testing.T) {
	for _, skipping := range []bool{true, false} {
		db := newTestDB()
		tr := NewEmpty(db)
		tr.SetSubtreeSkipping(skipping)
		tr.SetEpochPolicy(func(k []byte) byte {
			if k[1] == 0x20 {
				return 1
			}
			return 0
		})
		for _, key := range [][]byte{{0x11, 0x20}, {0x11, 0x30}, {0x20, 0}} {
			if err := tr.Update(key, bytes.Repeat([]byte{1}, 32)); err != nil {
				t.Fatal(err)
			}
		}
		stub := stubFor(1, 3)
		if mp, err := tr.MountStub([]byte{1}, stub); err != nil || !bytes.Equal(mp, []byte{1}) {
			t.Fatalf("mount at %x: %v", mp, err)
		}
		for epoch := byte(0); epoch < 2; epoch++ {
			removed, err := tr.ExtractDomain(nil, epoch, nil)
			if err != nil || len(removed) != 2-int(epoch) {
				t.Fatalf("epoch %d: extracted %d: %v", epoch, len(removed), err)
			}
			root := db.commit(t, tr)
			tr, err = New(root, common.Hash{}, db)
			if err != nil {
				t.Fatal(err)
			}
			tr.SetSubtreeSkipping(skipping)
			found := 0
			err = tr.StubsOnPath([]byte{0x19, 0}, func(_ []byte, s *Stub) bool {
				if bytes.Equal(s.Path, stub.Path) && s.ContentHash == stub.ContentHash {
					found++
				}
				return false
			})
			if err != nil || found != 1 {
				t.Fatalf("skipping=%t epoch=%d: reachable stubs=%d, want 1: %v", skipping, epoch, found, err)
			}
		}
	}
}
