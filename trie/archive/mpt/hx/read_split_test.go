// Copyright 2026 The go-ethereum Authors
// This file is part of the go-ethereum library.

package hx

import (
	"bytes"
	"testing"

	"github.com/ethereum/go-ethereum/common"
)

// A read may resolve a hash into a branch, but that must not change the
// epoch summary committed by a later split. No archive or pruning is involved.
func TestReadBeforeSplitRoot(t *testing.T) {
	key := func(prefix byte) []byte {
		k := make([]byte, 32)
		k[0] = prefix
		return k
	}
	a, b, missing, c := key(0x10), key(0x11), key(0x12), key(0x20)
	for _, tc := range []struct {
		name        string
		left, right byte
		want        uint8
	}{
		{"zero", 0, 0, aggZero},
		{"one", 1, 1, aggOne},
		{"mixed", 0, 1, aggMixed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newTestDB()
			seed := NewEmpty(db)
			seed.SetEpochPolicy(func(k []byte) byte {
				if bytes.Equal(k, b) {
					return tc.right
				}
				return tc.left
			})
			for _, k := range [][]byte{a, b} {
				if err := seed.Update(k, k); err != nil {
					t.Fatal(err)
				}
			}
			root := db.commit(t, seed)
			var wantRoot common.Hash
			for _, read := range [][]byte{nil, a, missing} {
				tr, err := New(root, common.Hash{}, db)
				if err != nil {
					t.Fatal(err)
				}
				if read != nil {
					v, err := tr.Get(read)
					if err != nil || (bytes.Equal(read, a) && !bytes.Equal(v, a)) || (bytes.Equal(read, missing) && v != nil) {
						t.Fatalf("Get(%x) = %x, %v", read, v, err)
					}
				}
				if tr.Hash() != root {
					t.Fatal("read changed the root before insertion")
				}
				if err := tr.Update(c, c); err != nil {
					t.Fatal(err)
				}
				if got := tr.root.(*fullNode).getAgg(1); got != tc.want {
					t.Errorf("prior read %x: old child aggregate = %02b, want %02b", read, got, tc.want)
				}
				got := db.commit(t, tr)
				if read == nil {
					wantRoot = got
				} else if got != wantRoot {
					t.Errorf("prior read %x: root = %x, without read = %x", read, got, wantRoot)
				}
			}
		})
	}
}
