package mpt

import (
	"bytes"
	"encoding/binary"
	"github.com/ethereum/go-ethereum/ethdb/memorydb"
	"testing"
)

// Exercise real positive filters on absent keys, without editing filters or commitments.
func nonmemberFixture(t *testing.T) (*Trie, []byte, []byte) {
	t.Helper()
	tr := newTestTrie(t, &testStore{memorydb.New()}, true)
	tr.config.VerifyAtCommit = true
	k := make([]byte, 32)
	k[0] = 0xbd
	for i := 0; i < 32; i++ {
		k[27] = byte(i * 8)
		if err := tr.Put(bytes.Clone(k), bytes.Repeat([]byte{byte(i + 1)}, 32)); err != nil {
			t.Fatal(err)
		}
	}
	expirePrune(t, tr, 11)
	if _, err := tr.Commit(); err != nil {
		t.Fatal(err)
	}
	b := bucketOfKey(t, tr, k)
	if b == nil {
		t.Fatal("no bucket")
	}
	q := bytes.Clone(k)
	for i := 1; i <= 1000000; i++ {
		binary.BigEndian.PutUint32(q[28:], uint32(i))
		if b.filter.Lookup(q) && keyHasBitPrefix(q, &b.prefixBuf, b.prefixBits) {
			return tr, q, k
		}
	}
	t.Fatalf("no in-range positive, prefix %d", b.prefixBits)
	return nil, nil, nil
}
func TestXatuMissingProof(t *testing.T) {
	for _, mode := range []string{"read", "put", "delete", "combined", "reject"} {
		t.Run(mode, func(t *testing.T) {
			tr, q, k := nonmemberFixture(t)
			if _, ok, err := tr.GetValueRef(q); ok || err != ErrNotFound {
				t.Fatal(ok, err)
			}
			tr.SetActivateArchivedKeyOnRead(false)
			if _, err := tr.Get(q); err != ErrNotFound {
				t.Fatal(err)
			}
			tr.SetActivateArchivedKeyOnRead(true)
			if n, _ := tr.PendingProofStats(); n != 0 || tr.PendingNonmemberProbes() != 0 {
				t.Fatal("diagnostic leaked")
			}
			var err error
			switch mode {
			case "put":
				err = tr.Put(q, bytes.Repeat([]byte{123}, 32))
			case "delete":
				err = tr.Delete(q)
			default:
				for i := 0; i < 2; i++ {
					if _, err = tr.Get(q); err != ErrNotFound {
						t.Fatal(err)
					}
				}
				err = nil
				if mode == "combined" {
					_, err = tr.Get(k)
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			want := int64(2)
			if mode == "put" || mode == "delete" {
				want = 1
			}
			if n, p := tr.PendingProofStats(); n != 1 || p <= 0 || tr.PendingNonmemberProbes() != want {
				t.Fatal(n, p, tr.PendingNonmemberProbes())
			}
			if mode == "reject" {
				tr.pendingAudits[0].entries[0].Value[0] ^= 1
			}
			_, err = tr.Commit()
			if (err != nil) != (mode == "reject") {
				t.Fatal("unexpected audit outcome", err)
			}
			if n, p := tr.PendingProofStats(); n != 0 || p != 0 || tr.PendingNonmemberProbes() != 0 {
				t.Fatal("reset")
			}
			if mode == "reject" {
				if _, ok, err := tr.GetValueRef(k); !ok || err != nil {
					t.Fatal("rollback", err)
				}
			}
		})
	}
}
