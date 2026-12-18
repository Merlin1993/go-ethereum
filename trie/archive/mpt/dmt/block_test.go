package dmt

import (
	"bytes"
	"math/rand"
	"testing"
)

func TestFixedRootBlock(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for n := 1; n <= Capacity; n++ {
		start := New()
		a := new(Archive)
		es := make([]Entry, n)
		for i := range es {
			es[i] = Entry{Key{byte(i), byte(n)}, []byte{byte(i + 7)}}
			if err := a.Append(&start, es[i]); err != nil {
				t.Fatal(n, err)
			}
		}
		for _, k := range []int{1, min(2, n), 1 + rng.Intn(n), n} {
			keys := rng.Perm(n)
			if k == 2 {
				keys[0], keys[1] = 0, n-1
			}
			old, newBucket := start, start
			serial, err := Restore(&old, es)
			if err != nil {
				t.Fatal(err)
			}
			store, err := Restore(&start, es)
			if err != nil {
				t.Fatal(err)
			}
			var rs []RemovalProof
			for i, x := range keys[:k] {
				e := es[x]
				p, err := a.ProveAt(&start, e.Key, i)
				if err != nil {
					t.Fatal(err)
				}
				v, err := start.VerifyAt(e.Key, i, p)
				if err != nil || !bytes.Equal(e.Value, v) {
					t.Fatal(n, i, err)
				}
				rs = append(rs, RemovalProof{e.Key, v, p})
				if _, err := serial.RemoveEntry(&old, e); err != nil {
					t.Fatal(err)
				}
			}
			last := rs[k-1].Proof
			last[len(last)-1] ^= 1
			if newBucket.RemoveBlock(rs) == nil || newBucket != start {
				t.Fatal("corruption", n, k)
			}
			last[len(last)-1] ^= 1
			if err := newBucket.RemoveBlock(rs); err != nil || newBucket != old {
				t.Fatal(n, k, err)
			}
			if err := store.ApplyBlock(&newBucket, rs); err != nil {
				t.Fatal(n, k, err)
			}
			if newBucket.Count() > 0 {
				e := store.entries[0]
				if _, err := store.RemoveEntry(&newBucket, e); err != nil {
					t.Fatal("next proof", n, err)
				}
			}
		}
	}
}
