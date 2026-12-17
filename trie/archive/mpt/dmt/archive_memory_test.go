package dmt

import (
	"bytes"
	"math/bits"
	"testing"
)

func TestArchiveCacheResizeAndRestore(t *testing.T) {
	var a Archive
	b := New()
	var entries []Entry
	verify := func() {
		t.Helper()
		n := len(entries)
		check(t, &b, &a, entries)
		reopened, err := Restore(&b, entries)
		if err != nil {
			t.Fatalf("restore n=%d: %v", n, err)
		}
		if n == 0 {
			if a.nodes != nil || reopened.nodes != nil {
				t.Fatal("empty archive retained hash cache")
			}
			return
		}
		base := 1 << bits.Len(uint(n-1))
		if reopened.base() != base || a.base() < base || a.base() > 2*base || a.base() > Capacity {
			t.Fatalf("n=%d leaf capacity=%d restored=%d", n, a.base(), reopened.base())
		}
		for _, i := range []int{0, n / 2, n - 1} {
			key := entries[i].Key
			for _, kind := range []Kind{Member, Removal} {
				before, err := a.Prove(&b, key, kind)
				if err != nil {
					t.Fatal(err)
				}
				after, err := reopened.Prove(&b, key, kind)
				if err != nil || !bytes.Equal(before, after) {
					t.Fatalf("proof changed on reopen n=%d index=%d kind=%d: %v", n, i, kind, err)
				}
			}
		}
	}
	verify()
	for i := 0; i < Capacity; i++ {
		e := sample(i)
		if err := a.Append(&b, e); err != nil {
			t.Fatal(err)
		}
		entries = append(entries, e)
		if a.base() != 1<<bits.Len(uint(i)) {
			t.Fatalf("overallocated n=%d: base=%d", i+1, a.base())
		}
		verify()
	}
	for n := len(entries); n > 0; n-- {
		i := n / 3
		if _, err := a.Resurrect(&b, entries[i].Key); err != nil {
			t.Fatal(err)
		}
		entries[i] = entries[n-1]
		entries = entries[:n-1]
		if n > 1 {
			entries[0].Value = []byte{byte(n)}
			if err := a.Rewrite(&b, entries[0]); err != nil {
				t.Fatal(err)
			}
		}
		verify()
	}
	if err := a.Append(&b, sample(0)); err != nil {
		t.Fatal(err)
	}
	entries = append(entries, sample(0))
	verify()
}
