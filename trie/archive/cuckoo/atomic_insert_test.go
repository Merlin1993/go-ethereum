package cuckoo

import (
	"bytes"
	"testing"
)

// A saturated insertion must not invalidate an existing membership proof.
func TestFailedInsertIsAtomic(t *testing.T) {
	for _, geometry := range [][2]int{{1, 2}, {32, 4}} {
		f := New(geometry[0], geometry[1])
		var keys [][]byte
		failed := false
		for i := 0; i <= geometry[0]*geometry[1]; i++ {
			k := []byte{byte(i), 0x82, 0x7d}
			before := f.Encode()
			if err := f.Insert(k); err == nil {
				keys = append(keys, k)
				continue
			} else if err != ErrFull {
				t.Fatal(err)
			}
			failed = true
			if f.Count() != len(keys) || !bytes.Equal(before, f.Encode()) {
				t.Errorf("geometry %v: ErrFull changed committed bytes", geometry)
			}
			for _, old := range keys {
				if !f.Lookup(old) {
					t.Errorf("geometry %v: lost %x", geometry, old)
				}
			}
			break
		}
		if !failed {
			t.Fatal("expected saturation")
		}
	}
}
