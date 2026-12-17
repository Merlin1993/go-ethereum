package cuckoo

import (
	"encoding/binary"
	"slices"
	"testing"
)

func TestIndexedKicks(t *testing.T) {
	var f Indexed
	plain := New(IndexedBuckets, IndexedSlots)
	var keys [][8]byte
	kicks := 0
	for i := 0; i < 500 && len(keys) < 150; i++ {
		var key [8]byte
		binary.BigEndian.PutUint64(key[:], uint64(i))
		before := f
		err := f.Append(key[:])
		if plain.Insert(key[:]) != err {
			t.Fatal("placement differs")
		}
		if err != nil {
			if before != f {
				t.Fatal("partial kick")
			}
			continue
		}
		keys = append(keys, key)
		for j, v := range f.slots {
			if v.fp != plain.data[j] {
				t.Fatal("fingerprint differs")
			}
			if before.slots[j].fp != 0 && before.slots[j] != v {
				kicks++
			}
		}
		for j, k := range keys {
			if !slices.Contains(f.Candidates(k[:]), uint8(j)) {
				t.Fatal("index detached")
			}
		}
	}
	if kicks == 0 {
		t.Fatal("no kicks")
	}
	encoded := f.Encode()
	decoded, err := DecodeIndexed(encoded, len(keys))
	if err != nil || decoded != f {
		t.Fatal("decode")
	}
	encoded[headerSize+2] = encoded[headerSize+5]
	if _, err := DecodeIndexed(encoded, len(keys)); err == nil {
		t.Fatal("duplicate index")
	}
}

func TestIndexedSaturation(t *testing.T) {
	var f Indexed
	key := []byte("collision")
	for i := 0; i < MaxIndexedCandidates; i++ {
		if f.Append(key) != nil {
			break
		}
	}
	before := f
	if f.Append(key) != ErrFull || f != before {
		t.Fatal("kick rollback")
	}
	if f.SwapPop(key, 0, []byte("unknown")) || f != before {
		t.Fatal("move rollback")
	}
	if !f.SwapPop(key, 0, key) || len(f.Candidates(key)) != before.Count()-1 {
		t.Fatal("colliding move")
	}
}
