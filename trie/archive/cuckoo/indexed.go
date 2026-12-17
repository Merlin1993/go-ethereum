// Indexed implements the experimental dense archive's 32 x 5 filter.
package cuckoo

import (
	"encoding/binary"
	"errors"
	"slices"
)

// Leave headroom for a 128-leaf DMT even at maximum occupancy.
const (
	IndexedBuckets       = 32
	IndexedSlots         = 5
	MaxIndexedCandidates = 2 * IndexedSlots
	slotCount            = IndexedBuckets * IndexedSlots
)

type indexedSlot struct {
	fp    uint16
	index uint8
}

// Indexed owns its slots so a value copy is a complete rollback point.
type Indexed struct {
	slots [slotCount]indexedSlot
	count int
}

var geometry = Filter{numBuckets: IndexedBuckets, slotsPerBucket: IndexedSlots}

func (f *Indexed) Count() int { return f.count }

func (f *Indexed) place(i uint, v indexedSlot) bool {
	for j := i * IndexedSlots; j < (i+1)*IndexedSlots; j++ {
		if f.slots[j].fp == 0 {
			f.slots[j] = v
			f.count++
			return true
		}
	}
	return false
}

// Append assigns the next dense index. Kicks move a whole pair.
func (f *Indexed) Append(key []byte) error {
	if f.count == slotCount {
		return ErrFull
	}
	i, fp := geometry.hash(key)
	v := indexedSlot{fp, uint8(f.count)}
	if f.place(i, v) || f.place(geometry.alternateIndex(i, fp), v) {
		return nil
	}
	before := *f
	for k := 0; k < maxKicks; k++ {
		j := i*IndexedSlots + uint(k%IndexedSlots)
		f.slots[j], v = v, f.slots[j]
		i = geometry.alternateIndex(i, v.fp)
		if f.place(i, v) {
			return nil
		}
	}
	*f = before
	return ErrFull
}

func (f *Indexed) matches(key []byte, visit func(*indexedSlot)) {
	i, fp := geometry.hash(key)
	alt := geometry.alternateIndex(i, fp)
	for _, b := range [2]uint{i, alt} {
		for j := b * IndexedSlots; j < (b+1)*IndexedSlots; j++ {
			if f.slots[j].fp == fp {
				visit(&f.slots[j])
			}
		}
		if alt == i {
			break
		}
	}
}

// Candidates returns the canonical proof order, including all collisions.
func (f *Indexed) Candidates(key []byte) []uint8 {
	var indices []uint8
	f.matches(key, func(s *indexedSlot) { indices = append(indices, s.index) })
	slices.Sort(indices)
	return indices
}

func (f *Indexed) find(key []byte, index uint8) *indexedSlot {
	var hit *indexedSlot
	f.matches(key, func(s *indexedSlot) {
		if s.index == index {
			hit = s
		}
	})
	return hit
}

// SwapPop checks both positions before changing either one.
func (f *Indexed) SwapPop(key []byte, index uint8, last []byte) bool {
	target := f.find(key, index)
	if target == nil {
		return false
	}
	if int(index) != f.count-1 {
		moved := f.find(last, uint8(f.count-1))
		if moved == nil {
			return false
		}
		moved.index = index
	}
	*target = indexedSlot{}
	f.count--
	return true
}

const headerSize = 8 + slotCount/8

// Encode preserves Filter's bitmap layout with one extra byte per live slot.
func (f *Indexed) Encode() []byte {
	out := make([]byte, headerSize, headerSize+3*f.count)
	binary.BigEndian.PutUint32(out, IndexedBuckets)
	binary.BigEndian.PutUint32(out[4:], IndexedSlots)
	for i, s := range f.slots {
		if s.fp == 0 {
			continue
		}
		out[8+i/8] |= 0x80 >> uint(i%8)
		out = binary.BigEndian.AppendUint16(out, s.fp)
		out = append(out, s.index)
	}
	return out
}

func DecodeIndexed(data []byte, count int) (Indexed, error) {
	bad := errors.New("invalid indexed filter")
	if count < 0 || count > slotCount || len(data) != headerSize+3*count || binary.BigEndian.Uint32(data) != IndexedBuckets || binary.BigEndian.Uint32(data[4:]) != IndexedSlots {
		return Indexed{}, bad
	}
	var f Indexed
	var seen [slotCount]bool
	rest := data[headerSize:]
	for i := range f.slots {
		if data[8+i/8]&(0x80>>uint(i%8)) == 0 {
			continue
		}
		if len(rest) < 3 {
			return Indexed{}, bad
		}
		fp, idx := binary.BigEndian.Uint16(rest), rest[2]
		if fp == 0 || int(idx) >= count || seen[idx] {
			return Indexed{}, bad
		}
		seen[idx] = true
		f.slots[i] = indexedSlot{fp, idx}
		f.count++
		rest = rest[3:]
	}
	if len(rest) != 0 {
		return Indexed{}, bad
	}
	return f, nil
}
