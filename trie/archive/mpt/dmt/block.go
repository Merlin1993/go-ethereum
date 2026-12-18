package dmt

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"math/bits"
	"slices"
)

// Each request opens the target and the original slot at the next logical
// tail. If a previous swap moved a different leaf into that slot, the
// earlier opening already authenticated it. No intermediate root is needed.
func (a *Archive) ProveAt(b *Bucket, key Key, ordinal int) ([]byte, error) {
	if ordinal == 0 {
		return a.Prove(b, key, Removal)
	}
	idx, ok := a.positions[key]
	if !ok || !a.synced(b) || ordinal < 0 || ordinal >= b.Count() {
		return nil, ErrProof
	}
	tail := uint8(b.Count() - 1 - ordinal)
	val := a.entries[idx].Value
	out := binary.BigEndian.AppendUint32([]byte{idx}, uint32(len(val)))
	out = append(out, val...)
	indices := []uint8{idx}
	if idx != tail {
		e := a.entries[tail]
		h := sha256.Sum256(e.Value)
		out = append(out, e.Key[:]...)
		out = append(out, h[:]...)
		indices = append(indices, tail)
		slices.Sort(indices)
	}
	return a.siblings(out, 0, b.Count(), indices), nil
}

type RemovalProof struct {
	Key          Key
	Value, Proof []byte
}
type span struct{ start, size int }
type openings struct {
	nodes map[span]Hash
	keys  [Capacity]Key
}

func (o *openings) authenticate(b *Bucket, key Key, ordinal int, proof []byte) ([]byte, error) {
	if len(proof) < 5 || ordinal < 0 || ordinal >= b.Count() || !slices.Contains(b.Candidates(key), proof[0]) {
		return nil, ErrProof
	}
	idx, tail := int(proof[0]), b.Count()-1-ordinal
	n := int(binary.BigEndian.Uint32(proof[1:]))
	if n < 0 || n > len(proof)-5 {
		return nil, ErrProof
	}
	value := proof[5 : 5+n]
	proof = proof[5+n:]
	o.nodes[span{idx, 1}] = leaf(Entry{key, value})
	o.keys[idx] = key
	if idx != tail {
		if len(proof) < 64 {
			return nil, ErrProof
		}
		k := Key(proof[:32])
		if k == key {
			return nil, ErrProof
		}
		o.keys[tail] = k
		o.nodes[span{tail, 1}] = leafDigest(k, Hash(proof[32:64]))
		proof = proof[64:]
	}
	var walk func(int, int) (Hash, bool)
	walk = func(start, size int) (Hash, bool) {
		s := span{start, size}
		if (idx < start || idx >= start+size) && (tail < start || tail >= start+size) {
			if len(proof) < 32 {
				return Hash{}, false
			}
			h := Hash(proof[:32])
			proof = proof[32:]
			o.nodes[s] = h
			return h, true
		}
		if size == 1 {
			return o.nodes[s], true
		}
		l := split(size)
		left, ok := walk(start, l)
		if !ok {
			return Hash{}, false
		}
		right, ok := walk(start+l, size-l)
		if !ok {
			return Hash{}, false
		}
		return join(left, right), true
	}
	root, ok := walk(0, b.Count())
	if !ok || root != b.root || len(proof) != 0 {
		return nil, ErrProof
	}
	return bytes.Clone(value), nil
}

func (b *Bucket) VerifyAt(key Key, ordinal int, proof []byte) ([]byte, error) {
	o := openings{nodes: make(map[span]Hash)}
	return o.authenticate(b, key, ordinal, proof)
}

// RemoveBlock first verifies every opening against the unchanged initial
// bucket. Apply logical swaps on a copy, then hash affected subtrees once.
func (b *Bucket) RemoveBlock(rs []RemovalProof) error {
	if len(rs) == 0 {
		return nil
	}
	if len(rs) > b.Count() {
		return ErrProof
	}
	next := *b
	if len(rs) == 1 {
		v, err := next.Remove(rs[0].Key, rs[0].Proof)
		if err != nil || !bytes.Equal(v, rs[0].Value) {
			return ErrProof
		}
		*b = next
		return nil
	}
	o := openings{nodes: make(map[span]Hash)}
	var orig, pos [Capacity]int
	for i := 0; i < b.Count(); i++ {
		orig[i], pos[i] = i, i
	}
	for j, r := range rs {
		val, err := o.authenticate(b, r.Key, j, r.Proof)
		if err != nil || !bytes.Equal(val, r.Value) {
			return ErrProof
		}
		index := int(r.Proof[0])
		location, last := pos[index], b.Count()-1-j
		if location < 0 || location > last || orig[location] != index {
			return ErrProof
		}
		moved := orig[last]
		if !next.filter.SwapPop(r.Key[:], uint8(location), o.keys[moved][:]) {
			return ErrProof
		}
		orig[location], pos[moved] = moved, location
		pos[index] = -1
	}
	var changed [Capacity + 1]int
	for i := 0; i < next.Count(); i++ {
		changed[i+1] = changed[i]
		if orig[i] != i {
			changed[i+1]++
		}
	}
	var build func(int, int) (Hash, bool)
	build = func(start, n int) (Hash, bool) {
		if n == 1 {
			h, ok := o.nodes[span{orig[start], 1}]
			return h, ok
		}
		if changed[start] == changed[start+n] {
			if h, ok := o.nodes[span{start, n}]; ok {
				return h, true
			}
		}
		l, ok := build(start, n/2)
		if !ok {
			return Hash{}, false
		}
		r, ok := build(start+n/2, n/2)
		if !ok {
			return Hash{}, false
		}
		return join(l, r), true
	}
	next.peaks = frontier{}
	for start, left := 0, next.Count(); left > 0; {
		level := bits.Len(uint(left)) - 1
		width := 1 << level
		h, ok := build(start, width)
		if !ok {
			return ErrProof
		}
		next.peaks[level] = h
		start += width
		left -= width
	}
	next.root = next.peaks.root(next.Count())
	*b = next
	return nil
}

// ApplyBlock updates the archive's leaf order after the verifier approved
// the whole block. Rebuild only the union of changed paths in the heap.
func (a *Archive) ApplyBlock(after *Bucket, rs []RemovalProof) error {
	if len(a.entries) != after.Count()+len(rs) {
		return ErrMetadata
	}
	var dirty [2 * Capacity]bool
	for _, r := range rs {
		i, ok := a.positions[r.Key]
		if !ok || !bytes.Equal(a.entries[i].Value, r.Value) {
			return ErrMetadata
		}
		last := len(a.entries) - 1
		delete(a.positions, r.Key)
		if int(i) != last {
			a.entries[i] = a.entries[last]
			a.positions[a.entries[i].Key] = i
		}
		a.entries[last] = Entry{}
		a.entries = a.entries[:last]
		for _, idx := range []int{int(i), last} {
			for p := a.base() + idx; p >= 1; p /= 2 {
				dirty[p] = true
			}
		}
	}
	if len(a.entries) == 0 {
		a.nodes = nil
		return nil
	}
	for p := 2*a.base() - 1; p > 0; p-- {
		if !dirty[p] {
			continue
		}
		width := a.base() >> (bits.Len(uint(p)) - 1)
		start := p*width - a.base()
		switch {
		case start >= len(a.entries):
			a.nodes[p] = Hash{}
		case width == 1:
			a.nodes[p] = leaf(a.entries[start])
		case start+width/2 >= len(a.entries):
			a.nodes[p] = a.nodes[2*p]
		default:
			a.nodes[p] = join(a.nodes[2*p], a.nodes[2*p+1])
		}
	}
	if !a.synced(after) {
		return ErrMetadata
	}
	return nil
}
