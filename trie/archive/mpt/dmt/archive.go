package dmt

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"math/bits"
	"slices"
)

// Archive is a per-bucket in-memory proof producer. Nodes use a complete
// heap layout; an unpaired left child is promoted unchanged.
type Archive struct {
	entries   []Entry
	positions map[Key]uint8
	nodes     []Hash
}

// The leaf row starts at base. Most resident buckets contain very few
// entries, so allocate by occupancy rather than the protocol capacity.
func (a *Archive) base() int { return len(a.nodes) / 2 }

// resize copies the occupied left subtree, row by row. Since an unpaired
// left child is promoted unchanged, only the append path needs rehashing
// on growth and the old left subtree already has the root on shrink.
func (a *Archive) resize(base int) {
	nodes := make([]Hash, 2*base)
	for src, dst := a.base(), base; src > 0 && dst > 0; src, dst = src/2, dst/2 {
		copy(nodes[dst:2*dst], a.nodes[src:2*src])
	}
	a.nodes = nodes
}

func (a *Archive) update(i int) {
	p := a.base() + i
	if i < len(a.entries) {
		a.nodes[p] = leaf(a.entries[i])
	} else {
		a.nodes[p] = Hash{}
	}
	for width := 2; p > 1; width *= 2 {
		p /= 2
		start := i / width * width
		switch {
		case start >= len(a.entries):
			a.nodes[p] = Hash{}
		case start+width/2 >= len(a.entries):
			a.nodes[p] = a.nodes[2*p]
		default:
			a.nodes[p] = join(a.nodes[2*p], a.nodes[2*p+1])
		}
	}
}

func (a *Archive) Append(b *Bucket, e Entry) error {
	if !a.synced(b) {
		return ErrMetadata
	}
	if _, ok := a.positions[e.Key]; ok {
		return ErrDuplicate
	}
	if err := b.BlindAppend(e); err != nil {
		return err
	}
	if a.positions == nil {
		a.positions = make(map[Key]uint8)
	}
	i := len(a.entries)
	if i == a.base() {
		a.resize(max(1, 2*i))
	}
	a.positions[e.Key] = uint8(i)
	a.entries = append(a.entries, Entry{e.Key, bytes.Clone(e.Value)})
	a.update(i)
	return nil
}

func (a *Archive) synced(b *Bucket) bool {
	return len(a.entries) == b.Count() && (len(a.entries) == 0 || a.nodes[1] == b.root)
}

func (a *Archive) Resurrect(b *Bucket, key Key) ([]byte, error) {
	proof, err := a.Prove(b, key, Removal)
	if err != nil {
		return nil, err
	}
	return a.applyRemoval(b, key, proof)
}

// RemoveEntry verifies the expected payload and returns the exact witness
// consumed by this transition for the optional commit audit.
func (a *Archive) RemoveEntry(b *Bucket, e Entry) ([]byte, error) {
	i, ok := a.positions[e.Key]
	if !ok || !bytes.Equal(a.entries[i].Value, e.Value) {
		return nil, ErrMetadata
	}
	proof, err := a.Prove(b, e.Key, Removal)
	if err != nil {
		return nil, err
	}
	if _, err := a.applyRemoval(b, e.Key, proof); err != nil {
		return nil, err
	}
	return proof, nil
}

func (a *Archive) applyRemoval(b *Bucket, key Key, proof []byte) ([]byte, error) {
	value, err := b.Remove(key, proof)
	if err != nil {
		return nil, err
	}
	i, last := int(a.positions[key]), len(a.entries)-1
	delete(a.positions, key)
	if i != last {
		a.entries[i] = a.entries[last]
		a.positions[a.entries[i].Key] = uint8(i)
	}
	a.entries[last] = Entry{}
	a.entries = a.entries[:last]
	a.update(last)
	if i != last {
		a.update(i)
	}
	// Leave room for refills without oscillating at a power of two.
	if last == 0 {
		a.nodes = nil
	} else if last <= a.base()/4 {
		a.resize(a.base() / 2)
	}
	return value, nil
}

// Keys returns the persistent leaf order, including previous swap-and-pops.
func (a *Archive) Keys() []string {
	keys := make([]string, len(a.entries))
	for i, e := range a.entries {
		keys[i] = string(e.Key[:])
	}
	return keys
}

// Restore never reinserts fingerprints: historical kicks and deletions may
// have left a different placement from a fresh filter built in leaf order.
func Restore(b *Bucket, entries []Entry) (*Archive, error) {
	if len(entries) != b.Count() {
		return nil, ErrMetadata
	}
	a := &Archive{entries: make([]Entry, len(entries)), positions: make(map[Key]uint8, len(entries))}
	base := 0
	if len(entries) != 0 {
		base = 1 << bits.Len(uint(len(entries)-1))
		a.nodes = make([]Hash, 2*base)
	}
	for i, e := range entries {
		if _, ok := a.positions[e.Key]; ok || !slices.Contains(b.Candidates(e.Key), uint8(i)) {
			return nil, ErrMetadata
		}
		a.entries[i] = Entry{e.Key, bytes.Clone(e.Value)}
		a.positions[e.Key] = uint8(i)
		a.nodes[base+i] = leaf(e)
	}
	for width := 2; width <= base; width *= 2 {
		for start := 0; start < len(entries); start += width {
			p := (base + start) / width
			a.nodes[p] = a.nodes[2*p]
			if start+width/2 < len(entries) {
				a.nodes[p] = join(a.nodes[p], a.nodes[2*p+1])
			}
		}
	}
	if !a.synced(b) {
		return nil, ErrMetadata
	}
	return a, nil
}

// Rewrite preserves the index for a key already present during prune.
// Only the perfect peak containing that index changes.
func (a *Archive) Rewrite(b *Bucket, e Entry) error {
	idx, ok := a.positions[e.Key]
	if !ok || !a.synced(b) || uint64(len(e.Value)) > 1<<32-1 {
		return ErrMetadata
	}
	a.entries[idx].Value = bytes.Clone(e.Value)
	a.update(int(idx))
	for level, start := levels, 0; level >= 0; level-- {
		width := 1 << level
		if b.Count()&width == 0 {
			continue
		}
		if int(idx) < start+width {
			b.peaks[level] = a.nodes[(a.base()+start)/width]
			break
		}
		start += width
	}
	b.root = b.peaks.root(b.Count())
	return nil
}

type Kind uint8

const (
	Member Kind = iota
	Absent
	Removal
)

// Prove sends the target index and raw value for a positive query. Other
// leaves need only key + value digest. Sibling hashes follow in DFS order.
// Neither the shape nor a candidate list is supplied by the prover.
func (a *Archive) Prove(b *Bucket, key Key, kind Kind) ([]byte, error) {
	if !a.synced(b) {
		return nil, ErrMetadata
	}
	i, found := a.positions[key]
	var indices []uint8
	var out []byte
	switch kind {
	case Member, Removal:
		if !found {
			return nil, ErrProof
		}
		indices = []uint8{i}
		value := a.entries[i].Value
		out = make([]byte, 1, 5+len(value)+2*levels*32+64)
		out[0] = i
		out = binary.BigEndian.AppendUint32(out, uint32(len(value)))
		out = append(out, value...)
		if last := uint8(b.Count() - 1); kind == Removal && i != last {
			indices = append(indices, last)
		}
	case Absent:
		if found {
			return nil, ErrProof
		}
		indices = b.Candidates(key)
		if len(indices) == 0 {
			return nil, nil
		}
	default:
		return nil, ErrProof
	}
	for _, idx := range indices {
		if found && idx == i {
			continue
		}
		e := a.entries[idx]
		digest := sha256.Sum256(e.Value)
		out = append(out, e.Key[:]...)
		out = append(out, digest[:]...)
	}
	return a.siblings(out, 0, len(a.entries), indices), nil
}

// The canonical split is the largest power of two strictly below n.
func split(n int) int { return 1 << (bits.Len(uint(n-1)) - 1) }

func (a *Archive) siblings(out []byte, start, n int, indices []uint8) []byte {
	if len(indices) == 0 {
		width := 1 << bits.Len(uint(n-1))
		node := (a.base() + start) / width
		return append(out, a.nodes[node][:]...)
	}
	if n == 1 {
		return out
	}
	left := split(n)
	k, _ := slices.BinarySearch(indices, uint8(start+left))
	out = a.siblings(out, start, left, indices[:k])
	return a.siblings(out, start+left, n-left, indices[k:])
}
