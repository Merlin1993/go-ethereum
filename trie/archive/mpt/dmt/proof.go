package dmt

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"slices"

	"github.com/ethereum/go-ethereum/trie/archive/cuckoo"
)

type opening struct {
	index uint8
	last  Key
	value []byte
	peaks frontier
}

func (b *Bucket) VerifyMember(key Key, proof []byte) ([]byte, error) {
	o, err := b.verify(key, proof, Member)
	if err != nil {
		return nil, err
	}
	return bytes.Clone(o.value), nil
}

func (b *Bucket) VerifyAbsent(key Key, proof []byte) bool {
	_, err := b.verify(key, proof, Absent)
	return err == nil
}

// Remove verifies the old root before committing any part of the transition.
func (b *Bucket) Remove(key Key, proof []byte) ([]byte, error) {
	o, err := b.verify(key, proof, Removal)
	if err != nil {
		return nil, err
	}
	if !b.apply(key, o) {
		return nil, ErrProof
	}
	return bytes.Clone(o.value), nil
}

func (b *Bucket) apply(key Key, o opening) bool {
	if !b.filter.SwapPop(key[:], o.index, o.last[:]) {
		return false
	}
	b.peaks = o.peaks
	b.root = b.peaks.root(b.Count())
	return true
}

type verifier struct {
	proof   []byte
	leaves  [cuckoo.MaxIndexedCandidates]Hash
	count   int
	removal bool
}

func (b *Bucket) verify(key Key, proof []byte, kind Kind) (opening, error) {
	var o opening
	v := verifier{count: b.Count(), removal: kind == Removal}
	indices := b.Candidates(key)
	if kind == Absent {
		if len(indices) == 0 {
			if len(proof) != 0 {
				return o, ErrProof
			}
			return o, nil
		}
	} else {
		if len(proof) < 5 || !slices.Contains(indices, proof[0]) {
			return o, ErrProof
		}
		o.index = proof[0]
		size := int(binary.BigEndian.Uint32(proof[1:]))
		if size < 0 || size > len(proof)-5 {
			return o, ErrProof
		}
		o.value = proof[5 : 5+size]
		proof = proof[5+size:]
		v.leaves[0] = leaf(Entry{key, o.value})
		indices = []uint8{o.index}
		if last := uint8(v.count - 1); v.removal && o.index != last {
			indices = append(indices, last)
		}
	}
	for j := range indices {
		if kind != Absent && j == 0 {
			continue
		}
		if len(proof) < 64 {
			return o, ErrProof
		}
		k := Key(proof[:32])
		if k == key {
			return o, ErrProof
		}
		v.leaves[j] = leafDigest(k, Hash(proof[32:64]))
		o.last = k
		proof = proof[64:]
	}
	v.proof = proof
	old, _, ok := v.walk(0, v.count, indices, v.leaves[:len(indices)], &o.peaks)
	if !ok || old != b.root || len(v.proof) != 0 {
		return o, ErrProof
	}
	return o, nil
}

// walk authenticates the old tree. On removal it also computes the changed
// perfect subtree containing the target. The last leaf opens the entire
// right spine: each left sibling on that spine is exactly one peak of n-1.
// No hash of a partially populated right branch is needed for the new root.
func (v *verifier) walk(start, n int, indices []uint8, leaves []Hash, peaks *frontier) (old, changed Hash, ok bool) {
	if len(indices) == 0 {
		if len(v.proof) < 32 {
			return Hash{}, Hash{}, false
		}
		h := Hash(v.proof[:32])
		v.proof = v.proof[32:]
		return h, h, true
	}
	if n == 1 {
		if v.removal && start != v.count-1 {
			return leaves[0], v.leaves[1], true
		}
		return leaves[0], leaves[0], true
	}
	left := split(n)
	k, _ := slices.BinarySearch(indices, uint8(start+left))
	l, l2, ok := v.walk(start, left, indices[:k], leaves[:k], peaks)
	if !ok {
		return Hash{}, Hash{}, false
	}
	r, r2, ok := v.walk(start+left, n-left, indices[k:], leaves[k:], peaks)
	if !ok {
		return Hash{}, Hash{}, false
	}
	old = join(l, r)
	if !v.removal {
		return old, old, true
	}
	if start+n == v.count {
		peaks[bits.TrailingZeros(uint(left))] = l2
		return old, Hash{}, true
	}
	return old, join(l2, r2), true
}
