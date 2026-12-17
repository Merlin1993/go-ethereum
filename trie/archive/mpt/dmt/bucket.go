// Package dmt is the V20 archive bucket experiment. Only Bucket is needed by
// the full node. Archive holds values and a proof-generation cache separately.
package dmt

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math/bits"

	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/trie/archive/cuckoo"
	"github.com/ethereum/go-ethereum/trie/archive/mpt/hx"
)

const (
	levels   = 7
	Capacity = 1 << levels
	version  = 5
)

type Key [32]byte
type Hash [32]byte
type Entry struct {
	Key   Key
	Value []byte
}

var (
	ErrMetadata  = errors.New("dmt: invalid bucket record")
	ErrProof     = errors.New("dmt: invalid proof")
	ErrDuplicate = errors.New("dmt: duplicate key")
	emptyRoot    = sha256.Sum256(nil)
)

func leaf(e Entry) Hash {
	return leafDigest(e.Key, sha256.Sum256(e.Value))
}

func leafDigest(key Key, v Hash) Hash {
	var data [65]byte
	copy(data[1:33], key[:])
	copy(data[33:], v[:])
	return sha256.Sum256(data[:])
}

func join(l, r Hash) Hash {
	var data [65]byte
	data[0] = 1
	copy(data[1:33], l[:])
	copy(data[33:], r[:])
	return sha256.Sum256(data[:])
}

// The set bits of count select complete subtrees from left (largest)
// to right (smallest). Fold from the right without padding or duplication.
// The carry from leaf 128 lands at height 7. The heap still has 128 leaves.
type frontier [levels + 1]Hash

// A full bucket's only peak is the root, which is already in the record.
func storedPeaks(n int) int {
	if n == Capacity {
		return 0
	}
	return bits.OnesCount(uint(n))
}

func (f frontier) root(n int) Hash {
	if n == 0 {
		return emptyRoot
	}
	i := bits.TrailingZeros(uint(n))
	h := f[i]
	for n &= n - 1; n != 0; n &= n - 1 {
		h = join(f[bits.TrailingZeros(uint(n))], h)
	}
	return h
}

type Bucket struct {
	filter cuckoo.Indexed
	peaks  frontier
	root   Hash
}

func New() Bucket                            { return Bucket{root: emptyRoot} }
func (b *Bucket) Count() int                 { return b.filter.Count() }
func (b *Bucket) Root() Hash                 { return b.root }
func (b *Bucket) Candidates(key Key) []uint8 { return b.filter.Candidates(key[:]) }

// BlindAppend requires a fresh key, as guaranteed by the caller's state
// transition. Fingerprint matches alone cannot establish duplicate keys.
func (b *Bucket) BlindAppend(e Entry) error {
	n := b.Count()
	if n >= Capacity {
		return cuckoo.ErrFull
	}
	if uint64(len(e.Value)) > 1<<32-1 {
		return ErrMetadata
	}
	if err := b.filter.Append(e.Key[:]); err != nil {
		return err
	}
	h := leaf(e)
	level := 0
	for ; n&(1<<level) != 0; level++ {
		h = join(b.peaks[level], h)
		b.peaks[level] = Hash{}
	}
	b.peaks[level] = h
	b.root = b.peaks.root(n + 1)
	return nil
}

// Stub follows the V18 v3 framing, with a distinct layout tag. Path is
// the mounted nibble path. Prefix is the packed logical routing prefix.
func (b *Bucket) Stub(path []byte, prefixBits uint16, prefix []byte) (*hx.Stub, []byte, error) {
	if !validPrefix(prefixBits, prefix) {
		return nil, nil, ErrMetadata
	}
	filter := b.filter.Encode()
	n := b.Count()
	data := make([]byte, 1, 11+len(prefix)+len(filter)+32*(1+storedPeaks(n)))
	data[0] = version
	data = binary.BigEndian.AppendUint16(data, prefixBits)
	data = append(data, prefix...)
	data = binary.BigEndian.AppendUint32(data, uint32(len(filter)))
	data = append(data, filter...)
	data = append(data, b.root[:]...)
	for i, h := range b.peaks {
		if i < levels && n&(1<<i) != 0 {
			data = append(data, h[:]...)
		}
	}
	data = binary.BigEndian.AppendUint32(data, uint32(n))
	return &hx.Stub{Path: bytes.Clone(path), ContentHash: crypto.Keccak256Hash(data)}, data, nil
}

func validPrefix(n uint16, p []byte) bool {
	return n <= 256 && len(p) == (int(n)+7)/8 && (n%8 == 0 || p[len(p)-1]<<(n%8) == 0)
}

// Open requires the trusted tree stub and expected routing prefix. A root
// alone cannot authenticate the candidate set for a negative proof.
func Open(stub *hx.Stub, prefixBits uint16, prefix, data []byte) (Bucket, error) {
	if stub == nil || !validPrefix(prefixBits, prefix) || len(data) < 11+len(prefix)+32 || data[0] != version ||
		binary.BigEndian.Uint16(data[1:]) != prefixBits || !bytes.Equal(prefix, data[3:3+len(prefix)]) ||
		crypto.Keccak256Hash(data) != stub.ContentHash {
		return Bucket{}, ErrMetadata
	}
	n := int(binary.BigEndian.Uint32(data[len(data)-4:]))
	data = data[3+len(prefix) : len(data)-4]
	size := int(binary.BigEndian.Uint32(data))
	data = data[4:]
	if n < 0 || n > Capacity || size < 0 || size != len(data)-32*(1+storedPeaks(n)) {
		return Bucket{}, ErrMetadata
	}
	filter, err := cuckoo.DecodeIndexed(data[:size], n)
	if err != nil {
		return Bucket{}, ErrMetadata
	}
	b := Bucket{filter: filter, root: Hash(data[size : size+32])}
	data = data[size+32:]
	if n == Capacity {
		b.peaks[levels] = b.root
	}
	for i := range levels {
		if n&(1<<i) != 0 {
			b.peaks[i] = Hash(data[:32])
			data = data[32:]
		}
	}
	if b.peaks.root(n) != b.root {
		return Bucket{}, ErrMetadata
	}
	return b, nil
}
