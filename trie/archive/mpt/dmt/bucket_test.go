package dmt

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"math/rand"
	"slices"
	"testing"

	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/trie/archive/cuckoo"
	"github.com/ethereum/go-ethereum/trie/archive/mpt/hx"
)

func TestIndexBoundByTreeRoot(t *testing.T) {
	b := New()
	for i := 0; i < 3; i++ {
		if err := b.BlindAppend(sample(i)); err != nil {
			t.Fatal(err)
		}
	}
	stub, record, err := b.Stub([]byte{1, 2}, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	tree := hx.NewEmpty(nil)
	route, err := tree.MountStub(nil, stub)
	if err != nil {
		t.Fatal(err)
	}
	before := tree.Hash()
	// Swap only two index bytes. The bitmap, fingerprints, count, Merkle
	// root and peaks are unchanged, but the authenticated record must change.
	const first = 7 + 28 + 2
	record[first], record[first+3] = record[first+3], record[first]
	if _, err := Open(stub, 0, nil, record); err == nil {
		t.Fatal("accepted different indices")
	}
	changed := *stub
	changed.ContentHash = crypto.Keccak256Hash(record)
	if err := tree.ReplaceStub(route, stub.Path, &changed); err != nil {
		t.Fatal(err)
	}
	if before == tree.Hash() {
		t.Fatal("unchanged state root")
	}
}

func TestFailedAppendPreservesFrontier(t *testing.T) {
	// Force an overloaded pair of filter buckets with distinct keys.
	var groups [32][]Entry
	for i := 0; i < 100000; i++ {
		e := sample(i)
		h := crypto.Keccak256Hash(e.Key[:])
		if h[3]&31 != 0 {
			continue
		}
		fp := binary.BigEndian.Uint16(h[4:6])
		if fp == 0 {
			continue
		}
		var in [2]byte
		binary.BigEndian.PutUint16(in[:], fp)
		alt := crypto.Keccak256Hash(in[:])[3] & 31
		groups[alt] = append(groups[alt], e)
		if len(groups[alt]) <= cuckoo.MaxIndexedCandidates {
			continue
		}
		var a Archive
		b := New()
		for j, item := range groups[alt] {
			old := b
			if err := a.Append(&b, item); err != nil {
				if err != cuckoo.ErrFull || b != old {
					t.Fatal("failed append changed bucket")
				}
				check(t, &b, &a, groups[alt][:j])
				return
			}
		}
		t.Fatal("expected saturation")
	}
	t.Fatal("missing fixture")
}

func sample(i int) Entry {
	var k Key
	binary.BigEndian.PutUint64(k[24:], uint64(i))
	val := sha256.Sum256(k[:])
	return Entry{k, val[:]}
}

// Reference construction reduces adjacent pairs level by level, independently
// of the proof split, cache or incremental peak updates.
func rebuild(es []Entry) Hash {
	if len(es) == 0 {
		return emptyRoot
	}
	h := make([]Hash, len(es))
	for i, e := range es {
		h[i] = leaf(e)
	}
	for len(h) > 1 {
		prev := h
		h = nil
		for len(prev) >= 2 {
			h = append(h, join(prev[0], prev[1]))
			prev = prev[2:]
		}
		h = append(h, prev...)
	}
	return h[0]
}

func check(t *testing.T, b *Bucket, a *Archive, es []Entry) {
	t.Helper()
	n := len(es)
	if b.Count() != n || len(a.positions) != n || !a.synced(b) || b.Root() != rebuild(es) {
		t.Fatalf("root/count mismatch n=%d", n)
	}
	var want frontier
	for level, offset := levels, 0; level >= 0; level-- {
		w := 1 << level
		if n&w != 0 {
			want[level] = rebuild(es[offset : offset+w])
			offset += w
		}
	}
	if want != b.peaks {
		t.Fatalf("frontier mismatch n=%d", n)
	}
	for i, e := range es {
		if e.Key != a.entries[i].Key || !bytes.Equal(e.Value, a.entries[i].Value) || a.positions[e.Key] != uint8(i) || !slices.Contains(b.Candidates(e.Key), uint8(i)) {
			t.Fatalf("index %d n=%d", i, n)
		}
	}
	stub, rec, err := b.Stub([]byte{1, 2}, 9, []byte{0, 0})
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := Open(stub, 9, []byte{0, 0}, rec)
	if err != nil || decoded != *b {
		t.Fatal("record round trip", err)
	}
}

func TestTransitions(t *testing.T) {
	rng := rand.New(rand.NewSource(20261217))
	var a Archive
	b, peer := New(), New()
	var es []Entry
	check(t, &b, &a, es)
	if !b.VerifyAbsent(Key{}, nil) {
		t.Fatal("empty")
	}
	if _, err := b.Remove(Key{}, nil); err == nil {
		t.Fatal("empty deletion")
	}
	add := func(e Entry) {
		t.Helper()
		if err := a.Append(&b, e); err != nil {
			t.Fatal(len(es), err)
		}
		if err := peer.BlindAppend(e); err != nil || b != peer {
			t.Fatal("blind append mismatch")
		}
		es = append(es, e)
		check(t, &b, &a, es)
	}
	remove := func(i int) {
		t.Helper()
		e := es[i]
		member, err := a.Prove(&b, e.Key, Member)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := peer.VerifyMember(e.Key, member); err != nil || !bytes.Equal(got, e.Value) {
			t.Fatal("member")
		}
		proof, err := a.Prove(&b, e.Key, Removal)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := peer.Remove(e.Key, proof); err != nil || !bytes.Equal(got, e.Value) {
			t.Fatal("remove")
		}
		if got, err := a.Resurrect(&b, e.Key); err != nil || !bytes.Equal(got, e.Value) || b != peer {
			t.Fatal("peer")
		}
		if _, err := peer.Remove(e.Key, proof); err == nil || peer != b {
			t.Fatal("stale proof")
		}
		es[i] = es[len(es)-1]
		es = es[:len(es)-1]
		check(t, &b, &a, es)
		neg, err := a.Prove(&b, e.Key, Absent)
		if err != nil || !b.VerifyAbsent(e.Key, neg) {
			t.Fatal("absence after deletion")
		}
	}
	for i := 0; i < Capacity; i++ {
		add(sample(i))
	}
	if a.Append(&b, sample(0)) != ErrDuplicate || a.Append(&b, sample(Capacity)) != cuckoo.ErrFull || peer != b {
		t.Fatal("non-atomic rejection")
	}
	remove(0)
	add(sample(0))
	for i := 0; i < 1500; i++ {
		if len(es) == 0 || len(es) < Capacity && rng.Intn(2) == 0 {
			e := sample(200 + i)
			e.Value = e.Value[:i%33]
			add(e)
		} else {
			remove(rng.Intn(len(es)))
		}
	}
	for len(es) > 0 {
		remove(len(es) - 1)
	}
	if b != New() {
		t.Fatal("empty reset")
	}
}

func TestEveryRemovalAndNextAppend(t *testing.T) {
	var a Archive
	b := New()
	var es []Entry
	for n := 1; n <= Capacity; n++ {
		e := sample(n - 1)
		if err := a.Append(&b, e); err != nil {
			t.Fatal(err)
		}
		es = append(es, e)
		for i, e := range es {
			p, err := a.Prove(&b, e.Key, Removal)
			if err != nil {
				t.Fatal(err)
			}
			next := b
			if _, err := next.Remove(e.Key, p); err != nil {
				t.Fatal(n, i, err)
			}
			ref := slices.Clone(es)
			ref[i] = ref[n-1]
			if next.Root() != rebuild(ref[:n-1]) {
				t.Fatal("removed", n, i)
			}
			ref[n-1] = e
			if err := next.BlindAppend(e); err != nil || next.Root() != rebuild(ref) {
				t.Fatal("append", n, i, err)
			}
		}
	}
}

func TestCollisions(t *testing.T) {
	// Find three distinct keys sharing both primary bucket and fingerprint.
	groups := map[uint32][]Entry{}
	for i := 0; i < 200000; i++ {
		e := sample(i)
		h := crypto.Keccak256Hash(e.Key[:])
		g := binary.BigEndian.Uint32(h[2:6]) & 0x1fffff
		group := append(groups[g], e)
		groups[g] = group
		if len(group) < 3 {
			continue
		}
		x, y, z := group[0], group[1], group[2]
		var a Archive
		b := New()
		for _, v := range []Entry{x, sample(300001), y} {
			if err := a.Append(&b, v); err != nil {
				t.Fatal(err)
			}
		}
		if !slices.Equal(b.Candidates(z.Key), []uint8{0, 2}) {
			t.Fatal("collisions")
		}
		p, err := a.Prove(&b, z.Key, Absent)
		if err != nil || !b.VerifyAbsent(z.Key, p) || b.VerifyAbsent(x.Key, p) || b.VerifyAbsent(z.Key, p[64:]) || b.VerifyAbsent(z.Key, nil) {
			t.Fatal("candidate coverage")
		}
		if _, err := a.Resurrect(&b, x.Key); err != nil {
			t.Fatal(err)
		}
		check(t, &b, &a, []Entry{y, sample(300001)})
		if !slices.Equal(b.Candidates(z.Key), []uint8{0}) {
			t.Fatal("moved collision")
		}
		return
	}
	t.Fatal("no deterministic collision fixture")
}

func TestTampering(t *testing.T) {
	var a Archive
	b := New()
	for i := 0; i < 31; i++ {
		if err := a.Append(&b, sample(i)); err != nil {
			t.Fatal(err)
		}
	}
	k := sample(5).Key
	p, _ := a.Prove(&b, k, Removal)
	old := b
	reject := func(data []byte) {
		if _, err := b.Remove(k, data); err == nil || b != old {
			t.Fatal("accepted bad proof or changed state")
		}
	}
	for i := range p {
		reject(p[:i])
		p[i] ^= 1
		reject(p)
		p[i] ^= 1
	}
	reject(append(p, 0))
	m, _ := a.Prove(&b, k, Member)
	reject(m)
	if _, err := b.VerifyMember(sample(6).Key, m); err == nil {
		t.Fatal("wrong key")
	}
	stub, rec, _ := b.Stub(nil, 0, nil)
	for i := range rec {
		rec[i] ^= 1
		if _, err := Open(stub, 0, nil, rec); err == nil {
			t.Fatal("unbound metadata", i)
		}
		rec[i] ^= 1
	}
	rec[len(rec)-5] ^= 1
	stub.ContentHash = crypto.Keccak256Hash(rec)
	if _, err := Open(stub, 0, nil, rec); err == nil {
		t.Fatal("inconsistent peaks")
	}
}
