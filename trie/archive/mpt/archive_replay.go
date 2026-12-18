// Optional DMT archive experiment. The normal trie has no attached replay.
package mpt

import (
	"bytes"
	"errors"
	"fmt"
	"time"

	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/rlp"
	"github.com/ethereum/go-ethereum/trie/archive/cuckoo"
	"github.com/ethereum/go-ethereum/trie/archive/mpt/dmt"
	"github.com/ethereum/go-ethereum/trie/archive/mpt/hx"
)

// ArchiveQuery binds a request to the pre-operation version. The metadata
// anchor covers the indexed filter as well as the Merkle root.
type ArchiveQuery struct {
	Path    []byte
	Version [32]byte
	Key     dmt.Key
	Kind    dmt.Kind
	Ordinal uint8 `rlp:"optional"`
}

const CoverageKind dmt.Kind = 3

type ArchiveProof struct {
	Kind dmt.Kind
	Data []byte
}

type archiveRecord struct{ Meta, Payload []byte }

// ArchiveReplay is single-owner, one block at a time. Local exports historical
// records via Save. A verifier receives only Fetch and cannot load a payload.
type ArchiveReplay struct {
	Save                                                    func(ArchiveQuery, []byte) error
	Fetch                                                   func(ArchiveQuery) (ArchiveProof, error)
	Queries                                                 []ArchiveQuery
	Proofs                                                  []ArchiveProof
	ExportTime, FetchTime, VerifyTime                       time.Duration
	LocalLoadNS, ResurrectionNS                             []int64
	ResurrectionVerify, FalsePositiveVerify, MutationVerify time.Duration
	ResurrectionProofs                                      int
	slots                                                   map[*bucket]int
	hits                                                    map[*bucket]replayHit
}

type replayHit struct {
	value []byte
	next  dmt.Bucket
	proof []byte
}

func (t *Trie) AttachArchiveReplay(r *ArchiveReplay) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if r == nil || (r.Save == nil) == (r.Fetch == nil) || t.replay != nil ||
		t.config.BucketScheme != SchemeDMT || t.dirty || len(t.pendingAudits) > 0 ||
		(r.Fetch != nil && t.archiveLRU.Len() != 0) {
		return errors.New("archive replay requires a clean DMT trie and exactly one source")
	}
	r.slots = make(map[*bucket]int)
	r.hits = make(map[*bucket]replayHit)
	t.replay = r
	return nil
}

func (r *ArchiveReplay) ResetBlock() {
	r.Queries = nil
	r.Proofs = nil
	r.LocalLoadNS, r.ResurrectionNS = nil, nil
	r.ExportTime, r.FetchTime, r.VerifyTime = 0, 0, 0
	r.ResurrectionVerify, r.FalsePositiveVerify, r.MutationVerify = 0, 0, 0
	r.ResurrectionProofs = 0
	clear(r.slots)
	clear(r.hits)
}

func (t *Trie) verifier() bool { return t.replay != nil && t.replay.Fetch != nil }

func replayQuery(b *bucket, k dmt.Key, kind dmt.Kind) (ArchiveQuery, []byte, error) {
	st, meta, err := b.dense.full.Stub(b.path, b.prefixBits, b.prefixBuf[:(int(b.prefixBits)+7)/8])
	if err != nil {
		return ArchiveQuery{}, nil, err
	}
	return ArchiveQuery{Path: b.path, Version: st.ContentHash, Key: k, Kind: kind}, meta, nil
}

// Reserve a slot before probing the next sibling. Positive removal proofs
// are generated later, after all sibling candidates have been checked.
func (t *Trie) recordQuery(b *bucket, k dmt.Key, kind dmt.Kind) error {
	r := t.replay
	start := time.Now()
	defer func() { r.ExportTime += time.Since(start) }()
	q, meta, err := replayQuery(b, k, kind)
	if err != nil {
		return err
	}
	if kind == dmt.Removal {
		q.Ordinal = uint8(t.ordinal(b))
	}
	record, err := rlp.EncodeToBytes(archiveRecord{meta, t.encodeBucket(b)})
	if err != nil {
		return err
	}
	if err = r.Save(q, record); err != nil {
		return err
	}
	r.slots[b] = len(r.Queries)
	r.Queries = append(r.Queries, q)
	r.Proofs = append(r.Proofs, ArchiveProof{})
	return nil
}

func (r *ArchiveReplay) recordProof(b *bucket, kind dmt.Kind, proof []byte) {
	i, ok := r.slots[b]
	if !ok {
		panic("missing DMT replay request")
	}
	r.Proofs[i] = ArchiveProof{kind, proof}
	delete(r.slots, b)
}

// ProveArchiveRecord runs on the archive side. Reopen the exact authenticated
// state and restore the original leaf order, then generate a fresh proof.
func ProveArchiveRecord(q ArchiveQuery, record []byte) (ArchiveProof, error) {
	var rec archiveRecord
	if err := rlp.DecodeBytes(record, &rec); err != nil {
		return ArchiveProof{}, err
	}
	if crypto.Keccak256Hash(rec.Meta) != q.Version {
		return ArchiveProof{}, dmt.ErrMetadata
	}
	b, err := openDenseBucket(&hx.Stub{Path: q.Path, ContentHash: q.Version}, rec.Meta)
	if err != nil {
		return ArchiveProof{}, err
	}
	b.entries = make(map[string][]byte, b.count)
	if err = (&Trie{}).decodeBucket(rec.Payload, b); err != nil {
		return ArchiveProof{}, err
	}
	if q.Kind == CoverageKind {
		return ArchiveProof{CoverageKind, b.dense.archive.CoverageProof()}, nil
	}
	if q.Kind != dmt.Removal && q.Kind != dmt.Member {
		return ArchiveProof{}, dmt.ErrProof
	}
	kind := q.Kind
	if _, ok := b.entries[string(q.Key[:])]; !ok {
		kind = dmt.Absent
	}
	if kind == dmt.Removal {
		data, err := b.dense.archive.ProveAt(&b.dense.full, q.Key, int(q.Ordinal))
		return ArchiveProof{kind, data}, err
	}
	data, err := b.dense.archive.Prove(&b.dense.full, q.Key, kind)
	return ArchiveProof{kind, data}, err
}

func (t *Trie) requestProof(b *bucket, k dmt.Key, kind dmt.Kind) (ArchiveProof, error) {
	r := t.replay
	q, _, err := replayQuery(b, k, kind)
	if kind == dmt.Removal {
		q.Ordinal = uint8(t.ordinal(b))
	}
	if err != nil {
		return ArchiveProof{}, err
	}
	start := time.Now()
	p, err := r.Fetch(q)
	r.FetchTime += time.Since(start)
	if err != nil {
		return ArchiveProof{}, fmt.Errorf("archive fetch %x: %w", b.path, err)
	}
	if p.Kind != kind && (kind == CoverageKind || p.Kind != dmt.Absent) {
		return ArchiveProof{}, dmt.ErrProof
	}
	r.Queries = append(r.Queries, q)
	r.Proofs = append(r.Proofs, p)
	return p, nil
}

func queryKind(remove bool) dmt.Kind {
	if remove {
		return dmt.Removal
	}
	return dmt.Member
}

func (t *Trie) verifyCandidate(b *bucket, key []byte, remove bool) (bool, error) {
	r, k := t.replay, dmt.Key(key)
	p, err := t.requestProof(b, k, queryKind(remove))
	if err != nil {
		return false, err
	}
	start := time.Now()
	defer func() { r.VerifyTime += time.Since(start) }()
	next := b.dense.full
	var value []byte
	switch p.Kind {
	case dmt.Absent:
		begin := time.Now()
		ok := next.VerifyAbsent(k, p.Data)
		r.FalsePositiveVerify += time.Since(begin)
		if !ok {
			return false, dmt.ErrProof
		}
		if remove && t.config.VerifyAtCommit {
			t.captureDenseProof(b, denseProof{key: k, kind: p.Kind, proof: p.Data, after: next.Root()})
		}
		return false, nil
	case dmt.Member:
		value, err = next.VerifyMember(k, p.Data)
	case dmt.Removal:
		if t.buffer != nil {
			ordinal := t.ordinal(b)
			begin := time.Now()
			value, err = next.VerifyAt(k, ordinal, p.Data)
			elapsed := time.Since(begin)
			if t.mutationProbe {
				r.MutationVerify += elapsed
			} else {
				r.ResurrectionVerify += elapsed
				r.ResurrectionProofs++
			}
		} else {
			value, err = next.Remove(k, p.Data)
		}
	default:
		return false, dmt.ErrProof
	}
	if err != nil {
		return false, err
	}
	// Do not publish a partial removal if another candidate fails verification.
	r.hits[b] = replayHit{value, next, p.Data}
	return true, nil
}

func (t *Trie) candidateValue(b *bucket, key []byte) ([]byte, bool) {
	if t.verifier() {
		hit, ok := t.replay.hits[b]
		return hit.value, ok
	}
	v, ok := b.entries[string(key)]
	return v, ok
}

func (t *Trie) applyReplayRemoval(b *bucket, key, value []byte) (int64, error) {
	hit, ok := t.replay.hits[b]
	if !ok || !bytes.Equal(value, hit.value) || hit.next.Count() != b.count-1 {
		return 0, dmt.ErrProof
	}
	delete(t.replay.hits, b)
	b.dense.full = hit.next
	if t.config.VerifyAtCommit {
		t.captureDenseProof(b, denseProof{key: dmt.Key(key), kind: dmt.Removal, proof: hit.proof, after: hit.next.Root()})
	}
	return int64(len(b.metaBytes) + len(hit.proof)), nil
}

// Deletions keep a conservative coverage prefix. If a new key lies outside
// it, the exact post-append prefix follows from that key and the old prefix.
// Otherwise authenticate the remaining keys before narrowing the prefix.
func (t *Trie) replayAppend(b *bucket, entries []hx.ExtractedEntry) (int, error) {
	if len(entries) == 0 {
		return 0, nil
	}
	r := t.replay
	keys := map[string][]byte{string(b.prefixBuf[:]): nil}
	needKeys := keyHasBitPrefix(entries[0].Key, &b.prefixBuf, b.prefixBits)
	if needKeys {
		if !t.verifier() {
			if err := t.loadBucketLocked(b); err != nil {
				return 0, err
			}
			if err := t.recordQuery(b, dmt.Key{}, CoverageKind); err != nil {
				return 0, err
			}
			r.recordProof(b, CoverageKind, b.dense.archive.CoverageProof())
		} else {
			p, err := t.requestProof(b, dmt.Key{}, CoverageKind)
			if err != nil {
				return 0, err
			}
			start := time.Now()
			keys, err = b.dense.full.CoverageKeys(p.Data)
			r.VerifyTime += time.Since(start)
			if err != nil {
				return 0, err
			}
		}
	}
	if !t.verifier() {
		return t.appendResidentLocked(b, entries)
	}
	// AMT retires archived copies before any hot write. Only fresh keys
	// can enter the prune batch. A blind rewrite is not a valid replay.
	next := b.dense.full
	n := 0
	var added int64
	var result error
	for _, e := range entries {
		if len(e.Key) != 32 {
			return 0, errDenseKey
		}
		if _, ok := keys[string(e.Key)]; ok && needKeys {
			return 0, dmt.ErrDuplicate
		}
		if err := next.BlindAppend(dmt.Entry{Key: dmt.Key(e.Key), Value: e.Value}); err != nil {
			if !errors.Is(err, cuckoo.ErrFull) {
				return 0, err
			}
			result = errBucketSaturated
			break
		}
		keys[string(e.Key)] = nil
		added += int64(8 + len(e.Key) + len(e.Value))
		n++
	}
	if n == 0 {
		return 0, result
	}
	b.dense.full = next
	b.count += n
	t.archiveBytes += added
	t.scheduleDirty = true
	b.prefixBuf, b.prefixBits = coveragePrefixBits(keys)
	t.markBucketDirtyLocked(b)
	if err := t.hot.ReplaceStub(b.mount, b.path, b.stub()); err != nil {
		return n, err
	}
	t.markDirtyLocked()
	b.stubPending = false
	return n, result
}
