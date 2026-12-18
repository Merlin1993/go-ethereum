// Copyright 2026 The go-ethereum Authors
// This file is part of the go-ethereum library.

package mpt

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/ethereum/go-ethereum/trie/archive/cuckoo"
	"github.com/ethereum/go-ethereum/trie/archive/mpt/dmt"
	"github.com/ethereum/go-ethereum/trie/archive/mpt/hx"
)

const (
	SchemeECMH           = "ecmh"
	SchemeDMT            = "dmt"
	densePayloadVersion  = byte(3)
	denseScheduleVersion = byte(5)
)

var errDenseKey = errors.New("mpt archive: DMT requires a 32-byte key")

// Only the full-node state survives eviction. Archive is reconstructed
// from the ordered payload on the next proof request.
type denseBucket struct {
	full    dmt.Bucket
	archive *dmt.Archive
}

func openDenseBucket(st *hx.Stub, data []byte) (*bucket, error) {
	if len(data) < 3 {
		return nil, dmt.ErrMetadata
	}
	bits := binary.BigEndian.Uint16(data[1:])
	size := (int(bits) + 7) / 8
	if bits > 256 || len(data) < 3+size {
		return nil, dmt.ErrMetadata
	}
	prefix := data[3 : 3+size]
	state, err := dmt.Open(st, bits, prefix, data)
	if err != nil {
		return nil, err
	}
	if state.Count() == 0 {
		return nil, dmt.ErrMetadata
	}
	b := &bucket{dense: &denseBucket{full: state}, path: bytes.Clone(st.Path), prefixBits: bits,
		metaBytes: data, metaHash: st.ContentHash, count: state.Count()}
	copy(b.prefixBuf[:], prefix)
	return b, nil
}

func insertFingerprint(d *denseBucket, f *cuckoo.Filter, e hx.ExtractedEntry) error {
	if d == nil {
		return f.Insert(e.Key)
	}
	if len(e.Key) != 32 {
		return errDenseKey
	}
	return d.archive.Append(&d.full, dmt.Entry{Key: dmt.Key(e.Key), Value: e.Value})
}

// A block can consume multiple proofs against successive states of the
// same bucket. Share only its initial authenticated metadata, never the
// individual removal or negative witnesses.
type denseProof struct {
	key      dmt.Key
	kind     dmt.Kind
	mutation bool // removal on a blind overwrite/delete, not a read resurrection
	proof    []byte
	after    dmt.Hash
}

func (t *Trie) captureDenseProof(b *bucket, p denseProof) {
	p.mutation = t.mutationProbe
	id := string(b.path)
	if t.auditedPaths == nil {
		t.auditedPaths = make(map[string]int)
	}
	i, ok := t.auditedPaths[id]
	if !ok {
		i = len(t.pendingAudits)
		t.auditedPaths[id] = i
		t.pendingAudits = append(t.pendingAudits, bucketAudit{
			path: bytes.Clone(b.path), metaBytes: bytes.Clone(b.metaBytes), metaHash: b.metaHash,
		})
		t.pendingProofBytes += int64(len(b.metaBytes))
	}
	a := &t.pendingAudits[i]
	a.dense = append(a.dense, p)
	t.pendingProofBytes += int64(len(p.proof))
}

// PendingDMTProofBytes reads the canonical witnesses once before commit.
// Each buffered key is probed at most once. One Absent witness covers all
// candidates of that bucket. The metadata and audit pass add no bytes.
func (t *Trie) PendingDMTProofBytes() (resurrections, falsePositives int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range t.pendingAudits {
		for _, p := range t.pendingAudits[i].dense {
			switch p.kind {
			case dmt.Removal:
				if !p.mutation {
					resurrections += int64(len(p.proof))
				}
			case dmt.Absent:
				falsePositives += int64(len(p.proof))
			}
		}
	}
	return
}

func verifyDenseAudit(a bucketAudit) error {
	b, err := openDenseBucket(&hx.Stub{Path: a.path, ContentHash: a.metaHash}, a.metaBytes)
	if err != nil {
		return fmt.Errorf("mpt archive: DMT audit %x: %w", a.path, err)
	}
	if a.changes != nil {
		return a.changes.verify(b.dense.full, a.dense)
	}
	for _, p := range a.dense {
		switch p.kind {
		case dmt.Removal:
			if _, err := b.dense.full.Remove(p.key, p.proof); err != nil {
				return err
			}
		case dmt.Absent:
			if !b.dense.full.VerifyAbsent(p.key, p.proof) {
				return dmt.ErrProof
			}
		default:
			return dmt.ErrProof
		}
		if b.dense.full.Root() != p.after {
			return dmt.ErrProof
		}
	}
	return nil
}

func (t *Trie) checkDenseLookup(b *bucket, key []byte, kind dmt.Kind, audit bool) error {
	k := dmt.Key(key)
	d := b.dense
	proof, err := d.archive.Prove(&d.full, k, kind)
	if err != nil {
		return err
	}
	if t.replay != nil {
		t.replay.recordProof(b, kind, proof)
	}
	if kind == dmt.Member {
		value, err := d.full.VerifyMember(k, proof)
		if err != nil || !bytes.Equal(value, b.entries[string(key)]) {
			return dmt.ErrProof
		}
		return nil
	}
	if !d.full.VerifyAbsent(k, proof) {
		return dmt.ErrProof
	}
	if audit {
		t.captureDenseProof(b, denseProof{key: k, kind: kind, proof: proof, after: d.full.Root()})
	}
	return nil
}

func (t *Trie) removeDense(b *bucket, key, value []byte) (int64, error) {
	if t.verifier() {
		return t.applyReplayRemoval(b, key, value)
	}
	d := b.dense
	k := dmt.Key(key)
	proof, err := d.archive.RemoveEntry(&d.full, dmt.Entry{Key: k, Value: value})
	if err != nil {
		return 0, err
	}
	if t.replay != nil {
		t.replay.recordProof(b, dmt.Removal, proof)
	}
	if t.config.VerifyAtCommit {
		t.captureDenseProof(b, denseProof{key: k, kind: dmt.Removal, proof: proof, after: d.full.Root()})
	}
	return int64(len(b.metaBytes) + len(proof)), nil
}
