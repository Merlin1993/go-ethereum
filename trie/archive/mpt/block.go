package mpt

import (
	"bytes"
	"errors"
	"time"

	"github.com/ethereum/go-ethereum/internal/jointreplay"
	"github.com/ethereum/go-ethereum/trie/archive/mpt/dmt"
	"github.com/ethereum/go-ethereum/trie/archive/mpt/ecmh"
)

// BeginBlock is called after pruning, before any application operation.
// No mutation is published to a bucket or the hot tree until Commit.
func (t *Trie) BeginBlock() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.buffer != nil || len(t.pendingAudits) != 0 || !t.config.VerifyAtCommit || !t.config.ActivateArchivedKeyOnRead {
		return errors.New("invalid block cache boundary")
	}
	t.buffer = &t.scratch
	t.blockUpdate = 0
	return nil
}

func (t *Trie) BlockStats() (int64, int64, time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.blockHits, t.blockWrites, t.blockUpdate
}

type blockChanges struct {
	bucket   *bucket
	removals []dmt.RemovalProof
	next     dmt.Bucket
}

func (t *Trie) ordinal(b *bucket) int {
	if t.buffer != nil {
		if i, ok := t.auditedPaths[string(b.path)]; ok {
			if c := t.pendingAudits[i].changes; c != nil {
				return len(c.removals)
			}
		}
	}
	return 0
}

func (t *Trie) stageRemoval(b *bucket, key, value []byte) (int64, error) {
	k := dmt.Key(key)
	var proof []byte
	if b.dense != nil {
		if t.verifier() {
			h, ok := t.replay.hits[b]
			if !ok || !bytes.Equal(h.value, value) {
				return 0, dmt.ErrProof
			}
			proof = h.proof
			delete(t.replay.hits, b)
		} else {
			var err error
			proof, err = b.dense.archive.ProveAt(&b.dense.full, k, t.ordinal(b))
			if err != nil {
				return 0, err
			}
			got, verifyErr := b.dense.full.VerifyAt(k, t.ordinal(b), proof)
			if verifyErr != nil || !bytes.Equal(value, got) {
				return 0, dmt.ErrProof
			}
			if t.replay != nil {
				t.replay.recordProof(b, dmt.Removal, proof)
			}
		}
		t.captureDenseProof(b, denseProof{key: k, kind: dmt.Removal, proof: proof})
	} else {
		t.captureBucketAuditLocked(b)
	}
	a := &t.pendingAudits[t.auditedPaths[string(b.path)]]
	if a.changes == nil {
		a.changes = &blockChanges{bucket: b}
		// Keep the initial payload resident through all probes in this block.
		t.markBucketDirtyLocked(b)
	}
	a.changes.removals = append(a.changes.removals, dmt.RemovalProof{Key: k, Value: value, Proof: proof})
	if b.dense == nil {
		return 0, nil
	}
	return int64(len(proof) + len(b.metaBytes)), nil
}

func (c *blockChanges) verify(initial dmt.Bucket, proofs []denseProof) error {
	i := 0
	for _, p := range proofs {
		switch p.kind {
		case dmt.Absent:
			if !initial.VerifyAbsent(p.key, p.proof) {
				return dmt.ErrProof
			}
		case dmt.Removal:
			if i >= len(c.removals) || p.key != c.removals[i].Key || !bytes.Equal(p.proof, c.removals[i].Proof) {
				return dmt.ErrProof
			}
			i++
		default:
			return dmt.ErrProof
		}
	}
	if i != len(c.removals) {
		return dmt.ErrProof
	}
	if err := initial.RemoveBlock(c.removals); err != nil {
		return err
	}
	c.next = initial
	return nil
}

func (t *Trie) finishBlockLocked() error {
	start := time.Now()
	for _, a := range t.pendingAudits {
		c := a.changes
		if c == nil {
			continue
		}
		b := c.bucket
		if b.dense != nil {
			if !t.verifier() {
				if err := b.dense.archive.ApplyBlock(&c.next, c.removals); err != nil {
					return err
				}
			}
			b.dense.full = c.next
		} else {
			items := make([][]byte, 0, len(c.removals))
			for _, r := range c.removals {
				b.filter.Delete(r.Key[:])
				items = append(items, bucketItem(r.Key[:], r.Value))
			}
			b.commitment = ecmh.DeleteBatch(b.commitment, items)
		}
		for _, r := range c.removals {
			if err := t.accountRemovalLocked(b, r.Key[:], r.Value); err != nil {
				return err
			}
		}
	}
	t.blockHits, t.blockWrites = t.buffer.Hits, int64(t.buffer.Len())
	if t.buffer.Len() > 0 {
		if err := t.ensureHotLocked(); err != nil {
			return err
		}
		if err := t.buffer.Flush(func(key, value []byte) error {
			if len(value) == 0 {
				return t.hot.Delete(key)
			}
			return t.hot.Update(key, value)
		}); err != nil {
			return err
		}
		t.markDirtyLocked()
	}
	t.resetBlockLocked()
	t.blockUpdate = time.Since(start)
	return nil
}
func (t *Trie) resetBlockLocked() {
	if t.buffer != nil {
		t.buffer.Reset()
		t.buffer = nil
	}
}

type blockCache = jointreplay.Block
