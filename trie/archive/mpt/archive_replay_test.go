package mpt

import (
	"bytes"
	"errors"
	"os"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb/memorydb"
	"github.com/ethereum/go-ethereum/trie/archive/mpt/dmt"
)

func TestArchiveReplayVersionAndIsolation(t *testing.T) {
	local, db, root, b := archivedDense(t, 8, BackendHash)
	// Copy only nodes, schedule and metadata. The verifier never sees a payload.
	snapshot := make(map[string][]byte)
	it := db.NewIterator(nil, nil)
	defer it.Release()
	for it.Next() {
		if !bytes.HasPrefix(it.Key(), archivePrefix) {
			snapshot[string(it.Key())] = bytes.Clone(it.Value())
		}
	}
	if err := it.Error(); err != nil {
		t.Fatal(err)
	}
	var records [][]byte
	capture := &ArchiveReplay{Save: func(q ArchiveQuery, record []byte) error {
		records = append(records, record)
		return nil
	}}
	if err := local.AttachArchiveReplay(capture); err != nil {
		t.Fatal(err)
	}
	k0, k1 := denseKey(0), denseKey(1)
	stale, err := b.dense.archive.Prove(&b.dense.full, dmt.Key(k1), dmt.Removal)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range [][]byte{k0, k1} {
		if _, err := local.Get(k); err != nil {
			t.Fatal(err)
		}
	}
	want := denseCommit(t, local)
	q, p := capture.Queries, capture.Proofs
	if len(q) != 2 || q[0].Version == q[1].Version {
		t.Fatal("missing successive versions")
	}
	if _, err := ProveArchiveRecord(q[1], records[0]); err == nil {
		t.Fatal("served stale record")
	}
	for i := range q {
		got, err := ProveArchiveRecord(q[i], records[i])
		if err != nil || got.Kind != p[i].Kind || !bytes.Equal(got.Data, p[i].Data) {
			t.Fatal("regeneration", i, err)
		}
	}
	corrupt := ArchiveProof{Kind: dmt.Removal, Data: bytes.Clone(p[1].Data)}
	corrupt.Data[len(corrupt.Data)-1] ^= 1
	for _, test := range []struct {
		name  string
		proof ArchiveProof
		err   error
	}{
		{"missing", ArchiveProof{}, errors.New("missing witness")},
		{"timeout", ArchiveProof{}, os.ErrDeadlineExceeded},
		{"out-of-order", p[0], nil},
		{"old-version", ArchiveProof{dmt.Removal, stale}, nil},
		{"corrupt", corrupt, nil},
		{"wrong-kind", ArchiveProof{dmt.Member, p[1].Data}, nil},
		{"false-absence", ArchiveProof{dmt.Absent, nil}, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			clean := &testStore{memorydb.New()}
			for k, v := range snapshot {
				if err := clean.Put([]byte(k), v); err != nil {
					t.Fatal(err)
				}
			}
			tr, err := New(root, clean, &local.config)
			if err != nil {
				t.Fatal(err)
			}
			i := 0
			verifier := &ArchiveReplay{Fetch: func(req ArchiveQuery) (ArchiveProof, error) {
				i++
				if i == 1 {
					return p[0], nil
				}
				if i == 2 {
					return test.proof, test.err
				}
				return p[1], nil
			}}
			if err := tr.AttachArchiveReplay(verifier); err != nil {
				t.Fatal(err)
			}
			if _, err := tr.Get(k0); err != nil {
				t.Fatal(err)
			}
			if _, err := tr.Get(k1); err == nil || errors.Is(err, ErrNotFound) {
				t.Fatal("invalid result", err)
			}
			if got, err := tr.Get(k1); err != nil || !bytes.Equal(got, denseKey(101)) {
				t.Fatal("retry", err)
			}
			if got := denseCommit(t, tr); !bytes.Equal(got, want) {
				t.Fatal("root mismatch after retry")
			}
			if tr.bucketIO.payloadReads != 0 || tr.archiveLRU.Len() != 0 || tr.residentEntries != 0 {
				t.Fatal("local payload access")
			}
			iter := clean.NewIterator(archivePrefix, nil)
			defer iter.Release()
			if iter.Next() || iter.Error() != nil {
				t.Fatal("payload persisted")
			}
		})
	}
}

func TestArchiveReplayCoverage(t *testing.T) {
	for _, n := range []int{1, 3, 32, 127, 128} {
		_, _, _, b := archivedDense(t, n, BackendHash)
		p := b.dense.archive.CoverageProof()
		full := b.dense.full
		keys, err := full.CoverageKeys(p)
		if err != nil || len(keys) != n {
			t.Fatal(n, err)
		}
		for k := range b.entries {
			if _, ok := keys[k]; !ok {
				t.Fatal("missing key")
			}
		}
		if _, err := full.CoverageKeys(p[:len(p)-1]); err == nil {
			t.Fatal("truncated digest list")
		}
		p[0] ^= 1
		if _, err := full.CoverageKeys(p); err == nil {
			t.Fatal("corrupt key")
		}
	}
}
