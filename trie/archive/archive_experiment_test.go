package archive_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"hash"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/ethdb/leveldb"
	"github.com/ethereum/go-ethereum/rlp"
	"github.com/ethereum/go-ethereum/trie/archive"
	"github.com/ethereum/go-ethereum/trie/archive/mpt"
	"github.com/ethereum/go-ethereum/trie/archive/mpt/dmt"
)

type sampleBlock struct {
	Before, After, Reads, List, Bundle []byte
}
type experimentRow struct {
	Block                                                                        uint64
	Mode                                                                         string
	DelayNS                                                                      int64
	Ops, Requests, Absent, Coverage, CoverageBytes, ListBytes, BundleBytes       int
	Buckets                                                                      int64
	Calls, Sent, Received                                                        int
	WallNS, ExportNS, DecodeNS, FetchNS, VerifyNS, AuditNS                       int64
	ResurrectionProofs                                                           int
	ResurrectionVerifyNS, FalsePositiveVerifyNS, MutationVerifyNS, BlockUpdateNS int64
	RPCNS, LocalLoadNS, ResurrectionNS                                           []int64
	Root                                                                         string
}
type experiment struct {
	replay    mpt.ArchiveReplay
	trie      *mpt.Trie
	blocks    *leveldb.Database
	rpc       *archiveRPC
	out       *json.Encoder
	reads     hash.Hash
	before    []byte
	remaining []mpt.ArchiveProof
	row       experimentRow
}

func init() { archive.NewArchiveExperiment = newExperiment }

func checkExperiment(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func experimentDB(t *testing.T, dir, name string, readonly bool) *leveldb.Database {
	t.Helper()
	db, err := leveldb.New(filepath.Join(dir, name), 32, 32, "archive-experiment-"+name, readonly)
	checkExperiment(t, err)
	t.Cleanup(func() { checkExperiment(t, db.Close()) })
	return db
}

func experimentOutput(t *testing.T, dir string) *json.Encoder {
	f, err := os.OpenFile(filepath.Join(dir, "archive.jsonl"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	checkExperiment(t, err)
	t.Cleanup(func() { checkExperiment(t, f.Close()) })
	return json.NewEncoder(f)
}

func experimentClient(t *testing.T, dir string, delay time.Duration) *archiveRPC {
	db := experimentDB(t, dir, "versions", true)
	c, err := startArchiveRPC(db, delay)
	checkExperiment(t, err)
	t.Cleanup(c.close)
	return c
}

func newExperiment(t *testing.T, hot archive.TraceHotTrie, mode, dir, sample string, delay time.Duration) archive.ArchiveExperiment {
	e := &experiment{trie: hot.(mptHotLayer).trie, reads: sha256.New(), out: experimentOutput(t, dir)}
	e.row.Mode = mode
	e.row.DelayNS = int64(delay)
	switch mode {
	case "local":
		sample = dir
		versions := experimentDB(t, dir, "versions", false)
		e.replay.Save = func(q mpt.ArchiveQuery, data []byte) error { return versions.Put(recordKey(q), data) }
	case "remote":
		e.rpc = experimentClient(t, sample, delay)
		e.replay.Fetch = e.rpc.one
	case "witness":
		e.replay.Fetch = func(mpt.ArchiveQuery) (mpt.ArchiveProof, error) {
			if len(e.remaining) == 0 {
				return mpt.ArchiveProof{}, errors.New("missing witness")
			}
			p := e.remaining[0]
			e.remaining = e.remaining[1:]
			return p, nil
		}
	default:
		t.Fatal("unknown mode")
	}
	e.blocks = experimentDB(t, sample, "blocks", mode != "local")
	checkExperiment(t, e.trie.AttachArchiveReplay(&e.replay))
	return e
}

func blockKey(h uint64) []byte { return binary.BigEndian.AppendUint64([]byte{'b'}, h) }
func (e *experiment) Begin(t *testing.T, h uint64) {
	e.row = experimentRow{Block: h, Mode: e.row.Mode, DelayNS: e.row.DelayNS}
	e.replay.ResetBlock()
	e.reads.Reset()
	e.before = bytes.Clone(e.trie.Root())
	if e.row.Mode == "witness" {
		raw, err := e.blocks.Get(blockKey(h))
		checkExperiment(t, err)
		var block sampleBlock
		checkExperiment(t, rlp.DecodeBytes(raw, &block))
		e.remaining = nil
		if len(block.Bundle) > 0 {
			start := time.Now()
			err := rlp.DecodeBytes(block.Bundle, &e.remaining)
			e.row.DecodeNS = time.Since(start).Nanoseconds()
			checkExperiment(t, err)
		}
	}
}
func (e *experiment) Read(k, v []byte, err error) {
	e.reads.Write(k)
	var h [5]byte
	if err != nil {
		h[0] = 1
	}
	binary.BigEndian.PutUint32(h[1:], uint32(len(v)))
	e.reads.Write(h[:])
	e.reads.Write(v)
}

func archivePackets(t *testing.T, qs []mpt.ArchiveQuery, ps []mpt.ArchiveProof) ([]byte, []byte) {
	if len(qs) != len(ps) {
		t.Fatal("archive proof count mismatch")
	}
	if len(qs) == 0 {
		return nil, nil
	}
	list, err := rlp.EncodeToBytes(qs)
	checkExperiment(t, err)
	bundle, err := rlp.EncodeToBytes(ps)
	checkExperiment(t, err)
	return list, bundle
}
func (c *archiveRPC) finish(row *experimentRow) {
	row.Calls, row.Sent, row.Received, row.RPCNS = c.calls, c.sent, c.received, c.durations
	c.calls, c.sent, c.received, c.durations = 0, 0, 0, nil
}
func (e *experiment) End(t *testing.T, root []byte, ops int, elapsed, audit time.Duration, buckets int64) {
	row, r := &e.row, &e.replay
	if len(e.remaining) != 0 {
		t.Fatal("unused witnesses", row.Block)
	}
	start := time.Now()
	list, bundle := archivePackets(t, r.Queries, r.Proofs)
	block := sampleBlock{e.before, root, e.reads.Sum(nil), list, bundle}
	encoded, err := rlp.EncodeToBytes(block)
	checkExperiment(t, err)
	if row.Mode == "local" {
		checkExperiment(t, e.blocks.Put(blockKey(row.Block), encoded))
		row.ExportNS = (r.ExportTime + time.Since(start)).Nanoseconds()
	} else {
		// Compare only after execution. Remote never obtains a query from the list.
		expected, err := e.blocks.Get(blockKey(row.Block))
		checkExperiment(t, err)
		if !bytes.Equal(encoded, expected) {
			t.Fatalf("block %d diverged: roots, reads, ordered versioned queries or proofs", row.Block)
		}
	}
	row.Root = fmt.Sprintf("%x", root)
	row.Ops, row.Requests, row.Buckets = ops, len(r.Queries), buckets
	row.ListBytes, row.BundleBytes = len(list), len(bundle)
	for _, p := range r.Proofs {
		if p.Kind == dmt.Absent {
			row.Absent++
		}
		if p.Kind == mpt.CoverageKind {
			row.Coverage++
			row.CoverageBytes += len(p.Data)
		}
	}
	row.WallNS = (elapsed - r.ExportTime).Nanoseconds() + row.DecodeNS
	row.AuditNS = audit.Nanoseconds()
	_, _, update := e.trie.BlockStats()
	row.BlockUpdateNS = update.Nanoseconds()
	row.ResurrectionProofs = r.ResurrectionProofs
	row.ResurrectionVerifyNS = r.ResurrectionVerify.Nanoseconds()
	row.FalsePositiveVerifyNS = r.FalsePositiveVerify.Nanoseconds()
	row.MutationVerifyNS = r.MutationVerify.Nanoseconds()
	row.VerifyNS = r.VerifyTime.Nanoseconds()
	row.LocalLoadNS = r.LocalLoadNS
	row.ResurrectionNS = r.ResurrectionNS
	if e.rpc != nil {
		row.FetchNS = r.FetchTime.Nanoseconds()
		e.rpc.finish(row)
		if row.Calls != row.Requests {
			t.Fatal("unexpected serial RPC count")
		}
	}
	checkExperiment(t, e.out.Encode(row))
}

// Batch measures fetching only. Lists are already known and no changes are
// applied to a verifier trie in this test.
func TestArchiveBatch(t *testing.T) {
	if flag.Lookup("archiveMode").Value.String() != "batch" {
		t.Skip("use -archiveMode=batch")
	}
	dir := flag.Lookup("traceStressBaseDir").Value.String()
	sample := flag.Lookup("archiveSample").Value.String()
	delay, err := time.ParseDuration(flag.Lookup("archiveDelay").Value.String())
	checkExperiment(t, err)
	if sample == "" || dir == "" || delay < 0 {
		t.Fatal("invalid batch arguments")
	}
	checkExperiment(t, os.Mkdir(dir, 0700))
	out := experimentOutput(t, dir)
	blocks := experimentDB(t, sample, "blocks", true)
	rpc := experimentClient(t, sample, delay)
	it := blocks.NewIterator([]byte{'b'}, nil)
	defer it.Release()
	n := 0
	for it.Next() {
		var b sampleBlock
		checkExperiment(t, rlp.DecodeBytes(it.Value(), &b))
		row := experimentRow{Block: binary.BigEndian.Uint64(it.Key()[1:]), Mode: "batch", DelayNS: int64(delay), ListBytes: len(b.List), BundleBytes: len(b.Bundle)}
		if len(b.List) > 0 {
			var qs []mpt.ArchiveQuery
			checkExperiment(t, rlp.DecodeBytes(b.List, &qs))
			row.Requests = len(qs)
			start := time.Now()
			proofs, err := rpc.fetch(qs)
			row.FetchNS = time.Since(start).Nanoseconds()
			checkExperiment(t, err)
			data, err := rlp.EncodeToBytes(proofs)
			checkExperiment(t, err)
			if !bytes.Equal(data, b.Bundle) {
				t.Fatalf("batch proof mismatch at %d", row.Block)
			}
		}
		rpc.finish(&row)
		checkExperiment(t, out.Encode(row))
		n++
	}
	checkExperiment(t, it.Error())
	if n == 0 {
		t.Fatal("empty sample")
	}
}
