package mpt

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"flag"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethdb/memorydb"
	trieutils "github.com/ethereum/go-ethereum/trie/utils"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

var (
	coldXatuRaw     = flag.String("coldXatuRaw", "", "Xatu raw Parquet directory; explicit opt-in")
	coldXatuReads   = flag.String("coldXatuReads", "", "projected read directory")
	coldXatuAdapter = flag.String("coldXatuAdapter", "", "existing combined input adapter")
	coldXatuPython  = flag.String("coldXatuPython", "python3", "Python environment")
	coldXatuStart   = flag.Uint64("coldXatuStart", 9000000, "first block")
	coldXatuEnd     = flag.Uint64("coldXatuEnd", 9000999, "last block")
	coldXatuDepth   = flag.Int("coldXatuDepth", 4, "test domain depth")
	coldXatuOut     = flag.String("coldXatuOut", "", "fresh report directory")
)

// Check the same combined storage-read/diff input as the full replay against
// an independent key/value model, with per-block pruning and full bucket audits.
func TestColdWriteXatuLogicalModel(t *testing.T) {
	if *coldXatuRaw == "" {
		t.Skip("explicit dataset input required")
	}
	if *coldXatuEnd < *coldXatuStart || *coldXatuOut == "" {
		t.Fatal("invalid parameters")
	}
	if _, err := os.Stat(*coldXatuOut); !os.IsNotExist(err) {
		t.Fatal("fresh report directory required")
	}
	if err := os.MkdirAll(*coldXatuOut, 0755); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	status := "running"
	var reads, writes, deletes, blocks, entries int64
	defer func() {
		if t.Failed() {
			status = "failed"
		}
		report := map[string]any{"status": status, "start": *coldXatuStart, "end": *coldXatuEnd, "depth": *coldXatuDepth, "reads": reads, "writes": writes, "deletes": deletes, "blocks": blocks, "final_entries": entries, "elapsed_seconds": time.Since(started).Seconds(), "verify_at_commit": true, "command": os.Args}
		b, _ := json.MarshalIndent(report, "", "  ")
		if err := os.WriteFile(filepath.Join(*coldXatuOut, "result.json"), b, 0644); err != nil {
			t.Error(err)
		}
	}()
	tr, err := New(nil, &testStore{memorydb.New()}, &Config{ShardDepthBits: *coldXatuDepth, Backend: BackendPath, CuckooBuckets: 32, CuckooSlots: 4, ActivateArchivedKeyOnRead: true, VerifyAtCommit: true, VerifyBucketWorkers: 8, VerifyItemWorkers: 2})
	if err != nil {
		t.Fatal(err)
	}
	args := []string{*coldXatuAdapter, "--input-dir", *coldXatuRaw, "--reads-dir", *coldXatuReads, "--start-block", strconv.FormatUint(*coldXatuStart, 10), "--end-block", strconv.FormatUint(*coldXatuEnd, 10), "--chunk-size", "1000"}
	cmd := exec.Command(*coldXatuPython, args...)
	cmd.Stderr = os.Stderr
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	waited := false
	defer func() {
		pipe.Close()
		if !waited {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	r := bufio.NewReaderSize(pipe, 1<<20)
	header := make([]byte, 8)
	if _, err = io.ReadFull(r, header); err != nil || string(header) != "XATUOP01" {
		t.Fatalf("combined header=%q err=%v", header, err)
	}
	model := map[string][]byte{}
	check := func(key []byte) {
		want, present := model[string(key)]
		value, e := tr.Get(key)
		if !present {
			if e != ErrNotFound {
				t.Fatalf("missing key=%x got=%x err=%v", key, value, e)
			}
		} else if e != nil || !bytes.Equal(value, want) {
			t.Fatalf("key=%x got=%x want=%x err=%v", key, value, want, e)
		}
	}
	block := *coldXatuStart
	if err = tr.PruneNextShard(); err != nil {
		t.Fatal(err)
	}
	commit := func() {
		if _, err := tr.Commit(); err != nil {
			t.Fatal(err)
		}
		blocks++
	}
	frame := make([]byte, 93)
	for {
		_, err := io.ReadFull(r, frame)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		sourceBlock := binary.BigEndian.Uint64(frame[1:9])
		if sourceBlock < block || sourceBlock > *coldXatuEnd {
			t.Fatal("invalid source block", sourceBlock)
		}
		for block < sourceBlock {
			commit()
			block++
			if err := tr.PruneNextShard(); err != nil {
				t.Fatal(err)
			}
		}
		key := trieutils.BinaryTreeStorageSlotKey(common.BytesToAddress(frame[9:29]), frame[29:61])
		switch frame[0] {
		case 0:
			check(key)
			reads++
		case 1:
			value := crypto.Keccak256(frame[61:93])
			if err := tr.Put(key, value); err != nil {
				t.Fatal(err)
			}
			model[string(key)] = bytes.Clone(value)
			writes++
			tr.SetActivateArchivedKeyOnRead(false)
			check(key)
			tr.SetActivateArchivedKeyOnRead(true)
		case 2:
			if err := tr.Delete(key); err != nil {
				t.Fatal(err)
			}
			delete(model, string(key))
			deletes++
			tr.SetActivateArchivedKeyOnRead(false)
			check(key)
			tr.SetActivateArchivedKeyOnRead(true)
		default:
			t.Fatal("unknown operation", frame[0])
		}
	}
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	waited = true
	for block < *coldXatuEnd {
		commit()
		block++
		if err := tr.PruneNextShard(); err != nil {
			t.Fatal(err)
		}
	}
	commit()
	tr.SetActivateArchivedKeyOnRead(false)
	entries = int64(len(model))
	for k := range model {
		check([]byte(k))
	}
	seen := 0
	tr.ForEach(func(k, v []byte) bool {
		want, ok := model[string(k)]
		if !ok || !bytes.Equal(want, v) {
			t.Errorf("final iteration key=%x got=%x want=%x", k, v, want)
			return false
		}
		seen++
		return true
	})
	if int64(seen) != entries {
		t.Fatalf("final iteration=%d expected=%d", seen, entries)
	}
	status = "passed"
}
