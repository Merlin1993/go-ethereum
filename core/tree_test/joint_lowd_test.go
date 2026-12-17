package tree

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethdb/memorydb"
	"github.com/ethereum/go-ethereum/trie"
	arc "github.com/ethereum/go-ethereum/trie/archive"
	am "github.com/ethereum/go-ethereum/trie/archive/mpt"
	"github.com/ethereum/go-ethereum/trie/utils"
	"github.com/ethereum/go-ethereum/triedb"
	"io"
	"os"
	"testing"
	"time"
)

var jointPath = flag.String("jointPath", "", "bounded six-table binary without suffix")
var jointD = flag.Int("jointD", 4, "logical depth")
var jointOut = flag.String("jointOut", "", "fresh report file")

func TestXatuJointLowD(t *testing.T) {
	if *jointPath == "" {
		t.Skip("explicit input required")
	}
	start := time.Now()
	d := *jointD
	if d < 1 || d > 12 {
		t.Fatal("depth")
	}
	var height, index uint32
	must := func(e error) {
		if e != nil {
			t.Fatalf("block %d op %d: %v", height, index, e)
		}
	}
	var meta struct {
		First, Last uint32
		Sha256      string
		Counts      map[string]int64
	}
	m, e := os.ReadFile(*jointPath + ".json")
	must(e)
	must(json.Unmarshal(m, &meta))
	file, e := os.Open(*jointPath + ".bin")
	must(e)
	defer file.Close()
	hash := sha256.New()
	rd := bufio.NewReaderSize(io.TeeReader(file, hash), 1<<20)
	take := func(buf []byte) { _, e := io.ReadFull(rd, buf); must(e) }
	be := binary.BigEndian
	hdr := make([]byte, 16)
	take(hdr)
	if string(hdr[:8]) != "LOWDXA01" || be.Uint32(hdr[8:]) != meta.First || be.Uint32(hdr[12:]) != meta.Last || meta.Last < meta.First {
		t.Fatal("header")
	}
	cfg := &am.Config{ShardDepthBits: d, Backend: am.BackendPath, BucketCapacity: 100, CuckooBuckets: 32, CuckooSlots: 4, ActivateArchivedKeyOnRead: true, VerifyAtCommit: true, VerifyBucketWorkers: 8, VerifyItemWorkers: 2}
	amt, e := am.New(nil, &e3Store{memorydb.New()}, cfg)
	must(e)
	db := triedb.NewDatabase(rawdb.NewMemoryDatabase(), nil)
	defer db.Close()
	base := trie.NewEmpty(db)
	model := map[common.Hash]common.Hash{}
	accounts := map[common.Address][41]byte{}
	touched := map[common.Hash]bool{}
	stats := map[string]int64{}
	var root []byte
	var tx uint32
	verify := func(k common.Hash) {
		v, ok := model[k]
		mv, me := base.Get(k[:])
		must(me)
		av, ae := amt.Get(k[:])
		if (!ok && (len(mv) != 0 || ae != am.ErrNotFound || len(av) != 0)) || (ok && (ae != nil || !bytes.Equal(mv, v[:]) || !bytes.Equal(av, v[:]))) {
			t.Fatalf("block %d tx %d idx %d key %x present %t model=%x mpt=%x amt=%x err=%v", height, tx, index, k, ok, v, mv, av, ae)
		}
	}
	arc.ResetCommitDiagnostics()
	b0, _, _, _ := arc.MPTRedemptionProofStats()
	v0, _ := arc.MPTRedemptionVerifyStats()
	frame := make([]byte, 97)
	for height = meta.First; height <= meta.Last; height++ {
		take(hdr[:8])
		if be.Uint32(hdr) != height {
			t.Fatalf("missing block %d", height)
		}
		n := be.Uint32(hdr[4:])
		if n == 0 {
			stats["empty"]++
		}
		must(amt.PruneNextShard())
		stats["blocks"]++
		var prev [58]byte
		for index = 0; index < n; index++ {
			take(frame)
			tx = be.Uint32(frame)
			op := frame[4]
			if op > 6 {
				t.Fatal("unknown op")
			}
			addr := common.BytesToAddress(frame[5:25])
			slot := frame[25:57]
			data := frame[57:]
			var id [58]byte
			copy(id[:4], frame[:4])
			if op != 0 && op != 4 {
				id[4] = 1
			}
			if op >= 4 {
				id[5] = 1
			}
			copy(id[6:], frame[5:57])
			if index > 0 && bytes.Compare(prev[:], id[:]) >= 0 {
				t.Fatalf("bad order block %d op %d", height, index)
			}
			prev = id
			var key common.Hash
			if op < 4 {
				key = common.BytesToHash(utils.BinaryTreeBasicDataKey(addr))
			} else {
				key = common.BytesToHash(utils.BinaryTreeStorageSlotKey(addr, slot))
			}
			if was, ok := touched[key]; ok && was != (op < 4) {
				t.Fatal("cross-type key collision")
			}
			touched[key] = op < 4
			stats["ops"]++
			if op == 0 || op == 4 {
				tag := "account"
				if op == 4 {
					tag = "slot"
				}
				stats[tag+"_read"]++
				if _, ok := model[key]; ok {
					stats[tag+"_present_reads"]++
				}
				before, _, _, _ := arc.MPTRedemptionProofStats()
				verify(key)
				after, _, _, _ := arc.MPTRedemptionProofStats()
				stats[tag+"_revivals"] += after - before
				continue
			}
			if op == 6 {
				if _, ok := model[key]; ok {
					stats["delete_existing"]++
				}
				must(base.Delete(key[:]))
				must(amt.Delete(key[:]))
				delete(model, key)
				stats["slot_delete"]++
			} else {
				var v common.Hash
				if op == 5 {
					v = crypto.Keccak256Hash(data[:32])
					stats["slot_write"]++
				} else {
					acc := accounts[addr]
					acc[0] |= op
					if op&1 != 0 {
						copy(acc[1:33], data[:32])
					}
					if op&2 != 0 {
						copy(acc[33:], data[32:40])
					}
					accounts[addr] = acc
					v = crypto.Keccak256Hash(acc[:])
					stats["account_write"]++
					stats[fmt.Sprintf("account_mask_%d", op)]++
				}
				must(base.Update(key[:], v[:]))
				must(amt.Put(key[:], v[:]))
				model[key] = v
			}
			amt.SetActivateArchivedKeyOnRead(false)
			verify(key)
			amt.SetActivateArchivedKeyOnRead(true)
		}
		pending, _ := amt.PendingProofStats()
		misses := amt.PendingNonmemberProbes()
		if misses > 0 && pending == 0 {
			t.Fatal("uncovered negative probes", height)
		}
		stats["nonmember_probes"] += misses
		if misses > 0 {
			stats["blocks_with_nonmember_probes"]++
		}
		stats["pending_total"] += pending
		vbefore, _ := arc.MPTRedemptionVerifyStats()
		root, e = amt.Commit()
		must(e)
		vafter, _ := arc.MPTRedemptionVerifyStats()
		if vafter-vbefore != pending {
			t.Fatal("audit count mismatch", height)
		}
		_ = base.Hash()
		if stats["blocks"]%250 == 0 {
			fmt.Printf("block=%d operations=%d entries=%d pending_total=%d\n", height, stats["ops"], len(model), stats["pending_total"])
		}
	}
	take(hdr)
	if string(hdr[:8]) != "LOWDEND1" || be.Uint64(hdr[8:]) != uint64(stats["ops"]) {
		t.Fatal("tail")
	}
	if _, e := rd.ReadByte(); e != io.EOF || fmt.Sprintf("%x", hash.Sum(nil)) != meta.Sha256 {
		t.Fatal("file integrity")
	}
	for k, v := range meta.Counts {
		if stats[k] != v {
			t.Fatalf("counter %s %d vs %d", k, stats[k], v)
		}
	}
	stats["full_rotations"] = stats["blocks"] >> d
	stats["archived"] = arc.LastCommitDiagnostics().MPTPruneExtracted
	stats["live_buckets"] = arc.LastCommitDiagnostics().MPTLiveBuckets
	stats["cold_writes"], stats["cold_deletes"], _ = amt.ColdMutationStats()
	rev, _, _, _ := arc.MPTRedemptionProofStats()
	aud, _ := arc.MPTRedemptionVerifyStats()
	stats["revivals"] = rev - b0
	stats["audits"] = aud - v0
	if stats["revivals"] != stats["account_revivals"]+stats["slot_revivals"] || stats["audits"] != stats["pending_total"] {
		t.Fatal("coverage mismatch")
	}
	if stats["archived"] == 0 || stats["revivals"] == 0 || stats["audits"] == 0 {
		t.Fatal("no archive exercise")
	}
	must(amt.FlushDurable())
	amt.SetActivateArchivedKeyOnRead(false)
	for k := range touched {
		verify(k)
	}
	stats["checked_final_keys"] = int64(len(touched))
	stats["final_entries"] = int64(len(model))
	stats["final_accounts"] = int64(len(accounts))
	stats["final_slots"] = stats["final_entries"] - stats["final_accounts"]
	stats["duplicate_archive_hits"] = arc.MPTDuplicateArchivedKeys()
	if stats["duplicate_archive_hits"] != 0 {
		t.Fatal("duplicate copies encountered")
	}
	it, e := base.NodeIterator(nil)
	must(e)
	nt := trie.NewIterator(it)
	ah, mh := sha256.New(), sha256.New()
	amt.ForEach(func(k, v []byte) bool {
		if !nt.Next() || !bytes.Equal(k, nt.Key) || !bytes.Equal(v, nt.Value) {
			t.Fatalf("terminal scan mismatch at %x", k)
		}
		x, ok := model[common.BytesToHash(k)]
		if !ok || !bytes.Equal(x[:], v) {
			t.Fatal("extra key or bad value")
		}
		ah.Write(k)
		ah.Write(v)
		mh.Write(nt.Key)
		mh.Write(nt.Value)
		stats["scanned"]++
		return true
	})
	if nt.Next() || stats["scanned"] != int64(len(model)) {
		t.Fatal("terminal count mismatch")
	}
	must(nt.Err)
	report := map[string]any{"status": "PASS", "d": d, "first": meta.First, "last": meta.Last, "input_sha256": meta.Sha256, "counts": stats, "mismatches": 0,
		"amt_root": fmt.Sprintf("%x", root), "mpt_root": base.Hash().Hex(), "amt_logical_sha256": fmt.Sprintf("%x", ah.Sum(nil)), "mpt_logical_sha256": fmt.Sprintf("%x", mh.Sum(nil)),
		"elapsed_s": time.Since(start).Seconds(), "verify_at_commit": true, "empty_start": true, "argv": os.Args}
	encoded, e := json.MarshalIndent(report, "", "  ")
	must(e)
	out, e := os.OpenFile(*jointOut, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	must(e)
	_, e = out.Write(encoded)
	must(e)
	must(out.Close())
	fmt.Printf("D=%d ops=%d archived=%d revivals=%d final_entries=%d\n", d, stats["ops"], stats["archived"], rev-b0, len(model))
}
