package tree

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/internal/jointreplay"
	"github.com/ethereum/go-ethereum/trie/utils"
	"hash"
	"io"
	"os"
	"testing"
)

type jointInput struct {
	f             *os.File
	r             *bufio.Reader
	whole, window hash.Hash
	seq           uint64
	total         uint64
	meta          struct {
		First, Last uint64
		Sha256      string
		Counts      map[string]uint64
	}
	accounts *jointreplay.ReplayAccounts
}

func openJoint(t *testing.T, name string, start, end uint64) *jointInput {
	j := &jointInput{whole: sha256.New(), window: sha256.New()}
	b, e := os.ReadFile(name + ".json")
	if e != nil {
		t.Fatal(e)
	}
	if e = json.Unmarshal(b, &j.meta); e != nil {
		t.Fatal(e)
	}
	if start != j.meta.First || end != j.meta.Last || start > end || j.meta.Counts["blocks"] != end-start+1 || len(j.meta.Sha256) != 64 {
		t.Fatal("joint bounds or hash", start, end)
	}
	j.f, e = os.Open(name + ".bin")
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { j.f.Close() })
	j.r = bufio.NewReaderSize(io.TeeReader(j.f, j.whole), 1<<20)
	var hdr [16]byte
	if _, e = io.ReadFull(j.r, hdr[:]); e != nil || string(hdr[:8]) != "LOWDXA01" || uint64(binary.BigEndian.Uint32(hdr[8:])) != start || uint64(binary.BigEndian.Uint32(hdr[12:])) != end {
		t.Fatal("joint header", e)
	}
	return j
}
func (j *jointInput) next(t *testing.T) (uint64, []traceCompareOp, bool, error) {
	be := binary.BigEndian
	var h [8]byte
	if _, e := io.ReadFull(j.r, h[:]); e != nil {
		t.Fatal("block header", e)
	}
	b, n := uint64(be.Uint32(h[:4])), uint64(be.Uint32(h[4:]))
	if b != j.meta.First+j.seq || b > j.meta.Last || n > j.meta.Counts["ops"]-j.total || n > 16000000 {
		t.Fatal("block discontinuity or size", b, n)
	}
	if err := j.accounts.BeginBlock(b); err != nil {
		return b, nil, false, err
	}
	j.seq++
	j.total += n
	j.window.Write(h[:])
	data := make([]byte, n*97)
	if _, e := io.ReadFull(j.r, data); e != nil {
		t.Fatal("truncated", b, e)
	}
	j.window.Write(data)
	ops := make([]traceCompareOp, n)
	var prev [58]byte
	for i := range ops {
		f := data[97*i : 97*i+97]
		op := f[4]
		a := common.BytesToAddress(f[5:25])
		slot, v := f[25:57], f[57:]
		var id [58]byte
		copy(id[:4], f[:4])
		copy(id[6:], f[5:57])
		if op != 0 && op != 4 {
			id[4] = 1
		}
		if op >= 4 {
			id[5] = 1
		}
		if op > 6 || (i > 0 && bytes.Compare(prev[:], id[:]) >= 0) {
			t.Fatal("invalid record or order", b, i)
		}
		prev = id
		x := &ops[i]
		x.block = b
		if op < 4 {
			x.key = utils.BinaryTreeBasicDataKey(a)
		} else {
			x.key = utils.BinaryTreeStorageSlotKey(a, slot)
		}
		switch op {
		case 0, 4:
			x.kind = traceCompareGet
			x.operation = "read"
		case 6:
			x.kind = traceCompareDelete
			x.operation = "delete"
		default:
			x.kind = traceComparePut
			x.operation = "write"
			if op == 5 {
				x.value = crypto.Keccak256(v[:32])
			} else {
				acc, err := j.accounts.Update(uint32(b), be.Uint32(f[:4]), a, op, v)
				if err != nil {
					return b, nil, false, fmt.Errorf("block %d account %x: %w", b, a, err)
				}
				x.value = crypto.Keccak256(acc[:])
			}
		}
	}
	if err := j.accounts.EndBlock(b); err != nil {
		return b, nil, false, err
	}
	if b == j.meta.Last {
		var tail [16]byte
		if _, e := io.ReadFull(j.r, tail[:]); e != nil || string(tail[:8]) != "LOWDEND1" || be.Uint64(tail[8:]) != j.total || j.total != j.meta.Counts["ops"] {
			t.Fatal("invalid tail", e)
		}
		if _, e := j.r.ReadByte(); e != io.EOF || fmt.Sprintf("%x", j.whole.Sum(nil)) != j.meta.Sha256 {
			t.Fatal("invalid EOF or SHA-256", e)
		}
	}
	return b, ops, b == j.meta.Last, nil
}
func (j *jointInput) digest() string {
	v := fmt.Sprintf("%x", j.window.Sum(nil))
	j.window.Reset()
	return v
}

func TestXatuCompactHeights(t *testing.T) {
	run := jointreplay.Run{First: 0, Last: 9999999}
	count := 0
	for h := uint64(0); h < 10000000; h++ {
		if run.Compact(h) {
			count++
			if h != 9999999 && h != uint64(count*524288-1) {
				t.Fatal(h)
			}
		}
	}
	if count != 20 {
		t.Fatal(count)
	}
}
