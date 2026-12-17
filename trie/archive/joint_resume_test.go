package archive

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/internal/jointreplay"
	"io"
	"os"
	"path/filepath"
	"sort"
	"testing"
)

type resumeRecord struct {
	Run                      jointreplay.Run
	Engine                   string
	Next, Blocks, Ops, Depth uint64
	Root                     []byte
	Schedule                 []byte
	Version                  uint64
	Hot                      int64
	Entries                  uint64
	Digest, Accounts         string
}

func mustOK(t *testing.T, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}
func readState(t *testing.T, j *jointInput, engine string, depth uint64) *resumeRecord {
	dir := os.Getenv("JOINT_RESUME")
	p := &resumeRecord{Engine: engine, Depth: depth}
	if dir == "" {
		var err error
		p.Run, err = jointreplay.Open("traceStress", j.meta.First, *traceStressEndBlock, 0, nil)
		mustOK(t, err)
		return p
	}
	d, e := os.ReadFile(filepath.Join(dir, "checkpoint.json"))
	mustOK(t, e)
	p = new(resumeRecord)
	mustOK(t, json.Unmarshal(d, p))
	if p.Engine != engine || depth != p.Depth || p.Next != j.meta.First || len(p.Root) != 32 {
		t.Fatal("checkpoint configuration mismatch")
	}
	p.Run, e = jointreplay.Open("traceStress", j.meta.First, *traceStressEndBlock, p.Blocks, &p.Run)
	mustOK(t, e)
	f, e := os.Open(filepath.Join(dir, "accounts.bin"))
	mustOK(t, e)
	defer f.Close()
	h := sha256.New()
	r := bufio.NewReader(io.TeeReader(f, h))
	var key common.Address
	var val [41]byte
	for {
		_, e = io.ReadFull(r, key[:])
		if e == io.EOF {
			break
		}
		mustOK(t, e)
		_, e = io.ReadFull(r, val[:])
		mustOK(t, e)
		j.accounts[key] = val
	}
	if p.Accounts != fmt.Sprintf("%x", h.Sum(nil)) {
		t.Fatal("account state hash mismatch")
	}
	return p
}

type eachFn func(func([]byte, []byte) bool)

func logicalScan(t *testing.T, each eachFn) (uint64, string) {
	h := sha256.New()
	var n uint64
	var last []byte
	each(func(k, v []byte) bool {
		if len(k) != 32 || len(v) != 32 || bytes.Compare(k, last) <= 0 {
			t.Fatalf("bad key or value %x", k)
		}
		last = append(last[:0], k...)
		n++
		h.Write(k)
		h.Write(v)
		return true
	})
	return n, fmt.Sprintf("%x", h.Sum(nil))
}
func (p *resumeRecord) verify(t *testing.T, each eachFn) {
	if os.Getenv("JOINT_RESUME") == "" {
		return
	}
	if n, sum := logicalScan(t, each); n != p.Entries || sum != p.Digest {
		t.Fatalf("checkpoint differs %d %s expected %d %s", n, sum, p.Entries, p.Digest)
	}
	fmt.Printf("REOPENED next=%d entries=%d digest=%s\n", p.Next, p.Entries, p.Digest)
}
func (p *resumeRecord) save(t *testing.T, j *jointInput, dir string, root []byte, each eachFn) {
	p.Next = j.meta.Last + 1
	p.Blocks += j.seq
	p.Ops += j.total
	p.Root = bytes.Clone(root)
	p.Entries, p.Digest = logicalScan(t, each)
	keys := make([]common.Address, 0, len(j.accounts))
	for a := range j.accounts {
		keys = append(keys, a)
	}
	sort.Slice(keys, func(i, k int) bool { return bytes.Compare(keys[i][:], keys[k][:]) < 0 })
	f, e := os.OpenFile(filepath.Join(dir, "accounts.bin"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	mustOK(t, e)
	h := sha256.New()
	w := bufio.NewWriter(io.MultiWriter(f, h))
	for _, a := range keys {
		v := j.accounts[a]
		_, e = w.Write(a[:])
		mustOK(t, e)
		_, e = w.Write(v[:])
		mustOK(t, e)
	}
	mustOK(t, w.Flush())
	mustOK(t, f.Sync())
	mustOK(t, f.Close())
	p.Accounts = fmt.Sprintf("%x", h.Sum(nil))
	d, e := json.MarshalIndent(p, "", "  ")
	mustOK(t, e)
	dst := filepath.Join(dir, "checkpoint.json")
	mustOK(t, os.WriteFile(dst+".tmp", d, 0600))
	mustOK(t, os.Rename(dst+".tmp", dst))
}
func resumePaths(t *testing.T, dir string, names ...string) {
	from := os.Getenv("JOINT_RESUME")
	if from == "" {
		return
	}
	for _, name := range names {
		files, e := os.ReadDir(filepath.Join(from, name))
		mustOK(t, e)
		for _, f := range files {
			if !f.Type().IsRegular() {
				t.Fatal("invalid db file")
			}
			// Closed LevelDB SSTables are immutable. Never link WALs, manifests or lock files.
			if filepath.Ext(f.Name()) == ".ldb" {
				mustOK(t, os.Link(filepath.Join(from, name, f.Name()), filepath.Join(dir, name, f.Name())))
				continue
			}
			src, e := os.Open(filepath.Join(from, name, f.Name()))
			mustOK(t, e)
			dst, e := os.OpenFile(filepath.Join(dir, name, f.Name()), os.O_WRONLY|os.O_EXCL|os.O_CREATE, 0600)
			mustOK(t, e)
			_, e = io.Copy(dst, src)
			mustOK(t, e)
			mustOK(t, src.Close())
			mustOK(t, dst.Close())
		}
	}
}
