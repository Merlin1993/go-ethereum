package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"math"
	"runtime"
	"testing"
	"unsafe"

	"github.com/ethereum/go-ethereum/common"
)

func TestLifecycle(t *testing.T) {
	m := model{depth: 1, domains: make([]map[common.Hash]leaf, 2), cold: make(map[common.Hash]struct{}), sampleEvery: 1}
	w := window{Histogram: make(map[uint32]uint64)}
	var a, b, c, d common.Hash
	b[0] = 128
	c[0] = 129
	d[0] = 130
	apply := func(k common.Hash, ops ...int) {
		for _, op := range ops {
			if err := m.apply(&w, k, op); err != nil {
				t.Fatal(err)
			}
		}
	}
	m.prune(&w) // block 0, domain 0
	apply(a, read, write, read, read, write, read)
	apply(b, write, read)
	apply(c, write, read, del, del)
	apply(d, write)
	m.prune(&w)
	m.prune(&w)
	apply(b, read) // Does not extend the epoch.
	m.prune(&w)    // block 3, domain 1
	if w.Histogram[2] != 1 || w.Histogram[0] != 1 || m.active != 1 {
		t.Fatal(w)
	}
	apply(b, read) // cold read, count zero
	apply(d, del)
	m.prune(&w)
	if w.Histogram[1] != 1 {
		t.Fatal(w)
	}
	apply(a, write)
	for range 3 {
		m.prune(&w)
	}
	if w.Histogram[0] != 2 || m.active != 1 || len(m.cold) != 1 || w.Sampled != w.Exact || w.Exact != (counts{{6, 1, 1}, {1, 1, 4}, {1, 1, 1}}) {
		t.Fatal(w)
	}
	m.domains[0][a] = leaf{reads: math.MaxUint32}
	if m.apply(&w, a, read) == nil {
		t.Fatal("overflow was ignored")
	}
}

func TestFrames(t *testing.T) {
	var input, output bytes.Buffer
	frame := func(height uint32, ops ...byte) {
		put := func(v any) {
			if err := binary.Write(&input, binary.BigEndian, v); err != nil {
				t.Fatal(err)
			}
		}
		input.WriteString("LOWDXA01")
		put(height)
		put(height)
		put(height)
		put(uint32(len(ops)))
		for i, op := range ops {
			var f [97]byte
			f[3], f[4] = byte(i), op
			input.Write(f[:])
		}
		input.WriteString("LOWDEND1")
		put(uint64(len(ops)))
	}
	frame(0, 1, 2, 3, 0, 5)
	frame(1, 4, 6, 4)
	frame(2)
	raw := input.Bytes()
	if err := replay(bytes.NewReader(raw), &output, 1, 3); err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(&output)
	var a, b, c window
	for _, w := range []*window{&a, &b, &c} {
		if err := dec.Decode(w); err != nil {
			t.Fatal(err)
		}
	}
	if a.Exact[write] != [3]uint64{2, 0, 2} || b.Exact[read] != [3]uint64{1, 0, 1} || b.Sampled[del][hot] != 1 || c.Hot != 1 {
		t.Fatal(a, b, c)
	}
	for _, bad := range [][]byte{nil, raw[:len(raw)-1], raw[1:]} {
		if replay(bytes.NewReader(bad), &output, 1, 3) == nil {
			t.Fatal("invalid input accepted")
		}
	}
}

// Compare retained heaps with identical per-domain keys, differing only
// in the map value. Re-run with -count=3 on the target Go toolchain.
func retained[V any](n int) int64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	domains := make([]map[common.Hash]V, 1<<13)
	for i := 0; i < n; i++ {
		var key common.Hash
		binary.BigEndian.PutUint64(key[:], uint64(i)*0x9e3779b97f4a7c15)
		id := binary.BigEndian.Uint32(key[:]) >> 19
		if domains[id] == nil {
			domains[id] = make(map[common.Hash]V)
		}
		var v V
		domains[id][key] = v
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(domains)
	return int64(after.HeapAlloc) - int64(before.HeapAlloc)
}

func TestCounterMemory(t *testing.T) {
	if !testing.Verbose() || testing.Short() {
		t.Skip("run explicitly with -v")
	}
	const n = 1 << 20
	baseline := retained[byte](n)
	measured := retained[leaf](n)
	t.Logf("%s %s/%s n=%d leaf=%d baseline=%d counted=%d extra=%.3f B/key", runtime.Version(), runtime.GOOS, runtime.GOARCH, n, unsafe.Sizeof(leaf{}), baseline, measured, float64(measured-baseline)/n)
}
