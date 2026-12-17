// Command amtaccess replays the key lifecycle of a genesis-starting AMT
// joint trace. It never opens a state database or computes commitments.
package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/trie/utils"
)

type leaf struct {
	reads uint32
	epoch byte
}

const (
	read = iota
	write
	del
)
const (
	hot = iota
	archived
	missing
)

type counts [3][3]uint64 // Read, Write, Delete x Hot, Archived, Missing
type window struct {
	First, Last          uint32
	InputSHA256          string
	Exact, Sampled       counts
	Histogram            map[uint32]uint64
	Hot, Cold, HeapBytes uint64
	HotBeforeLastOps     uint64 // MPT publishes Live_Hot_Leaves before applying LeafDelta.
}

type model struct {
	depth                           uint
	domains                         []map[common.Hash]leaf
	cold                            map[common.Hash]struct{}
	cursor                          uint32
	base                            byte
	active, operations, sampleEvery uint64
}

// As in PruneNextShard, prune before the block, even for empty blocks.
func (m *model) prune(w *window) {
	domain := m.domains[m.cursor]
	for k, v := range domain {
		if v.epoch == m.base {
			w.Histogram[v.reads]++
			delete(domain, k)
			m.active--
			m.cold[k] = struct{}{}
		}
	}
	m.cursor++
	if int(m.cursor) == len(m.domains) {
		m.cursor = 0
		m.base ^= 1
	}
}

func (m *model) apply(w *window, k common.Hash, kind int) error {
	d := binary.BigEndian.Uint32(k[:]) >> (32 - m.depth)
	domain := m.domains[d]
	v, found := domain[k]
	source := hot
	if !found {
		if _, ok := m.cold[k]; ok {
			source = archived
			delete(m.cold, k) // All three operations consume the cold entry.
		} else {
			source = missing
		}
	}
	w.Exact[kind][source]++
	if m.sampleEvery > 0 && m.operations%m.sampleEvery == 0 {
		w.Sampled[kind][source]++
	}
	m.operations++
	switch kind {
	case del:
		if found {
			delete(domain, k)
			m.active--
		}
		return nil
	case read:
		if source == missing {
			return nil
		}
		if found {
			if v.reads == ^uint32(0) {
				return fmt.Errorf("read counter overflow at operation %d", m.operations)
			}
			v.reads++
			domain[k] = v // An ordinary read does not refresh the epoch.
			return nil
		}
	}
	// Writes (including same-value writes) and read promotions start at zero.
	// Mirror mpt.Trie.epochForKeyLocked after advancing the prune cursor.
	if domain == nil {
		domain = make(map[common.Hash]leaf)
		m.domains[d] = domain
	}
	if !found {
		m.active++
	}
	epoch := m.base
	if d >= m.cursor {
		epoch ^= 1
	}
	domain[k] = leaf{epoch: epoch}
	return nil
}

func (m *model) block(w *window, data []byte) error {
	m.prune(w)
	w.HotBeforeLastOps = m.active
	for len(data) > 0 {
		f := data[:97]
		data = data[97:]
		op := f[4]
		if op > 6 {
			return fmt.Errorf("unknown joint opcode %d", op)
		}
		a := common.Address(f[5:25])
		var key common.Hash
		if op < 4 {
			key = common.Hash(utils.BinaryTreeBasicDataKey(a))
		} else {
			key = common.Hash(utils.BinaryTreeStorageSlotKey(a, f[25:57]))
		}
		kind := write
		switch op {
		case 0, 4:
			kind = read
		case 6:
			kind = del
		}
		if err := m.apply(w, key, kind); err != nil {
			return err
		}
	}
	return nil
}

// Each input frame is one independently verified LOWDXA01 window. Retain
// the cursor, keys and sampling phase across all frame boundaries.
func replay(input io.Reader, output io.Writer, depth uint, every uint64) error {
	if depth < 1 || depth > 24 {
		return errors.New("expected domain depth 1..24")
	}
	m := model{depth: depth, domains: make([]map[common.Hash]leaf, 1<<depth), cold: make(map[common.Hash]struct{}), sampleEvery: every}
	in := bufio.NewReaderSize(input, 1<<20)
	out := json.NewEncoder(output)
	var next uint64
	var header [16]byte
	var buf []byte
	be := binary.BigEndian
	for {
		_, err := io.ReadFull(in, header[:])
		if err == io.EOF && next != 0 {
			return nil
		}
		if err != nil {
			return fmt.Errorf("frame at block %d: %w", next, err)
		}
		w := window{First: be.Uint32(header[8:]), Last: be.Uint32(header[12:]), Histogram: make(map[uint32]uint64)}
		if string(header[:8]) != "LOWDXA01" || uint64(w.First) != next || w.First > w.Last {
			return fmt.Errorf("invalid header at block %d", next)
		}
		digest := sha256.New()
		body := io.TeeReader(in, digest)
		start := m.operations
		for ; next <= uint64(w.Last); next++ {
			if _, err = io.ReadFull(body, header[:8]); err != nil {
				return err
			}
			n := be.Uint32(header[4:])
			if uint64(be.Uint32(header[:])) != next || n > 16000000 {
				return fmt.Errorf("invalid block at %d", next)
			}
			size := int(n) * 97
			if cap(buf) < size {
				buf = make([]byte, size)
			}
			if _, err = io.ReadFull(body, buf[:size]); err != nil {
				return err
			}
			if err = m.block(&w, buf[:size]); err != nil {
				return err
			}
		}
		if _, err = io.ReadFull(in, header[:]); err != nil {
			return err
		}
		if string(header[:8]) != "LOWDEND1" || be.Uint64(header[8:]) != m.operations-start {
			return fmt.Errorf("invalid trailer at %d", w.Last)
		}
		w.InputSHA256 = fmt.Sprintf("%x", digest.Sum(nil))
		w.Hot, w.Cold = m.active, uint64(len(m.cold))
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		w.HeapBytes = stats.HeapAlloc
		if err = out.Encode(w); err != nil {
			return err
		}
	}
}

func main() {
	depth := flag.Uint("depth", 19, "AMT shard depth in bits")
	every := flag.Uint64("sample-every", 1000, "reproduce every Nth classification starting with operation zero, 0 disables")
	flag.Parse()
	if err := replay(os.Stdin, os.Stdout, *depth, *every); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
