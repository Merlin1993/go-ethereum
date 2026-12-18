package jointreplay

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/ethereum/go-ethereum/common"
)

func address(n int) (a common.Address) {
	binary.BigEndian.PutUint64(a[12:], uint64(n))
	return
}

func openTable(t testing.TB, work, prior, hash string) *Accounts {
	t.Helper()
	a, err := OpenAccounts(work, prior, hash)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := a.Close(); err != nil {
			t.Error(err)
		}
	})
	return a
}

// Compare serialized checkpoints byte for byte with a na?ve in-memory replay.
// Include known-zero writes, updates straddling flushes, gaps and a short last page.
func TestAccountReplay(t *testing.T) {
	type record [41]byte
	ref := make(map[common.Address]record)
	var prior, hash string
	rng := rand.New(rand.NewSource(71853))
	for segment := 0; segment < 3; segment++ {
		dir := t.TempDir()
		a := openTable(t, dir, prior, hash)
		update := func(i int, op byte, fields [40]byte) {
			addr := address(i)
			want := ref[addr]
			want[0] |= op
			if op&1 != 0 {
				copy(want[1:33], fields[:32])
			}
			if op&2 != 0 {
				copy(want[33:], fields[32:])
			}
			ref[addr] = want
			got, err := a.Update(addr, op, fields[:])
			if err != nil || got != want {
				t.Fatalf("segment %d key %d: %x vs %x: %v", segment, i, got, want, err)
			}
		}
		if segment == 0 {
			for i := 1; i <= batchAccounts+9; i++ {
				update(i*2, 1, [40]byte{byte(i), 9})
			}
			if len(a.pending) != 9 {
				t.Fatal("batch did not spill")
			}
			update(2, 2, [40]byte{})
		} else {
			for _, i := range []int{0, 1, 2, 254, 256, 257, 258, 260, 2 * (batchAccounts + 9), 2 * (batchAccounts + 10)} {
				update(i, 2, [40]byte{39: 44})
			}
			for j := 0; j < 65000; j++ {
				var fields [40]byte
				rng.Read(fields[:])
				update(rng.Intn(50000), byte(1+rng.Intn(3)), fields)
			}
		}
		var want bytes.Buffer
		for i := 0; i < 50000; i++ {
			key := address(i)
			if val, ok := ref[key]; ok {
				want.Write(key[:])
				want.Write(val[:])
			}
		}
		sum, err := a.Save(dir)
		if err != nil || sum != fmt.Sprintf("%x", sha256.Sum256(want.Bytes())) {
			t.Fatalf("checkpoint digest: %s %v", sum, err)
		}
		got, err := os.ReadFile(filepath.Join(dir, "accounts.bin"))
		if err != nil || !bytes.Equal(got, want.Bytes()) {
			t.Fatal("account checkpoint bytes differ", err)
		}
		if _, err = a.Save(dir); err == nil {
			t.Fatal("overwrote checkpoint")
		}
		prior, hash = dir, sum
	}
}

func TestAccountCheckpointValidation(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "accounts.bin")
	bad := make([]byte, 2*recordSize)
	bad[20] = 1
	bad[recordSize+20] = 1
	for _, data := range [][]byte{bad[:60], bad, slices.Clone(bad[:recordSize])} {
		if err := os.WriteFile(file, data, 0600); err != nil {
			t.Fatal(err)
		}
		sum := fmt.Sprintf("%x", sha256.Sum256(data))
		if len(data) == recordSize {
			sum = "wrong"
		}
		if a, err := OpenAccounts(t.TempDir(), dir, sum); err == nil {
			a.Close()
			t.Fatal("invalid checkpoint accepted")
		}
	}
	empty := t.TempDir()
	a := openTable(t, empty, "", "")
	if _, err := a.Update(address(1), 0, make([]byte, 40)); err == nil {
		t.Fatal("bad mask")
	}
	if _, err := a.Update(address(1), 1, make([]byte, 39)); err == nil {
		t.Fatal("truncated write")
	}
	sum, err := a.Save(empty)
	if err != nil || sum != fmt.Sprintf("%x", sha256.Sum256(nil)) {
		t.Fatal("empty snapshot", err)
	}
	next := t.TempDir()
	b := openTable(t, next, empty, sum)
	if _, err = b.Update(address(6), 3, make([]byte, 40)); err != nil {
		t.Fatal(err)
	}
	sum, err = b.Save(next)
	if err != nil {
		t.Fatal(err)
	}
	work := t.TempDir()
	c := openTable(t, work, next, sum)
	if err := os.Truncate(filepath.Join(next, "accounts.bin"), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Update(address(6), 2, make([]byte, 40)); err == nil {
		t.Fatal("lost base treated as absent")
	}
	if _, err := c.Update(address(6), 3, make([]byte, 40)); err != nil {
		t.Fatal("full write read from base", err)
	}
	if _, err := c.Save(work); err == nil {
		t.Fatal("truncated base checkpoint accepted")
	}
}

func BenchmarkPartialWrite(b *testing.B) {
	// Distinct partial writes into a 1M-row base. OS page cache is warm.
	const rows = 1 << 20
	base := b.TempDir()
	data := make([]byte, rows*recordSize)
	for i := 0; i < rows; i++ {
		k := address(i)
		copy(data[i*recordSize:], k[:])
		data[i*recordSize+20] = 1
	}
	if err := os.WriteFile(filepath.Join(base, "accounts.bin"), data, 0600); err != nil {
		b.Fatal(err)
	}
	sum := fmt.Sprintf("%x", sha256.Sum256(data))
	var fields [40]byte
	b.Run("Disk", func(b *testing.B) {
		a := openTable(b, b.TempDir(), base, sum)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := a.Update(address(i*65537%rows), 2, fields[:]); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
	})
	b.Run("Map", func(b *testing.B) {
		m := make(map[common.Address][41]byte, rows)
		for i := 0; i < rows; i++ {
			m[address(i)] = [41]byte{1}
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			k := address(i * 65537 % rows)
			v := m[k]
			v[0] |= 2
			copy(v[33:], fields[32:])
			m[k] = v
		}
		b.StopTimer()
	})
}
