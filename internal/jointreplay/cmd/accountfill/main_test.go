package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/internal/jointreplay"
)

func TestSeededCompletion(t *testing.T) {
	dir := t.TempDir()
	write := func(name string, data []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	const start = 18893173
	seedID := strings.Repeat("a", 64)
	hdr := fmt.Sprintf(`[{"first":%d,"last":%d,"framed_input_sha256":"%s","counts":{"blocks":1,"ops":12,"account_write":12,"account_mask_1":9,"account_mask_2":2,"account_mask_3":1}}]`, start, start, strings.Repeat("b", 64))
	manifest := write("manifest.json", []byte(hdr))
	// The first account has a known zero nonce. The second has no known data.
	seed := make([]byte, 61)
	seed[19], seed[20] = 1, 2
	seedFile := write("accounts.bin", seed)
	seedDigest := fmt.Sprintf("%x", sha256.Sum256(seed))
	var stream bytes.Buffer
	var records [][69]byte
	var expected [][41]byte
	add := func(tx uint32, id, mask, bal, nonce, known, wantBal, wantNonce byte) {
		var b [69]byte
		binary.BigEndian.PutUint32(b[:4], start)
		binary.BigEndian.PutUint32(b[4:8], tx)
		b[8], b[28], b[60], b[68] = mask, id, bal, nonce
		stream.Write(b[:])
		records = append(records, b)
		expected = append(expected, [41]byte{0: known, 32: wantBal, 40: wantNonce})
	}
	add(0, 1, 1, 7, 0, 3, 7, 0)
	add(1, 2, 1, 7, 0, 1, 7, 0)
	add(2, 1, 2, 0, 8, 3, 7, 8)
	add(3, 2, 3, 10, 4, 3, 10, 4)
	add(4, 2, 2, 0, 0, 3, 10, 0)
	for i := 5; i < 12; i++ {
		add(uint32(i), 1, 1, byte(i), 0, 3, byte(i), 8)
	}
	var tail [69]byte
	binary.BigEndian.PutUint32(tail[:4], start)
	stream.Write(tail[:])
	out := filepath.Join(dir, "supplement")
	if err := run(manifest, out, seedFile, seedDigest, seedID, bytes.NewReader(stream.Bytes())); err != nil {
		t.Fatal(err)
	}
	t.Setenv("JOINT_MANIFEST", manifest)
	t.Setenv("JOINT_SEED_SHA256", seedID)
	t.Setenv("JOINT_COMPLETIONS", filepath.Join(out, "index.json"))
	t.Setenv("JOINT_RUN_LAST", "")
	open := func() (jointreplay.Run, error) {
		return jointreplay.Open("traceStress", jointreplay.CompactRLP, start, start, 0, nil)
	}
	r, err := open()
	if err != nil {
		t.Fatal(err)
	}
	consume := func(wrongTx bool) error {
		d := t.TempDir()
		a, err := r.OpenReplayAccounts(d, "", "", start, start)
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close()
		if _, err = a.Save(d); err == nil {
			t.Fatal("premature checkpoint accepted")
		}
		if err = a.BeginBlock(start); err != nil {
			t.Fatal(err)
		}
		for i, b := range records {
			tx := binary.BigEndian.Uint32(b[4:8])
			if wrongTx {
				tx++
			}
			got, err := a.Update(start, tx, common.Address(b[9:29]), b[8], b[29:])
			if err != nil || got != expected[i] {
				t.Fatalf("row %d: %x want %x: %v", i, got, expected[i], err)
			}
		}
		if err = a.EndBlock(start); err != nil {
			return err
		}
		if id, e := a.Save(d); e != nil || id != "" {
			t.Fatal(id, e)
		}
		if entries, e := os.ReadDir(d); e != nil || len(entries) != 0 {
			t.Fatal("replay materialized account state")
		}
		return nil
	}
	if err := consume(false); err != nil {
		t.Fatal(err)
	}
	if err := consume(true); err == nil {
		t.Fatal("tx misalignment accepted")
	}
	t.Setenv("JOINT_SEED_SHA256", strings.Repeat("c", 64))
	if _, err := open(); err == nil {
		t.Fatal("wrong seed accepted")
	}
	t.Setenv("JOINT_SEED_SHA256", seedID)
	t.Setenv("JOINT_MANIFEST", "")
	if _, err := open(); err == nil {
		t.Fatal("unbound supplement accepted")
	}
	dup := append([]byte{}, stream.Bytes()...)
	copy(dup[69:138], dup[:69])
	for name, tc := range map[string]struct {
		data           []byte
		seed, hash, id string
	}{
		"unseeded":   {stream.Bytes(), "", "", ""},
		"wrong-seed": {stream.Bytes(), seedFile, seedID, seedID},
		"short":      {stream.Bytes()[:stream.Len()-1], seedFile, seedDigest, seedID},
		"extra":      {append(stream.Bytes(), 0), seedFile, seedDigest, seedID},
		"duplicate":  {dup, seedFile, seedDigest, seedID},
	} {
		target := filepath.Join(dir, name)
		if err := run(manifest, target, tc.seed, tc.hash, tc.id, bytes.NewReader(tc.data)); err == nil {
			t.Fatalf("accepted %s", name)
		}
		if _, err := os.Stat(filepath.Join(target, "index.json")); !os.IsNotExist(err) {
			t.Fatalf("published incomplete %s", name)
		}
	}
}
