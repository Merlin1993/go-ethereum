// Command accountfill generates one ordered, compressed account supplement per
// window. Only the offline producer owns an account table. The input protocol
// is documented in internal/jointreplay/README.md.
package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/ethereum/go-ethereum/internal/jointreplay/completion"
)

type source struct {
	First, Last uint64
	Input       string `json:"framed_input_sha256"`
	Counts      map[string]uint64
}
type table map[[20]byte][41]byte

func validSHA(s string) bool { b, e := hex.DecodeString(s); return e == nil && len(b) == 32 }

func (t table) seed(path, want string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	r := bufio.NewReaderSize(io.TeeReader(f, h), 1<<20)
	var prev [20]byte
	var b [61]byte
	for {
		_, err = io.ReadFull(r, b[:])
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		addr := [20]byte(b[:20])
		if len(t) > 0 && bytes.Compare(prev[:], addr[:]) >= 0 || b[20] < 1 || b[20] > 3 || b[20]&1 == 0 && [32]byte(b[21:53]) != [32]byte{} || b[20]&2 == 0 && [8]byte(b[53:]) != [8]byte{} {
			return errors.New("invalid ordered account seed")
		}
		t[addr] = [41]byte(b[20:])
		prev = addr
	}
	if fmt.Sprintf("%x", h.Sum(nil)) != want {
		return errors.New("account seed digest mismatch")
	}
	return nil
}

// Each write is height(4), tx(4), mask(1), address(20), balance(32), nonce(8).
// A zero mask with the final height and zero body terminates each window.
func (t table) generate(r io.Reader, s source, dir string) (completion.Window, error) {
	w := completion.Window{First: s.First, Last: s.Last, Input: s.Input}
	counts := [3]uint64{s.Counts["account_mask_1"], s.Counts["account_mask_2"], s.Counts["account_mask_3"]}
	if counts[0]+counts[1]+counts[2] != s.Counts["account_write"] {
		return w, errors.New("missing or invalid account mask counts")
	}
	h := sha256.New()
	var b [69]byte
	var key, prev [28]byte
	var scratch [70]byte
	var bits, fields []byte
	var partial uint64
	for {
		if _, e := io.ReadFull(r, b[:]); e != nil {
			return w, e
		}
		block := binary.BigEndian.Uint32(b[:4])
		mask := b[8]
		if mask == 0 {
			if uint64(block) != s.Last || [65]byte(b[4:]) != [65]byte{} || w.Counts != counts {
				return w, fmt.Errorf("invalid window end or counts %v expected %v", w.Counts, counts)
			}
			break
		}
		copy(key[:8], b[:8])
		copy(key[8:], b[9:29])
		if mask > 3 || uint64(block) < s.First || uint64(block) > s.Last || (w.Counts != [3]uint64{} && bytes.Compare(key[:], prev[:]) <= 0) {
			return w, errors.New("invalid or unordered projected account write")
		}
		prev = key
		w.Counts[mask-1]++
		if w.Counts[mask-1] > counts[mask-1] {
			return w, errors.New("too many account writes")
		}
		addr := [20]byte(b[9:29])
		var acc [41]byte
		if mask != 3 {
			acc = t[addr]
			if partial%8 == 0 {
				bits = append(bits, 0)
			}
			if acc[0]&(3^mask) != 0 {
				bits[partial/8] |= 1 << (partial % 8)
			}
			partial++
			if mask == 1 {
				fields = append(fields, acc[33:]...)
			} else {
				fields = append(fields, acc[1:33]...)
			}
		}
		acc[0] |= mask
		if mask&1 != 0 {
			copy(acc[1:33], b[29:61])
		}
		if mask&2 != 0 {
			copy(acc[33:], b[61:])
		}
		t[addr] = acc
		completion.WriteDigest(h, &scratch, block, binary.BigEndian.Uint32(b[4:8]), mask, addr, acc)
	}
	w.Writes = fmt.Sprintf("%x", h.Sum(nil))
	if uint64(len(bits)+len(fields)) != w.RawBytes() {
		return w, errors.New("payload length mismatch")
	}
	path := filepath.Join(dir, w.Name())
	f, e := os.OpenFile(path+".tmp", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if e != nil {
		return w, e
	}
	compressed := sha256.New()
	z, e := gzip.NewWriterLevel(io.MultiWriter(f, compressed), gzip.BestSpeed)
	if e != nil {
		f.Close()
		return w, e
	}
	_, e = z.Write(bits)
	if e == nil {
		_, e = z.Write(fields)
	}
	if e = errors.Join(e, z.Close(), f.Sync(), f.Close()); e != nil {
		return w, e
	}
	st, e := os.Stat(path + ".tmp")
	if e != nil {
		return w, e
	}
	w.Bytes = st.Size()
	w.SHA = fmt.Sprintf("%x", compressed.Sum(nil))
	return w, os.Rename(path+".tmp", path)
}

func run(manifest, out, seed, seedDigest, seedID string, input io.Reader) error {
	buf, err := os.ReadFile(manifest)
	if err != nil {
		return err
	}
	var frames []source
	if err = json.Unmarshal(buf, &frames); err != nil {
		return err
	}
	if len(frames) == 0 {
		return errors.New("no windows")
	}
	for i, w := range frames {
		if w.First != frames[0].First+uint64(i)*16384 || w.Last != min(w.First+16383, frames[len(frames)-1].Last) || w.Last < w.First || w.Last > 1<<32-1 || !validSHA(w.Input) || w.Counts["blocks"] != w.Last-w.First+1 || w.Counts["account_write"] > w.Counts["ops"] {
			return fmt.Errorf("invalid source window %d", i+1)
		}
	}
	if frames[0].First != 0 || seed != "" || seedDigest != "" || seedID != "" {
		if seed == "" || !validSHA(seedDigest) || !validSHA(seedID) {
			return errors.New("non-genesis runs require sorted account seed, its hash, and logical seed ID")
		}
	}
	state := make(table)
	if seed != "" {
		if err = state.seed(seed, seedDigest); err != nil {
			return err
		}
	}
	if err = os.Mkdir(out, 0700); err != nil {
		return err
	}
	idx := completion.Index{Format: completion.Format, Manifest: fmt.Sprintf("%x", sha256.Sum256(buf)), Seed: seedID, SeedAccounts: seedDigest}
	r := bufio.NewReaderSize(input, 1<<20)
	for i, frame := range frames {
		w, e := state.generate(r, frame, out)
		if e != nil {
			return fmt.Errorf("window %d: %w", i+1, e)
		}
		idx.Windows = append(idx.Windows, w)
		fmt.Fprintf(os.Stderr, "%s W%d last=%d accounts=%d bytes=%d sha256=%s\n", time.Now().Format(time.RFC3339), i+1, w.Last, len(state), w.Bytes, w.SHA)
	}
	if _, err = r.ReadByte(); err != io.EOF {
		return errors.New("trailing bytes or input error")
	}
	data, err := json.MarshalIndent(idx, "", "  ")
	if err != nil {
		return err
	}
	path := filepath.Join(out, "index.json")
	if err = os.WriteFile(path+".tmp", data, 0600); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}
func main() {
	manifest := flag.String("manifest", "", "full JOINT_MANIFEST path")
	out := flag.String("out", "", "new output directory")
	seed := flag.String("seed-accounts", "", "ordered 61-byte seed file for a non-genesis start")
	seedHash := flag.String("seed-accounts-sha256", "", "SHA256 of ordered seed accounts")
	id := flag.String("seed-sha256", "", "logical JOINT_SEED_SHA256")
	flag.Parse()
	if err := run(*manifest, *out, *seed, *seedHash, *id, os.Stdin); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
