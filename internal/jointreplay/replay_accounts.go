package jointreplay

import (
	"bufio"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/internal/jointreplay/completion"
)

type accountWindows struct {
	dir     string
	windows []completion.Window
}

func validDigest(s string) bool { b, err := hex.DecodeString(s); return err == nil && len(b) == 32 }

func (r *Run) loadCompletions(path string) error {
	if len(r.frames) == 0 {
		return errors.New("JOINT_COMPLETIONS requires JOINT_MANIFEST")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var index completion.Index
	if err = json.Unmarshal(raw, &index); err != nil {
		return err
	}
	if index.Format != completion.Format || index.Manifest != r.ManifestSHA256 || index.Seed != r.SeedSHA256 || len(index.Windows) != len(r.frames) {
		return errors.New("account completion source, seed or format mismatch")
	}
	if (r.First != 0 && index.Seed == "") || (index.Seed == "" && index.SeedAccounts != "") || (index.Seed != "" && !validDigest(index.SeedAccounts)) {
		return errors.New("missing or invalid account completion seed")
	}
	for i, w := range index.Windows {
		f := r.frames[i]
		if f.First != w.First || f.Last != w.Last || f.Hash != w.Input || w.Bytes <= 0 || !validDigest(w.SHA) || !validDigest(w.Writes) {
			return fmt.Errorf("invalid account completion at window %d", i+1)
		}
		counts := [3]uint64{f.Counts["account_mask_1"], f.Counts["account_mask_2"], f.Counts["account_mask_3"]}
		if counts != w.Counts || counts[0]+counts[1]+counts[2] != f.Counts["account_write"] ||
			f.Counts["account_write"] > f.Counts["ops"] || f.Counts["ops"] > 16000000*(w.Last-w.First+1) {
			return fmt.Errorf("invalid account completion counts at window %d", i+1)
		}
	}
	r.CompletionSHA256 = digest(raw)
	r.completions = &accountWindows{filepath.Dir(path), index.Windows}
	return nil
}

// ReplayAccounts has exactly one source: the legacy table or a sequential
// read-only supplement. The latter has no database, no seed lookup and no
// address-indexed cache. The original input still drives all tree reads.
type ReplayAccounts struct {
	encoding           ValueEncoding
	table              *Accounts
	windows            []completion.Window
	dir                string
	f                  *os.File
	z                  *gzip.Reader
	r                  *bufio.Reader
	bits               []byte
	compressed, writes hash.Hash
	scratch            [70]byte
	counts             [3]uint64
	partial            uint64
}

func (run Run) OpenReplayAccounts(work, previous, want string, start, end uint64) (*ReplayAccounts, error) {
	if run.completions == nil {
		if run.CompletionSHA256 != "" {
			return nil, errors.New("missing bound account index")
		}
		a, err := OpenAccounts(work, previous, want)
		if err != nil {
			return nil, err
		}
		return &ReplayAccounts{encoding: run.ValueEncoding, table: a}, nil
	}
	if want != "" || start < run.First || end > run.Last || start > end || (start-run.First)%Window != 0 || (end != run.Last && (end-run.First+1)%Window != 0) {
		return nil, errors.New("incompatible account checkpoint or segment bounds")
	}
	ws := run.completions.windows[(start-run.First)/Window : (end-run.First)/Window+1]
	for _, w := range ws {
		info, err := os.Stat(filepath.Join(run.completions.dir, w.Name()))
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() || info.Size() != w.Bytes {
			return nil, fmt.Errorf("invalid account supplement %s", w.Name())
		}
	}
	return &ReplayAccounts{encoding: run.ValueEncoding, dir: run.completions.dir, windows: ws}, nil
}

// BeginBlock also opens a stream for an empty window. This is important for
// binding the final window before an otherwise empty checkpoint is published.
func (a *ReplayAccounts) BeginBlock(height uint64) error {
	if a.table != nil {
		return nil
	}
	if len(a.windows) == 0 || height < a.windows[0].First || height > a.windows[0].Last {
		return errors.New("unexpected account window")
	}
	if a.f != nil {
		return nil
	}
	w := a.windows[0]
	if height != w.First {
		return errors.New("account window did not start at its first block")
	}
	f, err := os.Open(filepath.Join(a.dir, w.Name()))
	if err != nil {
		return err
	}
	a.f = f
	a.compressed = sha256.New()
	a.writes = sha256.New()
	a.counts = [3]uint64{}
	a.partial = 0
	a.z, err = gzip.NewReader(io.TeeReader(f, a.compressed))
	if err != nil {
		return err
	}
	a.r = bufio.NewReaderSize(a.z, 64<<10)
	a.bits = make([]byte, w.BitmapBytes())
	if _, err = io.ReadFull(a.r, a.bits); err != nil {
		return err
	}
	if n := (w.Counts[0] + w.Counts[1]) % 8; n != 0 && a.bits[len(a.bits)-1]>>n != 0 {
		return errors.New("invalid account bitmap padding")
	}
	return nil
}

func (a *ReplayAccounts) Update(height, tx uint32, addr common.Address, mask byte, fields []byte) ([41]byte, error) {
	if a.table != nil {
		return a.table.Update(addr, mask, fields)
	}
	var acc [41]byte
	if a.f == nil || mask < 1 || mask > 3 || len(fields) != 40 || a.counts[mask-1] >= a.windows[0].Counts[mask-1] {
		return acc, errors.New("unexpected account write")
	}
	a.counts[mask-1]++
	acc[0] = mask
	copy(acc[1:], fields)
	if mask != 3 {
		if a.bits[a.partial/8]&(1<<(a.partial%8)) != 0 {
			acc[0] = 3
		}
		a.partial++
		missing := acc[33:]
		if mask == 2 {
			missing = acc[1:33]
		}
		if _, err := io.ReadFull(a.r, missing); err != nil {
			return acc, err
		}
		if acc[0] != 3 {
			for _, v := range missing {
				if v != 0 {
					return acc, errors.New("nonzero unknown account field")
				}
			}
		}
	}
	completion.WriteDigest(a.writes, &a.scratch, height, tx, mask, addr, acc)
	return acc, nil
}

func (a *ReplayAccounts) EndBlock(height uint64) error {
	if a.table != nil {
		return nil
	}
	if a.f == nil {
		return errors.New("missing account stream")
	}
	w := a.windows[0]
	if height != w.Last {
		return nil
	}
	if _, err := a.r.ReadByte(); err != io.EOF {
		return fmt.Errorf("trailing or invalid account stream %s: %v", w.Name(), err)
	}
	if a.counts != w.Counts || hex.EncodeToString(a.compressed.Sum(nil)) != w.SHA || hex.EncodeToString(a.writes.Sum(nil)) != w.Writes {
		return fmt.Errorf("account supplement or write sequence mismatch %s", w.Name())
	}
	if err := a.Close(); err != nil {
		return err
	}
	a.windows = a.windows[1:]
	return nil
}

func (a *ReplayAccounts) Save(dir string) (string, error) {
	if a.table != nil {
		return a.table.Save(dir)
	}
	if len(a.windows) != 0 || a.f != nil {
		return "", errors.New("incomplete account supplement")
	}
	// Run.CompletionSHA256 binds the full replay, so no account file is needed.
	return "", nil
}
func (a *ReplayAccounts) Close() error {
	if a.table != nil {
		return a.table.Close()
	}
	var err error
	if a.z != nil {
		err = a.z.Close()
		a.z = nil
	}
	if a.f != nil {
		err = errors.Join(err, a.f.Close())
		a.f = nil
	}
	a.bits = nil
	a.r = nil
	return err
}
