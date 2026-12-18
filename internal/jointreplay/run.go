// Package jointreplay shares the replay schedule and checkpoint identity between
// the archive stress driver and the trace comparison driver.
package jointreplay

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"
	"strconv"
	"strings"
)

const Window = uint64(16384)
const Interval = 32 * Window

// Run describes the entire experiment, never just the current process.
type Run struct {
	ValueEncoding              ValueEncoding
	First, Last                uint64
	BinarySHA256, ConfigSHA256 string
	ManifestSHA256, SeedSHA256 string
	CompletionSHA256           string `json:",omitempty"`
	completions                *accountWindows
	frames                     []frame
}

type frame struct {
	First, Last uint64
	Hash        string            `json:"framed_input_sha256"`
	Counts      map[string]uint64 `json:"counts"`
}

func (r Run) Compact(height uint64) bool {
	return height >= r.First && height <= r.Last && (height == r.Last || (height-r.First+1)%Interval == 0)
}

func digest(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }

func configHash(fs *flag.FlagSet, prefix string) string {
	values := map[string]string{}
	fs.VisitAll(func(f *flag.Flag) {
		if !strings.HasPrefix(f.Name, prefix) {
			return
		}
		switch strings.TrimPrefix(f.Name, prefix) {
		case "BaseDir", "InputDir", "StartBlock", "EndBlock", "ExpectedRoot":
			return
		}
		values[f.Name] = f.Value.String()
	})
	for _, k := range []string{"GOMEMLIMIT", "GOGC", "GOMAXPROCS", "MPT_OP_TRACE", "MPT_ECMH_VERIFY", "MPT_REDEMPTION_VERIFY_SAMPLE"} {
		values[k] = os.Getenv(k)
	}
	values["parallelism"] = strconv.Itoa(runtime.GOMAXPROCS(0))
	raw, _ := json.Marshal(values)
	return digest(raw)
}

func executableHash() (string, error) {
	name, err := os.Executable()
	if err != nil {
		return "", err
	}
	f, err := os.Open(name)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err = io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (r *Run) loadManifest(path string) error {
	buf, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err = json.Unmarshal(buf, &r.frames); err != nil {
		return err
	}
	if len(r.frames) == 0 {
		return fmt.Errorf("empty JOINT_MANIFEST")
	}
	r.ManifestSHA256 = digest(buf)
	r.First = r.frames[0].First
	r.Last = r.frames[len(r.frames)-1].Last
	for i, f := range r.frames {
		hash, e := hex.DecodeString(f.Hash)
		if e != nil || len(hash) != 32 || f.First != r.First+uint64(i)*Window || f.First > f.Last || f.Last != min(f.First+Window-1, r.Last) {
			return fmt.Errorf("invalid JOINT_MANIFEST window %d", i+1)
		}
	}
	return nil
}

// CheckInput checks the actual block records, including for multi-window
// Flat-MPT input files with a single outer header and footer.
func (r Run) CheckInput(height uint64, hash string) error {
	if len(r.frames) == 0 {
		return nil
	}
	i := (height - r.First) / Window
	if height < r.First || i >= uint64(len(r.frames)) || r.frames[i].Last != height || r.frames[i].Hash != hash {
		return fmt.Errorf("window ending at %d differs from JOINT_MANIFEST", height)
	}
	return nil
}

func (r Run) compatible(old Run) error {
	switch {
	case old.ValueEncoding != r.ValueEncoding:
		return fmt.Errorf("checkpoint value encoding %q does not match %q", old.ValueEncoding, r.ValueEncoding)
	case old.BinarySHA256 == "":
		return fmt.Errorf("unbound checkpoint: use its original binary or start a fresh run")
	case old.First != r.First || old.Last != r.Last:
		return fmt.Errorf("experiment bounds changed")
	case old.BinarySHA256 != r.BinarySHA256:
		return fmt.Errorf("replay binary changed")
	case old.ConfigSHA256 != r.ConfigSHA256:
		return fmt.Errorf("replay settings changed")
	case old.ManifestSHA256 != r.ManifestSHA256 || old.SeedSHA256 != r.SeedSHA256:
		return fmt.Errorf("input manifest or initial state changed")
	case old.CompletionSHA256 != r.CompletionSHA256:
		return fmt.Errorf("account completion index changed")
	}
	return nil
}

// Open is called before copying any prior database files. JOINT_MANIFEST
// denotes the full ordered window list. Without a manifest, historical runs
// from block 0 keep their original schedule. Set JOINT_RUN_LAST explicitly
// for any other segmented replay without a manifest.
func Open(prefix string, encoding ValueEncoding, start, end, blocks uint64, prior *Run) (Run, error) {
	var r Run
	if encoding != CompactRLP && encoding != DigestOnly {
		return r, fmt.Errorf("invalid value encoding %q", encoding)
	}
	r.ValueEncoding = encoding
	if start > end || blocks > start {
		return r, fmt.Errorf("invalid segment bounds")
	}
	r.First = start - blocks
	r.Last = end
	if path := os.Getenv("JOINT_MANIFEST"); path != "" {
		if err := r.loadManifest(path); err != nil {
			return r, err
		}
	} else if r.First == 0 && end <= 9999999 {
		r.Last = 9999999
	}
	if s := os.Getenv("JOINT_RUN_LAST"); s != "" {
		last, err := strconv.ParseUint(s, 10, 32)
		if err != nil || (len(r.frames) > 0 && last != r.Last) {
			return r, fmt.Errorf("invalid JOINT_RUN_LAST %q", s)
		}
		r.Last = last
	}
	if r.First != start-blocks || end > r.Last || r.Last > 1<<32-1 || blocks%Window != 0 {
		return r, fmt.Errorf("segment %d..%d does not match run %d..%d after %d blocks", start, end, r.First, r.Last, blocks)
	}
	if (len(r.frames) > 0 || os.Getenv("JOINT_RUN_LAST") != "") && end != r.Last && (end-r.First+1)%Window != 0 {
		return r, fmt.Errorf("non-final segment must end on a full window")
	}
	r.SeedSHA256 = os.Getenv("JOINT_SEED_SHA256")
	if s := r.SeedSHA256; s != "" {
		if b, err := hex.DecodeString(s); err != nil || len(b) != 32 {
			return r, fmt.Errorf("invalid JOINT_SEED_SHA256")
		}
	}
	if path := os.Getenv("JOINT_COMPLETIONS"); path != "" {
		if err := r.loadCompletions(path); err != nil {
			return r, err
		}
	}
	var err error
	r.BinarySHA256, err = executableHash()
	if err != nil {
		return r, err
	}
	r.ConfigSHA256 = configHash(flag.CommandLine, prefix)
	if prior != nil {
		err = r.compatible(*prior)
	}
	return r, err
}
