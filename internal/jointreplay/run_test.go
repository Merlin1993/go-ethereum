package jointreplay

import (
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCadence(t *testing.T) {
	for _, c := range []struct{ first, last, want uint64 }{{0, 9999999, 20}, {18893173, 24136052, 10}, {18893173, 18893173 + Interval + 2, 2}} {
		r := Run{First: c.first, Last: c.last}
		n := uint64(0)
		for h := r.First; h <= r.Last; h++ {
			if r.Compact(h) {
				n++
				if h != r.Last && h != r.First+n*Interval-1 {
					t.Fatal(h)
				}
			}
		}
		if n != c.want || !r.Compact(r.Last) || r.Compact(r.Last+1) {
			t.Fatal(r, n)
		}
	}
}
func TestResume(t *testing.T) {
	for _, name := range []string{"JOINT_MANIFEST", "JOINT_RUN_LAST", "JOINT_SEED_SHA256", "JOINT_COMPLETIONS"} {
		t.Setenv(name, "")
	}
	const first = 18893173
	t.Setenv("JOINT_RUN_LAST", "24136052")
	r, err := Open("traceStress", CompactRLP, first, first+Interval-1, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	resume := func(prior Run) error {
		_, err := Open("traceStress", CompactRLP, first+Interval, first+2*Interval-1, Interval, &prior)
		return err
	}
	if err = resume(r); err != nil {
		t.Fatal(err)
	}
	for _, modify := range []func(*Run){
		func(x *Run) { x.ValueEncoding = "" }, func(x *Run) { x.ValueEncoding = DigestOnly },
		func(x *Run) { x.First++ }, func(x *Run) { x.Last-- }, func(x *Run) { x.BinarySHA256 = "" },
		func(x *Run) { x.BinarySHA256 = "other" }, func(x *Run) { x.ManifestSHA256 = "other" },
		func(x *Run) { x.ConfigSHA256 = "other" }, func(x *Run) { x.SeedSHA256 = "other" },
	} {
		other := r
		modify(&other)
		if resume(other) == nil {
			t.Fatal("changed identity accepted", other)
		}
	}
	t.Setenv("GOMEMLIMIT", "17MiB")
	if resume(r) == nil {
		t.Fatal("changed memory accepted")
	}
}
func TestConfig(t *testing.T) {
	fs := flag.NewFlagSet("joint", flag.ContinueOnError)
	fs.String("traceStressInputDir", "a", "")
	fs.Uint64("traceStressStartBlock", 1, "")
	fs.Bool("traceStressDisableBucketReuse", false, "")
	fs.Bool("traceStressDisableSubtreeSkipping", false, "")
	h := configHash(fs, "traceStress")
	fs.Set("traceStressInputDir", "b")
	fs.Set("traceStressStartBlock", "99")
	if h != configHash(fs, "traceStress") {
		t.Fatal("segment-specific arguments changed identity")
	}
	for _, name := range []string{"traceStressDisableBucketReuse", "traceStressDisableSubtreeSkipping"} {
		fs.Set(name, "true")
		if h == configHash(fs, "traceStress") {
			t.Fatal(name)
		}
		fs.Set(name, "false")
	}
}
func TestManifest(t *testing.T) {
	t.Setenv("JOINT_COMPLETIONS", "")
	p := filepath.Join(t.TempDir(), "windows.json")
	t.Setenv("JOINT_MANIFEST", p)
	t.Setenv("JOINT_RUN_LAST", "")
	t.Setenv("JOINT_SEED_SHA256", "")
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	data := `[{"first":9,"last":16392,"framed_input_sha256":"` + a + `"},{"first":16393,"last":16395,"framed_input_sha256":"` + b + `"}]`
	write := func(s string) {
		if err := os.WriteFile(p, []byte(s), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(data)
	r, e := Open("traceCompare", CompactRLP, 9, 16392, 0, nil)
	if e != nil || r.CheckInput(16392, a) != nil || r.CheckInput(16392, b) == nil || r.CheckInput(16391, a) == nil || r.Compact(16392) {
		t.Fatal(r, e)
	}
	tail, e := Open("traceCompare", CompactRLP, 16393, 16395, Window, &r)
	if e != nil || !tail.Compact(16395) || tail.CheckInput(16395, b) != nil {
		t.Fatal(tail, e)
	}
	for _, s := range []string{strings.Replace(data, b, a, 1), strings.Replace(data, "16393", "16394", 1), "[]"} {
		write(s)
		if _, e := Open("traceCompare", CompactRLP, 16393, 16395, Window, &r); e == nil {
			t.Fatal("changed manifest accepted")
		}
	}
}
