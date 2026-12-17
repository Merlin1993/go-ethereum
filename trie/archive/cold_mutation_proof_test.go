package archive

import "testing"

func TestMPTBlockProofCoverageWithColdMutation(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		reads, writes, buckets int64
		valid                  bool
	}{
		{"empty", 0, 0, 0, true},
		{"read", 1, 0, 1, true},
		{"cold_write_without_read", 0, 1, 1, true},
		{"deduplicated_bucket", 3, 2, 1, true},
		{"read_missing_proof", 1, 0, 0, false},
		{"write_missing_proof", 0, 1, 0, false},
		{"unaccounted_proof", 0, 0, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateMPTBlockProofCoverage(tc.reads, tc.writes, tc.buckets)
			if (err == nil) != tc.valid {
				t.Fatalf("valid=%v err=%v", tc.valid, err)
			}
		})
	}
}
