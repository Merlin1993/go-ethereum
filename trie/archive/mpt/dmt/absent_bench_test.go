package dmt

import (
	"fmt"
	"testing"

	"github.com/ethereum/go-ethereum/trie/archive/cuckoo"
)

// Fixed synthetic entries in the same format as BenchmarkDMT. The
// nonmember proof spans all matching positions, not one path per match.
func BenchmarkDMTAbsentCandidates(b *testing.B) {
	fixture := []int{117636, 186695, 396001, 638335, 909799, 1130948, 1231957, 1847965, 2258943, 2416443, 2822019}
	for _, n := range []int{1, cuckoo.MaxIndexedCandidates} {
		b.Run(fmt.Sprintf("n128/candidates%d", n), func(b *testing.B) {
			bucket := New()
			var a Archive
			k := sample(fixture[len(fixture)-1]).Key
			for i := 0; i < Capacity; i++ {
				e := sample(i)
				if i%12 == 0 && i/12 < n {
					e = sample(fixture[i/12])
				}
				if err := a.Append(&bucket, e); err != nil {
					b.Fatal(i, err)
				}
			}
			if got := len(bucket.Candidates(k)); got != n {
				b.Fatal(got, n)
			}
			proof, err := a.Prove(&bucket, k, Absent)
			if err != nil || len(proof) == 0 || !bucket.VerifyAbsent(k, proof) || bucket.VerifyAbsent(k, proof[:len(proof)-1]) {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if !bucket.VerifyAbsent(k, proof) {
					b.Fatal("verify")
				}
			}
			b.ReportMetric(float64(len(proof)), "proof-B")
		})
	}
}
