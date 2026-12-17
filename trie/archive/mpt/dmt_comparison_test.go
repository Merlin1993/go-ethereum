package mpt

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/ethereum/go-ethereum/trie/archive/cuckoo"
	"github.com/ethereum/go-ethereum/trie/archive/mpt/ecmh"
)

// BenchmarkECMH uses the production bucket codecs and full-payload verifier.
// Keys, values and positions match dmt/bench_test.go. The same payload serves
// all three queries; only the requested key's presence check differs.
func BenchmarkECMH(b *testing.B) {
	for _, n := range []int{1, 5, 10, 20, 50, 80, 100} {
		b.Run(fmt.Sprintf("n%d", n), func(b *testing.B) {
			var tr Trie
			key := func(i int) []byte {
				k := make([]byte, 32)
				binary.BigEndian.PutUint64(k[24:], uint64(i))
				return k
			}
			full := bucket{entries: make(map[string][]byte), filter: cuckoo.New(32, 4), count: n}
			var prev ecmh.Commitment
			var prior []byte
			for i := 0; i < n; i++ {
				k := key(i)
				v := sha256.Sum256(k)
				prev = full.commitment
				prior = full.filter.Encode()
				if err := full.filter.Insert(k); err != nil {
					b.Fatal(err)
				}
				full.commitment = ecmh.BlindAppend(prev, bucketItem(k, v[:]))
				full.entries[string(k)] = v[:]
			}
			full.stub()
			payload := tr.encodeBucket(&full)
			target, last, miss := key((n-1)/2), key(n-1), key(0x4d2d2a)
			if !full.filter.Lookup(miss) {
				b.Fatal("expected false positive")
			}
			filter := full.filter.Encode()
			verify := func(data, k []byte, present bool) bool {
				decoded := bucket{count: n, entries: make(map[string][]byte, n)}
				if tr.decodeBucket(data, &decoded) != nil || len(decoded.entries) != n {
					return false
				}
				items := make([][]byte, 0, n)
				for s, v := range decoded.entries {
					items = append(items, bucketItem([]byte(s), v))
				}
				_, found := decoded.entries[string(k)]
				return found == present && ecmh.Verify(full.commitment, items)
			}
			// Reconstruct filter snapshots outside the timer, in batches to avoid
			// per-operation timer and runtime-statistics overhead.
			run := func(name string, encoded []byte, fn func(*cuckoo.Filter) bool) {
				b.Run(name, func(b *testing.B) {
					b.ReportAllocs()
					var copies [64]cuckoo.Filter
					i := len(copies)
					for b.Loop() {
						if encoded != nil && i == len(copies) {
							b.StopTimer()
							for j := range copies {
								if err := copies[j].Decode(encoded, 32, 4); err != nil {
									b.Fatal(err)
								}
							}
							i = 0
							b.StartTimer()
						}
						var f *cuckoo.Filter
						if encoded != nil {
							f = &copies[i]
							i++
						}
						if !fn(f) {
							b.Fatal(name)
						}
					}
					b.ReportMetric(float64(len(full.metaBytes)), "meta-B")
					if name != "append" && name != "delete" {
						b.ReportMetric(float64(len(payload)), "proof-B")
					}
				})
			}
			run("append", prior, func(f *cuckoo.Filter) bool {
				return f.Insert(last) == nil && ecmh.BlindAppend(prev, bucketItem(last, full.entries[string(last)])) == full.commitment
			})
			remove := func(f *cuckoo.Filter) bool {
				return f.Delete(target) && ecmh.Delete(full.commitment, bucketItem(target, full.entries[string(target)])).IsZero() == (n == 1)
			}
			run("delete", filter, remove)
			run("payload-gen", nil, func(_ *cuckoo.Filter) bool { return len(tr.encodeBucket(&full)) == len(payload) })
			run("member-verify", nil, func(_ *cuckoo.Filter) bool { return verify(payload, target, true) })
			run("absence-verify", nil, func(_ *cuckoo.Filter) bool { return verify(payload, miss, false) })
			run("resurrect", filter, func(f *cuckoo.Filter) bool {
				return verify(tr.encodeBucket(&full), target, true) && remove(f) && len(bytes.Clone(full.entries[string(target)])) == 32
			})
		})
	}
}
