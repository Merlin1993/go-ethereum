package mpt

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"github.com/ethereum/go-ethereum/ethdb/memorydb"
	gethtrie "github.com/ethereum/go-ethereum/trie/archive/mpt/hx"
	"testing"
)

func writefixBenchKey(i uint64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], i)
	h := sha256.Sum256(buf[:])
	h[0] = 0x10
	return h[:]
}
func BenchmarkWriteFixEvaluation(b *testing.B) {
	for _, buckets := range []int{0, 16} {
		for _, operation := range []string{"hot_put", "absent_delete"} {
			b.Run(fmt.Sprintf("buckets=%d/%s", buckets, operation), func(b *testing.B) {
				tr, err := New(nil, &testStore{memorydb.New()}, &Config{ShardDepthBits: 4, CuckooBuckets: 32, CuckooSlots: 4, Backend: BackendPath, ActivateArchivedKeyOnRead: true, VerifyAtCommit: true})
				if err != nil {
					b.Fatal(err)
				}
				if err := tr.ensureHotLocked(); err != nil {
					b.Fatal(err)
				}
				for j := 0; j < buckets; j++ {
					var entries []gethtrie.ExtractedEntry
					for k := 0; k < 64; k++ {
						key := writefixBenchKey(uint64(j*64 + k))
						entries = append(entries, gethtrie.ExtractedEntry{Key: key, Value: key})
					}
					if _, err := tr.createBucketLocked(keyLogicalPath(entries[0].Key, 4), entries); err != nil {
						b.Fatal(err)
					}
				}
				if _, err := tr.Commit(); err != nil {
					b.Fatal(err)
				}
				key := writefixBenchKey(1000000)
				value := writefixBenchKey(1000001)
				if err := tr.Put(key, value); err != nil {
					b.Fatal(err)
				}
				if _, err := tr.Commit(); err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					var err error
					if operation == "hot_put" {
						err = tr.Put(key, value)
					} else {
						err = tr.Delete(writefixBenchKey(2000000))
					}
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
