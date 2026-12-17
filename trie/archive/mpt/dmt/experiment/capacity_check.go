package main

import (
	"encoding/binary"
	"fmt"
	"github.com/ethereum/go-ethereum/trie/archive/cuckoo"
)

func main() {
	const rounds = 20000
	for _, g := range [][2]int{{32, 4}, {32, 5}, {32, 6}, {64, 4}} {
		hist := [129]int{}
		var sum int
		for r := 0; r < rounds; r++ {
			var ic cuckoo.Indexed
			cf := cuckoo.New(g[0], g[1])
			var k [32]byte
			binary.BigEndian.PutUint64(k[16:], uint64(r))
			for i := 0; i < 128; i++ {
				binary.BigEndian.PutUint64(k[24:], uint64(i))
				err := cf.Insert(k[:])
				if g[0] == cuckoo.IndexedBuckets && g[1] == cuckoo.IndexedSlots && ic.Append(k[:]) != err {
					panic("disagreement")
				}
				if err != nil {
					break
				}
			}
			hist[cf.Count()]++
			sum += cf.Count()
		}
		fmt.Printf("%dx%d total=%d mean=%.4f\n", g[0], g[1], rounds, float64(sum)/rounds)
		for _, v := range []int{100, 112, 120, 124, 126, 127, 128} {
			var n int
			for _, m := range hist[v:] {
				n += m
			}
			fmt.Printf("reach=%d successes=%d rate=%.3f%%\n", v, n, 100*float64(n)/rounds)
		}
	}
}
