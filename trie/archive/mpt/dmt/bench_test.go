package dmt

import (
	"fmt"
	"testing"
)

func BenchmarkDMT(b *testing.B) {
	for _, n := range []int{1, 5, 10, 20, 50, 80, 100} {
		b.Run(fmt.Sprintf("n%d", n), func(b *testing.B) {
			var a Archive
			bucket := New()
			var prev Bucket
			for i := 0; i < n; i++ {
				prev = bucket
				if err := a.Append(&bucket, sample(i)); err != nil {
					b.Fatal(err)
				}
			}
			e := sample(n - 1)
			target := sample((n - 1) / 2).Key
			miss := sample(0x4d2d2a).Key
			if len(bucket.Candidates(miss)) != 1 {
				b.Fatal("expected one false positive")
			}
			_, meta, err := bucket.Stub(nil, 0, nil)
			if err != nil {
				b.Fatal(err)
			}
			run := func(name string, size int, fn func() bool) {
				b.Run(name, func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						if !fn() {
							b.Fatal(name)
						}
					}
					b.ReportMetric(float64(len(meta)), "meta-B")
					if size > 0 {
						b.ReportMetric(float64(size), "proof-B")
					}
				})
			}
			run("append", 0, func() bool { v := prev; return v.BlindAppend(e) == nil })
			for _, kind := range []Kind{Member, Absent, Removal} {
				k := target
				if kind == Absent {
					k = miss
				}
				p, err := a.Prove(&bucket, k, kind)
				if err != nil {
					b.Fatal(err)
				}
				name := []string{"member", "absence", "removal"}[kind]
				run(name+"-gen", len(p), func() bool { data, err := a.Prove(&bucket, k, kind); return err == nil && len(data) == len(p) })
				run(name+"-verify", len(p), func() bool { _, err := bucket.verify(k, p, kind); return err == nil })
				if kind == Removal {
					o, err := bucket.verify(k, p, Removal)
					if err != nil {
						b.Fatal(err)
					}
					run("delete", 0, func() bool { v := bucket; return v.apply(k, o) })
					run("resurrect", len(p), func() bool {
						data, err := a.Prove(&bucket, k, Removal)
						if err != nil {
							return false
						}
						v := bucket
						_, err = v.Remove(k, data)
						return err == nil
					})
				}
			}
		})
	}
}
