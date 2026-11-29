package cache

import (
	"strconv"
	"sync/atomic"
	"testing"
)

func BenchmarkTinyLFU(b *testing.B) {
	for _, tc := range []struct {
		name string
		keys int
	}{{"distributed", 4096}, {"single_hot", 1}} {
		b.Run(tc.name, func(b *testing.B) {
			sketch := newTinyLFU(DefaultL1AdmissionOptions())
			keys := make([]string, tc.keys)
			for i := range keys {
				keys[i] = "bench-key-" + strconv.Itoa(i)
			}
			var worker atomic.Uint64
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				next := int(worker.Add(1)) * 67
				for pb.Next() {
					sketch.Increment(keys[next%len(keys)])
					next++
				}
			})
		})
	}
}
