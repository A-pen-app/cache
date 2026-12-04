package cache

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
)

// BenchmarkGet measures one Get on a healthy Redis, with and without OpTimeout.
func BenchmarkGet(b *testing.B) {
	for _, tc := range []struct {
		name string
		op   time.Duration
	}{{"OpTimeout=0", 0}, {"OpTimeout=100ms", 100 * time.Millisecond}} {
		b.Run(tc.name, func(b *testing.B) {
			mr := miniredis.RunT(b)
			Initialize(&Config{Prefix: "bench", Type: TypeRedis, RedisURL: mr.Addr(), PoolSize: 50, OpTimeout: tc.op})
			defer Finalize()
			if err := Set(context.Background(), "k", 7); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				var v int
				for pb.Next() {
					if err := Get(context.Background(), "k", &v); err != nil {
						b.Error(err)
						return
					}
				}
			})
		})
	}
}
