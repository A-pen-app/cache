package cache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSetNXWithTTL(t *testing.T) {
	ctx := context.Background()
	backends := map[string]func(t *testing.T){
		"redis": func(t *testing.T) { setupRedis(t, 0) },
		"local": func(t *testing.T) { Initialize(&Config{Prefix: "test", Type: TypeLocal}) },
	}
	for name, setup := range backends {
		t.Run(name, func(t *testing.T) {
			setup(t)
			var wrote atomic.Int32
			var winner atomic.Int64
			var wg sync.WaitGroup
			for i := int64(1); i <= 100; i++ {
				wg.Add(1)
				go func(i int64) {
					defer wg.Done()
					ok, err := SetNXWithTTL(ctx, "k", i, time.Minute)
					if err != nil {
						t.Error(err)
					}
					if ok {
						wrote.Add(1)
						winner.Store(i)
					}
				}(i)
			}
			wg.Wait()
			var v int64
			if err := Get(ctx, "k", &v); err != nil || wrote.Load() != 1 || v != winner.Load() {
				t.Fatalf("%d wrote, value %d, winner %d, %v", wrote.Load(), v, winner.Load(), err)
			}
			if err := Delete(ctx, "k"); err != nil {
				t.Fatal(err)
			}
			if ok, err := SetNXWithTTL(ctx, "k", 1, time.Minute); !ok || err != nil {
				t.Fatalf("after Delete: %v, %v", ok, err)
			}
		})
	}
}

func TestSetNXWithTTLExpires(t *testing.T) {
	ctx := context.Background()
	mr := setupRedis(t, 0)
	for i := 0; i < 2; i++ {
		if ok, err := SetNXWithTTL(ctx, "k", 1, time.Minute); !ok || err != nil {
			t.Fatalf("write %d: %v, %v", i, ok, err)
		}
		mr.FastForward(time.Minute)
	}

	Initialize(&Config{Prefix: "test", Type: TypeLocal})
	SetNXWithTTL(ctx, "k", 1, 50*time.Millisecond)
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if ok, _ := SetNXWithTTL(ctx, "k", 1, time.Minute); ok {
			return
		}
		if time.Now().After(end) {
			t.Fatal("the local key never expired")
		}
	}
}

func TestAValueOfAnotherTypeIsErrorDecode(t *testing.T) {
	ctx := context.Background()
	mr := setupRedis(t, 0)
	if err := Set(ctx, "k", "text"); err != nil {
		t.Fatal(err)
	}
	var v int
	if err := Get(ctx, "k", &v); !errors.Is(err, ErrorDecode) {
		t.Errorf("Get = %v", err)
	}
	if _, err := MGet[int](ctx, []string{"k"}); !errors.Is(err, ErrorDecode) {
		t.Errorf("MGet = %v", err)
	}
	mr.SetError("down")
	if _, err := MGet[int](ctx, []string{"k"}); err == nil || errors.Is(err, ErrorDecode) {
		t.Errorf("MGet with Redis down = %v", err)
	}
}
