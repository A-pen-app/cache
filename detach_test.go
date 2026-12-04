package cache

import (
	"context"
	"errors"
	"io"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
)

// load runs 100 Gets a second for d and reports the share that failed.
func load(d time.Duration) float64 {
	var ok, bad atomic.Int64
	var wg sync.WaitGroup
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for end := time.Now().Add(d); time.Now().Before(end); <-tick.C {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var v int
			if err := Get(context.Background(), "k", &v); err != nil {
				bad.Add(1)
			} else {
				ok.Add(1)
			}
		}()
	}
	wg.Wait()
	return float64(bad.Load()) / float64(ok.Load()+bad.Load())
}

// After a stall closed the pool's connections, a new one needs a few round
// trips to finish its handshake. On a 40ms link they overrun OpTimeout; the
// handshake must still finish in the background, or no operation ever
// succeeds again.
func TestRecoversFromAStallOnASlowNetwork(t *testing.T) {
	mr := miniredis.RunT(t)
	p := newLagProxy(t, mr.Addr())
	Initialize(&Config{Prefix: "test", Type: TypeRedis, RedisURL: p.addr(), PoolSize: 50, OpTimeout: testOpTimeout})
	t.Cleanup(Finalize)
	if err := Set(context.Background(), "k", 7); err != nil {
		t.Fatal(err)
	}
	load(500 * time.Millisecond)
	p.set(1500 * time.Millisecond)
	load(time.Second)
	p.set(40 * time.Millisecond)
	load(time.Second) // recovering
	if failed := load(2 * time.Second); failed > 0.02 {
		t.Errorf("%.0f%% of Gets failed a second after the stall, want none", failed*100)
	}
}

func runningInBackground() int {
	buf := make([]byte, 1<<22)
	buf = buf[:runtime.Stack(buf, true)]
	n := 0
	for _, g := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(g, "cache.run[") && strings.Contains(g, ".func1(") {
			n++
		}
	}
	return n
}

func TestBackgroundCommandsEnd(t *testing.T) {
	addr := listen(t, func(c net.Conn) { io.Copy(io.Discard, c) })
	Initialize(&Config{Prefix: "test", Type: TypeRedis, RedisURL: addr, PoolSize: 50, OpTimeout: testOpTimeout})
	t.Cleanup(Finalize)
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var v int
			Get(context.Background(), "k", &v)
		}()
	}
	wg.Wait()
	if n := runningInBackground(); n == 0 {
		t.Fatal("no command went on after its caller returned")
	}
	time.Sleep(minDetachTimeout + 500*time.Millisecond)
	if n := runningInBackground(); n != 0 {
		t.Errorf("%d commands still running %v after their callers returned", n, minDetachTimeout+500*time.Millisecond)
	}
}

func TestACancelledCallerReturnsAtOnce(t *testing.T) {
	addr := listen(t, func(c net.Conn) { io.Copy(io.Discard, c) })
	Initialize(&Config{Prefix: "test", Type: TypeRedis, RedisURL: addr, OpTimeout: testLongOpTimeout})
	t.Cleanup(Finalize)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, cancel)
	start := time.Now()
	var v int
	err := Get(ctx, "k", &v)
	if took := time.Since(start); took > 70*time.Millisecond {
		t.Errorf("took %v after the cancel at 20ms", took)
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
}

// What the caller saw time out may still be written, up to the background
// bound later.
func TestATimedOutWriteMayLandLater(t *testing.T) {
	mr := miniredis.RunT(t)
	p := newLagProxy(t, mr.Addr())
	Initialize(&Config{Prefix: "test", Type: TypeRedis, RedisURL: p.addr(), OpTimeout: testOpTimeout})
	t.Cleanup(Finalize)
	if err := Set(context.Background(), "warm", 1); err != nil {
		t.Fatal(err)
	}
	p.set(300 * time.Millisecond)
	if err := Set(context.Background(), "k", 7); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Set = %v, want context.DeadlineExceeded", err)
	}
	time.Sleep(500 * time.Millisecond)
	if !mr.Exists("test:k") {
		t.Error("the write did not land")
	}
}

// On a full pool an operation waits for a connection in use. Its caller's
// bound must end that wait: waiting on in the background, the plain Gets on a
// slow Redis took the connections a long operation was waiting for, until it
// timed out too.
func TestLongOpTimeoutGetsAConnectionFromAFullPool(t *testing.T) {
	mr := miniredis.RunT(t)
	p := newLagProxy(t, mr.Addr())
	Initialize(&Config{Prefix: "test", Type: TypeRedis, RedisURL: p.addr(), PoolSize: 10, OpTimeout: testOpTimeout, LongOpTimeout: testLongOpTimeout})
	t.Cleanup(Finalize)
	if err := Set(context.Background(), "k", 7); err != nil {
		t.Fatal(err)
	}
	p.set(150 * time.Millisecond) // a plain Get never makes it; 10 connections serve 66 a second
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				var v int
				Get(context.Background(), "k", &v)
			}()
		}
	}()
	defer wg.Wait()
	defer close(stop)
	time.Sleep(500 * time.Millisecond)
	long := WithLongOpTimeout(context.Background())
	for i := 0; i < 5; i++ {
		if err := SetWithTTL(long, "long", i, time.Minute); err != nil {
			t.Errorf("long SetWithTTL %d: %v", i, err)
		}
	}
}
