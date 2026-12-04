package cache

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
)

// lagProxy forwards to up and holds every reply for its delay, as a slow
// network would.
type lagProxy struct {
	ln    net.Listener
	up    string
	delay atomic.Int64
}

func newLagProxy(t *testing.T, up string) *lagProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &lagProxy{ln: ln, up: up}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go p.serve(c)
		}
	}()
	return p
}

func (p *lagProxy) addr() string        { return p.ln.Addr().String() }
func (p *lagProxy) set(d time.Duration) { p.delay.Store(int64(d)) }

func (p *lagProxy) serve(c net.Conn) {
	u, err := net.Dial("tcp", p.up)
	if err != nil {
		c.Close()
		return
	}
	go func() { io.Copy(u, c); u.Close() }()
	type reply struct {
		at time.Time
		b  []byte
	}
	q := make(chan reply, 1024)
	go func() {
		defer c.Close()
		for r := range q {
			time.Sleep(time.Until(r.at))
			if _, err := c.Write(r.b); err != nil {
				return
			}
		}
	}()
	buf := make([]byte, 64<<10)
	for {
		n, err := u.Read(buf)
		if n > 0 {
			q <- reply{time.Now().Add(time.Duration(p.delay.Load())), append([]byte(nil), buf[:n]...)}
		}
		if err != nil {
			close(q)
			return
		}
	}
}

const testLongOpTimeout = time.Second

func TestLongOpTimeoutWaitsOutASlowRedis(t *testing.T) {
	mr := miniredis.RunT(t)
	p := newLagProxy(t, mr.Addr())
	Initialize(&Config{Prefix: "test", Type: TypeRedis, RedisURL: p.addr(), OpTimeout: testOpTimeout, LongOpTimeout: testLongOpTimeout})
	t.Cleanup(Finalize)
	p.set(150 * time.Millisecond)
	ctx := context.Background()
	long := WithLongOpTimeout(ctx)

	var v int
	if err := Get(ctx, "k", &v); err == nil || errors.Is(err, ErrorNotFound) {
		t.Fatalf("plain Get = %v, want it to give up after OpTimeout", err)
	}
	if err := SetWithTTL(long, "k", 7, time.Minute); err != nil {
		t.Fatalf("long SetWithTTL: %v", err)
	}
	if err := Get(long, "k", &v); err != nil || v != 7 {
		t.Fatalf("long Get = %d, %v", v, err)
	}
	if err := Delete(long, "k"); err != nil {
		t.Fatalf("long Delete: %v", err)
	}
}

// After a stall has closed the pool's connections, a new one takes several
// round trips. On a 40ms network those overrun OpTimeout, not LongOpTimeout.
func TestLongOpTimeoutReconnectsOnASlowNetwork(t *testing.T) {
	mr := miniredis.RunT(t)
	p := newLagProxy(t, mr.Addr())
	Initialize(&Config{Prefix: "test", Type: TypeRedis, RedisURL: p.addr(), PoolSize: 5, OpTimeout: testOpTimeout, LongOpTimeout: testLongOpTimeout})
	t.Cleanup(Finalize)
	ctx := context.Background()
	if err := Set(ctx, "k", 7); err != nil {
		t.Fatal(err)
	}
	p.set(1500 * time.Millisecond)
	var v int
	for i := 0; i < 10; i++ {
		Get(ctx, "k", &v)
	}
	p.set(40 * time.Millisecond)
	for i := 0; i < 10; i++ {
		if err := Get(WithLongOpTimeout(ctx), "k", &v); err != nil || v != 7 {
			t.Fatalf("long Get %d = %d, %v", i, v, err)
		}
	}
}

func TestLongOpTimeoutIsStillBounded(t *testing.T) {
	servers := map[string]func(*testing.T) string{
		"refused":        refusingAddr,
		"hung":           func(t *testing.T) string { return listen(t, func(c net.Conn) { io.Copy(io.Discard, c) }) },
		"slow handshake": func(t *testing.T) string { return listen(t, slowHandshake) },
	}
	const long = 300 * time.Millisecond
	for server, addr := range servers {
		t.Run(server, func(t *testing.T) {
			Initialize(&Config{Prefix: "test", Type: TypeRedis, RedisURL: addr(t), OpTimeout: testOpTimeout, LongOpTimeout: long})
			t.Cleanup(Finalize)
			for name, c := range map[string]struct {
				ctx   context.Context
				limit time.Duration
			}{
				"plain": {context.Background(), testOpTimeout},
				"long":  {WithLongOpTimeout(context.Background()), long},
			} {
				start := time.Now()
				var v int
				err := Get(c.ctx, "k", &v)
				if took := time.Since(start); took > c.limit+50*time.Millisecond {
					t.Errorf("%s took %v, want at most %v", name, took, c.limit)
				}
				if err == nil || errors.Is(err, ErrorNotFound) {
					t.Errorf("%s err = %v, want a redis failure", name, err)
				}
			}
		})
	}
}

func TestLongOpTimeoutConfig(t *testing.T) {
	mr := miniredis.RunT(t)
	for _, c := range []Config{
		{OpTimeout: 0, LongOpTimeout: time.Second},
		{OpTimeout: time.Second, LongOpTimeout: testOpTimeout},
		{OpTimeout: testOpTimeout, LongOpTimeout: -time.Second},
	} {
		t.Run(fmt.Sprint(c.OpTimeout, c.LongOpTimeout), func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("Initialize did not panic")
				}
			}()
			c.Type, c.RedisURL = TypeRedis, mr.Addr()
			Initialize(&c)
			Finalize()
		})
	}

	Initialize(&Config{Prefix: "test", Type: TypeRedis, RedisURL: mr.Addr(), OpTimeout: testOpTimeout, LongOpTimeout: testLongOpTimeout})
	if d := redisClient.Options().DialTimeout; d != testLongOpTimeout {
		t.Errorf("DialTimeout = %v, want LongOpTimeout", d)
	}
	Finalize()

	// Unset, the long operations get OpTimeout, also after an Initialize that set it.
	Initialize(&Config{Prefix: "test", Type: TypeRedis, RedisURL: mr.Addr(), OpTimeout: testOpTimeout})
	t.Cleanup(Finalize)
	if d := redisClient.Options().DialTimeout; d != testOpTimeout {
		t.Errorf("DialTimeout = %v, want OpTimeout", d)
	}
	ctx, cancel := withOpTimeout(WithLongOpTimeout(context.Background()))
	defer cancel()
	if dl, _ := ctx.Deadline(); time.Until(dl) > testOpTimeout {
		t.Errorf("long operation deadline in %v, want OpTimeout", time.Until(dl))
	}
}

// ristretto applies a Set later, so SetNXWithTTL right after one must still
// see it.
func TestLocalSetNXWithTTLSeesASetJustBefore(t *testing.T) {
	Initialize(&Config{Prefix: "test", Type: TypeLocal})
	ctx := context.Background()
	for i := 0; i < 200; i++ {
		k := fmt.Sprint("k", i)
		if err := Set(ctx, k, "old"); err != nil {
			t.Fatal(err)
		}
		wrote, err := SetNXWithTTL(ctx, k, "new", time.Minute)
		if err != nil || wrote {
			t.Fatalf("SetNXWithTTL after Set = %v, %v, want false", wrote, err)
		}
	}
}
