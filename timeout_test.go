package cache

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	gocache "github.com/eko/gocache/lib/v4/cache"
	redis_store "github.com/eko/gocache/store/redis/v4"
	"github.com/redis/go-redis/v9"
)

const testOpTimeout = 100 * time.Millisecond

func listen(t *testing.T, handle func(net.Conn)) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				handle(c)
			}()
		}
	}()
	return l.Addr().String()
}

func refusingAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l.Close()
	return l.Addr().String()
}

// slowHandshake answers each handshake command within its own step's share but
// never answers a data command.
func slowHandshake(c net.Conn) {
	r := bufio.NewReader(c)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		switch strings.ToLower(strings.TrimSpace(line)) {
		case "hello":
			time.Sleep(65 * time.Millisecond)
			io.WriteString(c, "%1\r\n$5\r\nproto\r\n:3\r\n")
		case "client":
			time.Sleep(30 * time.Millisecond)
			io.WriteString(c, "+OK\r\n")
		}
	}
}

func TestOpTimeoutBoundsEveryOperation(t *testing.T) {
	servers := map[string]func(*testing.T) string{
		"refused":        refusingAddr,
		"hung":           func(t *testing.T) string { return listen(t, func(c net.Conn) { io.Copy(io.Discard, c) }) },
		"slow handshake": func(t *testing.T) string { return listen(t, slowHandshake) },
	}
	ops := map[string]func(context.Context) error{
		"Set":          func(ctx context.Context) error { return Set(ctx, "k", 1) },
		"SetWithTTL":   func(ctx context.Context) error { return SetWithTTL(ctx, "k", 1, time.Minute) },
		"SetNXWithTTL": func(ctx context.Context) error { _, err := SetNXWithTTL(ctx, "k", 1, time.Minute); return err },
		"MSetWithTTL":  func(ctx context.Context) error { return MSetWithTTL(ctx, map[string]interface{}{"k": 1}, time.Minute) },
		"Get":          func(ctx context.Context) error { var v int; return Get(ctx, "k", &v) },
		"MGet":         func(ctx context.Context) error { _, err := MGet[int](ctx, []string{"k"}); return err },
		"Delete":       func(ctx context.Context) error { return Delete(ctx, "k") },
	}
	for server, addr := range servers {
		for op, run := range ops {
			t.Run(server+"/"+op, func(t *testing.T) {
				Initialize(&Config{Prefix: "test", Type: TypeRedis, RedisURL: addr(t), OpTimeout: testOpTimeout})
				t.Cleanup(Finalize)
				start := time.Now()
				err := run(context.Background())
				if took := time.Since(start); took > testOpTimeout+50*time.Millisecond {
					t.Errorf("took %v, want at most %v", took, testOpTimeout)
				}
				if err == nil || errors.Is(err, ErrorNotFound) {
					t.Errorf("err = %v, want a redis failure", err)
				}
			})
		}
	}
}

func TestOpTimeoutKeepsAHealthyRedisWorking(t *testing.T) {
	mr := miniredis.RunT(t)
	Initialize(&Config{Prefix: "test", Type: TypeRedis, RedisURL: mr.Addr(), OpTimeout: time.Second})
	t.Cleanup(Finalize)
	ctx := context.Background()
	if err := SetWithTTL(ctx, "k", 7, time.Minute); err != nil {
		t.Fatal(err)
	}
	var v int
	if err := Get(ctx, "k", &v); err != nil || v != 7 {
		t.Fatalf("Get = %d, %v", v, err)
	}
	if err := Delete(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if err := Get(ctx, "k", &v); err != ErrorNotFound {
		t.Fatalf("Get after Delete = %v, want ErrorNotFound", err)
	}
}

// Nothing of an earlier Initialize's OpTimeout may carry over.
func TestOpTimeoutZeroKeepsDefaults(t *testing.T) {
	mr := miniredis.RunT(t)
	Initialize(&Config{Prefix: "test", Type: TypeRedis, RedisURL: mr.Addr(), OpTimeout: testOpTimeout})
	if o := redisClient.Options(); !o.ContextTimeoutEnabled || o.DialTimeout != testOpTimeout {
		t.Fatalf("options = %v, %v", o.ContextTimeoutEnabled, o.DialTimeout)
	}
	Finalize()

	setupRedis(t, 0)
	if o := redisClient.Options(); o.ContextTimeoutEnabled || o.DialTimeout != 5*time.Second {
		t.Fatalf("options = %v, %v, want go-redis defaults", o.ContextTimeoutEnabled, o.DialTimeout)
	}
	ctx, cancel := withOpTimeout(context.Background())
	defer cancel()
	if _, ok := ctx.Deadline(); ok {
		t.Fatal("OpTimeout of 0 still sets a deadline")
	}
}

// Past the pool's failure threshold go-redis answers every call with the last
// dial error until its background probe gets through. Redis comes back here
// while such a probe is stuck dialing.
func TestRecoversWhileAProbeIsStuck(t *testing.T) {
	for name, long := range map[string]time.Duration{"OpTimeout": 0, "LongOpTimeout": testLongOpTimeout} {
		t.Run(name, func(t *testing.T) { recoversWhileAProbeIsStuck(t, long) })
	}
}

func recoversWhileAProbeIsStuck(t *testing.T, long time.Duration) {
	mr := miniredis.RunT(t)
	Initialize(&Config{Prefix: "test", Type: TypeRedis, RedisURL: mr.Addr(), PoolSize: 2, OpTimeout: testOpTimeout, LongOpTimeout: long})
	t.Cleanup(Finalize)

	up := make(chan struct{})
	probing := make(chan struct{}, 1)
	opts := *redisClient.Options()
	dialTimeout := opts.DialTimeout
	opts.Dialer = func(ctx context.Context, network, addr string) (net.Conn, error) {
		select {
		case <-up:
			return (&net.Dialer{}).DialContext(ctx, network, addr)
		default:
		}
		// Newer go-redis dials for callers on a background context too, so only
		// the stack tells a probe apart.
		if strings.Contains(string(debug.Stack()), "tryDial") {
			select {
			case probing <- struct{}{}:
			default:
			}
		}
		// A dial into a black hole ends only by its own limits.
		limit := time.NewTimer(dialTimeout)
		defer limit.Stop()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-limit.C:
			return nil, errors.New("dial timeout")
		}
	}
	redisClient.Close()
	redisClient = redis.NewClient(&opts)
	cacheStoreFor(redisClient)

	get := func() error {
		var v int
		return Get(context.Background(), "k", &v)
	}
	// Newer go-redis dials for a caller in the background, 5 attempts of up to
	// DialTimeout each, and counts a failure only after the last one.
	deadline := time.Now().Add(6*dialTimeout + 5*time.Second)
	for stuck := false; !stuck; {
		get()
		select {
		case <-probing:
			stuck = true
		default:
			if time.Now().After(deadline) {
				t.Fatal("no background probe started")
			}
		}
	}
	close(up)

	start := time.Now()
	for {
		err := get()
		// A failed probe sleeps a second before it dials again.
		if took := time.Since(start); took > dialTimeout+time.Second+500*time.Millisecond {
			t.Fatalf("not recovered after %v: %v", took, err)
		}
		if err == ErrorNotFound {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func cacheStoreFor(c *redis.Client) {
	cacheManager = gocache.New[string](redis_store.NewRedis(c))
}
