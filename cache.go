// Package cache abstracts localcache and redis in a same interface
package cache

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"sync"
	"time"

	"github.com/dgraph-io/ristretto"
	"github.com/eko/gocache/lib/v4/cache"
	"github.com/eko/gocache/lib/v4/store"
	redis_store "github.com/eko/gocache/store/redis/v4"
	ristretto_store "github.com/eko/gocache/store/ristretto/v4"
	"github.com/redis/go-redis/v9"
)

var cacheManager *cache.Cache[string]
var keyPrefix string
var cacheType Type
var redisClient *redis.Client
var localCache *ristretto.Cache
var localNX sync.Mutex
var opTimeout, longOpTimeout, detachTimeout time.Duration
var poolSize uint32

const defaultPrefix = "default"

// Type defines all available cache types
type Type int

const (
	TypeLocal Type = iota
	TypeRedis
)

type Config struct {
	Prefix   string
	Type     Type
	RedisURL string
	PoolSize int

	// OpTimeout bounds one cache operation on redis as a whole: waiting for a
	// connection, dialing, the handshake, the command and its retries. 0 leaves
	// go-redis's own per-step timeouts. Local caches ignore it.
	OpTimeout time.Duration

	// LongOpTimeout bounds instead the operations whose context went through
	// WithLongOpTimeout, for callers that would rather wait than lose the write,
	// such as a login lockout. 0 gives them OpTimeout too. It must not be shorter
	// than OpTimeout, and needs OpTimeout set.
	LongOpTimeout time.Duration
}

func Initialize(c *Config) {
	if c == nil {
		c = &Config{
			Prefix: defaultPrefix,
		}
	}

	var cacheStore store.StoreInterface
	opTimeout, longOpTimeout, detachTimeout = 0, 0, 0
	if c.LongOpTimeout != 0 && (c.OpTimeout <= 0 || c.LongOpTimeout < c.OpTimeout) {
		panic(fmt.Errorf("cache: LongOpTimeout %v needs an OpTimeout no longer than it, got %v", c.LongOpTimeout, c.OpTimeout))
	}

	switch c.Type {
	case TypeLocal:
		// TODO let user customize parameters
		ristrettoCache, err := ristretto.NewCache(&ristretto.Config{
			NumCounters: 1e6,
			MaxCost:     1 << 30,
			BufferItems: 64,
		})
		if err != nil {
			panic(err)
		}
		localCache = ristrettoCache
		cacheStore = ristretto_store.NewRistretto(ristrettoCache)
	case TypeRedis:
		if len(c.RedisURL) == 0 {
			panic(fmt.Errorf("initialization with redis needs redis url"))
		}
		opts := &redis.Options{
			Addr:     c.RedisURL,
			PoolSize: c.PoolSize,
		}
		if c.OpTimeout > 0 {
			opTimeout = c.OpTimeout
			longOpTimeout = max(c.LongOpTimeout, c.OpTimeout)
			detachTimeout = max(minDetachTimeout, longOpTimeout)
			opts.ContextTimeoutEnabled = true
			// go-redis redials in the background once the pool has failed often
			// enough, outside any caller's context; DialTimeout is what bounds it.
			// A dial for a caller is bounded by its context as well, so the
			// longest operation sets it: a shorter one would fail long operations
			// on a slow network.
			opts.DialTimeout = longOpTimeout
		}
		redisClient = redis.NewClient(opts)
		poolSize = uint32(redisClient.Options().PoolSize) // go-redis fills in its default
		cacheStore = redis_store.NewRedis(redisClient)
	default:
		panic(fmt.Errorf("unknown cache type"))

	}
	cacheManager = cache.New[string](cacheStore)
	keyPrefix = c.Prefix
	cacheType = c.Type
}

func Finalize() {
	if redisClient != nil {
		redisClient.Close()
		redisClient = nil
	}
}

func compose(key string) string {
	return keyPrefix + ":" + key
}

type longOpKey struct{}

// WithLongOpTimeout makes the cache operations under ctx wait up to
// Config.LongOpTimeout instead of Config.OpTimeout. ctx's own deadline still
// applies.
func WithLongOpTimeout(ctx context.Context) context.Context {
	return context.WithValue(ctx, longOpKey{}, true)
}

func withOpTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if opTimeout <= 0 {
		return ctx, func() {}
	}
	if long, _ := ctx.Value(longOpKey{}).(bool); long {
		return context.WithTimeout(ctx, longOpTimeout)
	}
	return context.WithTimeout(ctx, opTimeout)
}

// minDetachTimeout is how long a Redis command may at least go on after its
// caller stopped waiting.
const minDetachTimeout = time.Second

type result[T any] struct {
	v   T
	err error
}

// run calls fn on Redis. The caller waits OpTimeout (LongOpTimeout under
// WithLongOpTimeout) or until ctx ends.
//
// fn goes on in the background for up to detachTimeout, ctx's cancellation
// aside, only when it likely sets up a new connection: the pool holds no idle
// connection and is not full. A connection that a slow network keeps from
// finishing its handshake within OpTimeout is then still set up and pooled,
// instead of being thrown away on every try: after a stall, on a link of 20ms
// or more, that was the difference between recovering and failing every
// operation. So a write the caller saw time out may still reach
// Redis up to detachTimeout later.
//
// Otherwise fn runs under the caller's bound itself. With an idle connection,
// the background would only cost a goroutine and its context, which a busy CPU
// felt on a healthy Redis. On a full pool, fn waits for a connection in use; in
// the background it would hold its place in that queue, and then a connection,
// up to detachTimeout after its caller gave up, so on a slow Redis with traffic
// enough the queue grew until even LongOpTimeout ran out waiting.
func run[T any](ctx context.Context, fn func(context.Context) (T, error)) (T, error) {
	if opTimeout <= 0 {
		return fn(ctx)
	}
	wait, cancel := withOpTimeout(ctx)
	defer cancel()
	if c := redisClient; c != nil {
		if s := c.PoolStats(); s.IdleConns > 0 || s.TotalConns >= poolSize {
			return fn(wait)
		}
	}
	done := make(chan result[T], 1) // a late fn must not block
	go func() {
		bg, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachTimeout)
		defer cancel()
		v, err := fn(bg)
		done <- result[T]{v, err}
	}()
	select {
	case r := <-done:
		return r.v, r.err
	case <-wait.Done():
		var zero T
		return zero, wait.Err()
	}
}

func marshal(val interface{}) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(val); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func unmarshal(data []byte, container interface{}) error {
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(container); err != nil {
		return fmt.Errorf("%w: %w", ErrorDecode, err)
	}
	return nil
}

func Set(ctx context.Context, key string, value interface{}) error {
	data, err := marshal(value)
	if err != nil {
		return err
	}
	m := cacheManager
	_, err = run(ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, m.Set(ctx, compose(key), string(data))
	})
	return err
}

func SetWithTTL(ctx context.Context, key string, value interface{}, ttl time.Duration) error {
	data, err := marshal(value)
	if err != nil {
		return err
	}
	m := cacheManager
	_, err = run(ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, m.Set(ctx, compose(key), string(data), store.WithExpiration(ttl))
	})
	return err
}

// SetNXWithTTL writes the key only if it does not exist, and reports whether it
// did. With concurrent callers exactly one of them writes.
//
// An error leaves it unknown: a write that timed out may still reach Redis. So,
// rarely, does a false: go-redis may send a command again after losing the
// connection, and then finds its own write. A caller that must know stores a
// value of its own and reads it back.
func SetNXWithTTL(ctx context.Context, key string, value interface{}, ttl time.Duration) (bool, error) {
	data, err := marshal(value)
	if err != nil {
		return false, err
	}
	if cacheType == TypeRedis && redisClient != nil {
		c := redisClient
		return run(ctx, func(ctx context.Context) (bool, error) {
			return c.SetNX(ctx, compose(key), string(data), ttl).Result()
		})
	}

	localNX.Lock()
	defer localNX.Unlock()
	localCache.Wait() // a plain Set just before is applied later too
	if _, found := localCache.Get(compose(key)); found {
		return false, nil
	}
	if err := cacheManager.Set(ctx, compose(key), string(data), store.WithExpiration(ttl)); err != nil {
		return false, err
	}
	localCache.Wait() // ristretto applies writes later; the next caller must see this one
	return true, nil
}

func MSetWithTTL(ctx context.Context, values map[string]interface{}, ttl time.Duration) error {
	if len(values) == 0 {
		return nil
	}

	encoded := make(map[string]string, len(values))
	for key, value := range values {
		data, err := marshal(value)
		if err != nil {
			return fmt.Errorf("marshal failed for key %s: %w", key, err)
		}
		encoded[key] = string(data)
	}

	if cacheType == TypeRedis && redisClient != nil {
		c := redisClient
		_, err := run(ctx, func(ctx context.Context) ([]redis.Cmder, error) {
			return c.Pipelined(ctx, func(pipe redis.Pipeliner) error {
				for key, data := range encoded {
					pipe.Set(ctx, compose(key), data, ttl)
				}
				return nil
			})
		})
		return err
	}

	for key, data := range encoded {
		if err := cacheManager.Set(ctx, compose(key), data, store.WithExpiration(ttl)); err != nil {
			return err
		}
	}
	return nil
}

func Get(ctx context.Context, key string, container interface{}) error {
	m := cacheManager
	data, err := run(ctx, func(ctx context.Context) (string, error) {
		return m.Get(ctx, compose(key))
	})
	if err != nil && err.Error() == store.NOT_FOUND_ERR {
		return ErrorNotFound
	} else if err != nil {
		return err
	}
	return unmarshal([]byte(data), container)
}

func Delete(ctx context.Context, key string) error {
	m := cacheManager
	_, err := run(ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, m.Delete(ctx, compose(key))
	})
	return err
}

// MGet retrieves multiple values of the same type from the cache in a single operation.
// For Redis backend, this uses a single MGET call for efficiency.
// For local cache, this falls back to sequential Get calls.
// Returns a slice of values in the same order as the input keys.
// Keys not found in cache will have the zero value for T at their position.
// If any error other than ErrorNotFound occurs, the entire operation fails.
func MGet[T any](ctx context.Context, keys []string) ([]T, error) {
	if len(keys) == 0 {
		return []T{}, nil
	}

	if cacheType == TypeRedis && redisClient != nil {
		return mgetRedis[T](ctx, keys)
	}

	// Fallback for local cache: sequential gets
	results := make([]T, len(keys))
	for i, key := range keys {
		var val T
		if err := Get(ctx, key, &val); err == nil {
			results[i] = val
		} else if err == ErrorNotFound {
			// Keep zero value for T
		} else {
			return nil, err
		}
	}

	return results, nil
}

func mgetRedis[T any](ctx context.Context, keys []string) ([]T, error) {
	// Compose keys with prefix
	composedKeys := make([]string, len(keys))
	for i, key := range keys {
		composedKeys[i] = compose(key)
	}

	c := redisClient
	vals, err := run(ctx, func(ctx context.Context) ([]interface{}, error) {
		return c.MGet(ctx, composedKeys...).Result()
	})
	if err != nil {
		return nil, err
	}

	// Process results in order
	results := make([]T, len(keys))
	for i, val := range vals {
		if val == nil {
			// Key not found, keep zero value for T
			continue
		}

		// val is the raw string stored in Redis
		strVal, ok := val.(string)
		if !ok {
			return nil, fmt.Errorf("unexpected value type for key %s: %T", keys[i], val)
		}

		if err := unmarshal([]byte(strVal), &results[i]); err != nil {
			return nil, fmt.Errorf("unmarshal failed for key %s: %w", keys[i], err)
		}
	}

	return results, nil
}
