package lock

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// LeaderLock coordinates single-leader job dispatching across scheduler replicas.
type LeaderLock interface {
	Acquire(ctx context.Context, holderID string, ttl time.Duration) (bool, error)
	Renew(ctx context.Context, holderID string, ttl time.Duration) (bool, error)
	Release(ctx context.Context, holderID string) error
	Holder(ctx context.Context) (string, error)
}

// MemoryLock is a thread-safe lease lock for local execution and multi-instance tests.
type MemoryLock struct {
	mu        sync.Mutex
	holder    string
	expiresAt time.Time
	now       func() time.Time
}

func NewMemoryLock() *MemoryLock {
	return &MemoryLock{now: time.Now}
}

func (m *MemoryLock) Acquire(_ context.Context, holderID string, ttl time.Duration) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	if m.holder == "" || now.After(m.expiresAt) || m.holder == holderID {
		m.holder = holderID
		m.expiresAt = now.Add(ttl)
		return true, nil
	}
	return false, nil
}

func (m *MemoryLock) Renew(_ context.Context, holderID string, ttl time.Duration) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	if m.holder != holderID || now.After(m.expiresAt) {
		return false, nil
	}
	m.expiresAt = now.Add(ttl)
	return true, nil
}

func (m *MemoryLock) Release(_ context.Context, holderID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.holder == holderID {
		m.holder = ""
		m.expiresAt = time.Time{}
	}
	return nil
}

func (m *MemoryLock) Holder(_ context.Context) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.holder != "" && m.now().After(m.expiresAt) {
		m.holder = ""
	}
	return m.holder, nil
}

var (
	redisRenewScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("PEXPIRE", KEYS[1], ARGV[2])
end
return 0
`)
	redisReleaseScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("DEL", KEYS[1])
end
return 0
`)
)

// RedisLock implements LeaderLock using atomic Redis SET NX PX and Lua compare-and-swap scripts.
type RedisLock struct {
	client *redis.Client
	key    string
}

// NewRedisLock connects to Redis and returns a distributed LeaderLock.
func NewRedisLock(ctx context.Context, addr, password, key string) (*RedisLock, error) {
	if key == "" {
		key = "scheduler:leader-lock"
	}
	cli := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: password,
	})
	if err := cli.Ping(ctx).Err(); err != nil {
		_ = cli.Close()
		return nil, fmt.Errorf("ping redis: %w", err)
	}
	return &RedisLock{client: cli, key: key}, nil
}

func (r *RedisLock) Close() error {
	return r.client.Close()
}

func (r *RedisLock) Acquire(ctx context.Context, holderID string, ttl time.Duration) (bool, error) {
	return r.client.SetNX(ctx, r.key, holderID, ttl).Result()
}

func (r *RedisLock) Renew(ctx context.Context, holderID string, ttl time.Duration) (bool, error) {
	res, err := redisRenewScript.Run(ctx, r.client, []string{r.key}, holderID, ttl.Milliseconds()).Int()
	if err != nil {
		return false, err
	}
	return res == 1, nil
}

func (r *RedisLock) Release(ctx context.Context, holderID string) error {
	return redisReleaseScript.Run(ctx, r.client, []string{r.key}, holderID).Err()
}

func (r *RedisLock) Holder(ctx context.Context) (string, error) {
	val, err := r.client.Get(ctx, r.key).Result()
	if err == redis.Nil {
		return "", nil
	}
	return val, err
}
