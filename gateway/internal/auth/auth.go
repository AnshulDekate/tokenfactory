// Package auth turns an API key into a tenant ID.
package auth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrMissingKey = errors.New("missing API key")
	ErrUnknownKey = errors.New("invalid API key")
)

// DefaultStaleFor is how long a key that Redis confirmed stays usable while
// Redis is down.
const DefaultStaleFor = time.Hour

// Authenticator looks keys up in Redis. It also remembers every key Redis
// confirmed, but uses that memory only when Redis can't be reached
// ("stale-if-error"): while Redis is up, every request is checked there, so
// revoking a key takes effect immediately.
type Authenticator struct {
	Redis    *redis.Client
	StaleFor time.Duration    // 0 means DefaultStaleFor
	Now      func() time.Time // for tests; nil means time.Now

	CacheHits atomic.Int64 // requests let in from memory during a Redis outage

	mu    sync.Mutex
	known map[string]cached // sha256(key) hex -> tenant; only keys Redis confirmed
}

type cached struct {
	tenant string
	seen   time.Time // last time Redis confirmed this key
}

// Tenant reads "Authorization: Bearer <key>" and returns the tenant it
// belongs to. Redis stores only sha256(key), so a Redis dump can't be used
// to call the API; the in-memory cache holds only hashes too.
func (a *Authenticator) Tenant(ctx context.Context, r *http.Request) (string, error) {
	key, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if key = strings.TrimSpace(key); !ok || key == "" {
		return "", ErrMissingKey
	}
	sum := sha256.Sum256([]byte(key))
	hash := hex.EncodeToString(sum[:])

	// A key lookup must never stall the request: give up fast if Redis is slow
	// or down (the Redis client would otherwise keep retrying for seconds).
	ctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()

	tenant, err := a.Redis.Get(ctx, "apikey:"+hash).Result()
	switch {
	case err == nil:
		a.remember(hash, tenant)
		return tenant, nil
	case errors.Is(err, redis.Nil):
		a.forget(hash) // revoked: must not work during a later outage either
		return "", ErrUnknownKey
	}

	// Redis is unavailable. Let in keys it confirmed recently; anything else
	// gets the error (503): we can't tell a valid key from a made-up one.
	if tenant, ok := a.recall(hash); ok {
		a.CacheHits.Add(1)
		return tenant, nil
	}
	return "", err
}

func (a *Authenticator) remember(hash, tenant string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.known == nil {
		a.known = map[string]cached{}
	}
	a.known[hash] = cached{tenant: tenant, seen: a.now()}
}

func (a *Authenticator) forget(hash string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.known, hash)
}

func (a *Authenticator) recall(hash string) (string, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	c, ok := a.known[hash]
	if !ok {
		return "", false
	}
	staleFor := a.StaleFor
	if staleFor == 0 {
		staleFor = DefaultStaleFor
	}
	if a.now().Sub(c.seen) > staleFor {
		delete(a.known, hash)
		return "", false
	}
	return c.tenant, true
}

func (a *Authenticator) now() time.Time {
	if a.Now != nil {
		return a.Now()
	}
	return time.Now()
}
