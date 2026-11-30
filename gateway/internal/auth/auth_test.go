package auth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func setup(t *testing.T) (*Authenticator, *miniredis.Miniredis, *time.Time) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr(), MaxRetries: -1})
	t.Cleanup(func() { _ = rdb.Close() })
	now := time.Unix(1_800_000_000, 0)
	a := &Authenticator{Redis: rdb, Now: func() time.Time { return now }}
	addKey(mr, "good-key", "acme")
	return a, mr, &now
}

func addKey(mr *miniredis.Miniredis, key, tenant string) {
	sum := sha256.Sum256([]byte(key))
	_ = mr.Set("apikey:"+hex.EncodeToString(sum[:]), tenant)
}

func delKey(mr *miniredis.Miniredis, key string) {
	sum := sha256.Sum256([]byte(key))
	mr.Del("apikey:" + hex.EncodeToString(sum[:]))
}

func tenant(a *Authenticator, key string) (string, error) {
	r := httptest.NewRequest("POST", "/v1/chat/completions", nil)
	if key != "" {
		r.Header.Set("Authorization", "Bearer "+key)
	}
	return a.Tenant(context.Background(), r)
}

func TestKnownKeyKeepsWorkingWhileRedisIsDown(t *testing.T) {
	a, mr, _ := setup(t)
	if got, err := tenant(a, "good-key"); err != nil || got != "acme" {
		t.Fatalf("Redis up: got %q, %v", got, err)
	}

	mr.Close() // Redis outage
	got, err := tenant(a, "good-key")
	if err != nil || got != "acme" {
		t.Fatalf("Redis down, key seen before: want acme, got %q, %v", got, err)
	}
	if a.CacheHits.Load() != 1 {
		t.Fatalf("want 1 cache hit, got %d", a.CacheHits.Load())
	}
}

func TestUnseenKeyIsNotLetInWhileRedisIsDown(t *testing.T) {
	a, mr, _ := setup(t)
	mr.Close()

	_, err := tenant(a, "never-seen-key")
	if err == nil {
		t.Fatal("a key we can't verify must not get in")
	}
	if errors.Is(err, ErrUnknownKey) {
		t.Fatal("should be a Redis error (503), not 'invalid key' (401): we don't know it's invalid")
	}
}

func TestRevokedKeyStaysRevokedDuringOutage(t *testing.T) {
	a, mr, _ := setup(t)
	_, _ = tenant(a, "good-key") // cached

	delKey(mr, "good-key") // revoked while Redis is up
	if _, err := tenant(a, "good-key"); !errors.Is(err, ErrUnknownKey) {
		t.Fatalf("revocation must apply immediately while Redis is up, got %v", err)
	}

	mr.Close()
	if _, err := tenant(a, "good-key"); err == nil {
		t.Fatal("revoked key must not come back from the cache during an outage")
	}
}

func TestRedisIsAlwaysAskedFirst(t *testing.T) {
	a, mr, _ := setup(t)
	_, _ = tenant(a, "good-key") // cached as acme

	addKey(mr, "good-key", "globex") // key moved to another tenant
	if got, _ := tenant(a, "good-key"); got != "globex" {
		t.Fatalf("while Redis is up its answer wins over the cache, got %q", got)
	}
	if a.CacheHits.Load() != 0 {
		t.Fatal("cache must not be used while Redis is up")
	}
}

func TestCacheExpires(t *testing.T) {
	a, mr, now := setup(t)
	_, _ = tenant(a, "good-key")
	mr.Close()

	*now = now.Add(DefaultStaleFor - time.Minute)
	if _, err := tenant(a, "good-key"); err != nil {
		t.Fatalf("just inside StaleFor should still work, got %v", err)
	}
	*now = now.Add(2 * time.Minute)
	if _, err := tenant(a, "good-key"); err == nil {
		t.Fatal("after StaleFor the key must no longer be trusted")
	}
}

func TestMissingAndUnknownKeys(t *testing.T) {
	a, _, _ := setup(t)
	if _, err := tenant(a, ""); !errors.Is(err, ErrMissingKey) {
		t.Fatalf("no header: want ErrMissingKey, got %v", err)
	}
	if _, err := tenant(a, "wrong-key"); !errors.Is(err, ErrUnknownKey) {
		t.Fatalf("unknown key with Redis up: want ErrUnknownKey, got %v", err)
	}
}
