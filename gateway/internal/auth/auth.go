// Package auth turns an API key into a tenant ID.
package auth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrMissingKey = errors.New("missing API key")
	ErrUnknownKey = errors.New("invalid API key")
)

type Authenticator struct{ Redis *redis.Client }

// Tenant reads "Authorization: Bearer <key>" and returns the tenant it
// belongs to. Redis stores only sha256(key), so a Redis dump can't be used
// to call the API.
func (a *Authenticator) Tenant(ctx context.Context, r *http.Request) (string, error) {
	key, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if key = strings.TrimSpace(key); !ok || key == "" {
		return "", ErrMissingKey
	}
	sum := sha256.Sum256([]byte(key))

	// A key lookup must never stall the request: give up fast if Redis is slow
	// or down (the Redis client would otherwise keep retrying for seconds).
	ctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()

	tenant, err := a.Redis.Get(ctx, "apikey:"+hex.EncodeToString(sum[:])).Result()
	if errors.Is(err, redis.Nil) {
		return "", ErrUnknownKey
	}
	return tenant, err // any other error: Redis is unavailable
}
