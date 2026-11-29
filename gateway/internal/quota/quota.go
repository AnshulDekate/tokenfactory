// Package quota enforces per-tenant token limits with reserve-then-settle:
// reserve the worst case before calling the model, then settle to what was
// really used. Redis is only used to BLOCK requests; bills come from metering.
package quota

import (
	"context"
	_ "embed"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

//go:embed bucket.lua
var bucketLua string

var bucket = redis.NewScript(bucketLua)

type Limiter struct{ Redis *redis.Client }

// Decision is the answer to "may this request go ahead?".
type Decision struct {
	Allowed    bool
	RetryAfter time.Duration // when not allowed: how long until enough tokens refill
	TooLarge   bool          // the request alone is bigger than the tenant's whole bucket
	NoQuota    bool          // tenant has no limits configured
	Remaining  int           // tokens left in the bucket afterwards
}

// Reserve tries to take n tokens from the tenant's bucket.
func (l *Limiter) Reserve(ctx context.Context, tenant string, n int) (Decision, error) {
	ctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()

	res, err := l.run(ctx, tenant, "reserve", n)
	if err != nil {
		return Decision{}, err
	}
	d := Decision{Remaining: int(res[2])}
	switch res[0] {
	case 1:
		d.Allowed = true
	case 0:
		d.RetryAfter = time.Duration(res[1]) * time.Millisecond
	case -1:
		d.NoQuota = true
	case -2:
		d.TooLarge = true
	}
	return d, nil
}

// Settle gives back what was reserved but not used (or takes more if the
// request used more). It deliberately ignores the request's context: the
// client may already be gone, and the refund must still happen.
func (l *Limiter) Settle(tenant string, reserved, actual int) error {
	if reserved == actual {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := l.run(ctx, tenant, "settle", reserved-actual)
	return err
}

func (l *Limiter) run(ctx context.Context, tenant, mode string, n int) ([]int64, error) {
	keys := []string{"quota:" + tenant, "tenant:" + tenant}
	v, err := bucket.Run(ctx, l.Redis, keys, mode, n).Int64Slice()
	if err != nil {
		return nil, fmt.Errorf("quota %s for %s: %w", mode, tenant, err)
	}
	return v, nil
}
