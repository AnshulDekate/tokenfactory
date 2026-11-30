package quota

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// setup starts an in-memory fake Redis with one tenant "t".
func setup(t *testing.T, ratePerMin, burst int) (*Limiter, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr(), PoolSize: 64})
	t.Cleanup(func() { _ = rdb.Close() })
	mr.HSet("tenant:t", "rate_per_min", strconv.Itoa(ratePerMin), "burst", strconv.Itoa(burst))
	return &Limiter{Redis: rdb}, mr
}

func reserve(t *testing.T, l *Limiter, n int) Decision {
	t.Helper()
	d, err := l.Reserve(context.Background(), "t", n)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestReserveUntilEmpty(t *testing.T) {
	l, _ := setup(t, 1, 1000) // refill of 1/min is negligible during the test

	if d := reserve(t, l, 600); !d.Allowed || d.Remaining != 400 {
		t.Fatalf("first reserve: %+v, want allowed with 400 left", d)
	}
	d := reserve(t, l, 600)
	if d.Allowed {
		t.Fatalf("second reserve should be denied, got %+v", d)
	}
	if d.RetryAfter <= 0 {
		t.Fatalf("denied reserve should say how long to wait, got %v", d.RetryAfter)
	}
}

func TestSettleRefundsUnusedTokens(t *testing.T) {
	l, _ := setup(t, 1, 1000)

	reserve(t, l, 600)                              // 400 left
	if err := l.Settle("t", 600, 100); err != nil { // used only 100: refund 500
		t.Fatal(err)
	}
	if d := reserve(t, l, 900); !d.Allowed || d.Remaining != 0 {
		t.Fatalf("after refund 900 should fit exactly, got %+v", d)
	}
}

func TestSettleNeverExceedsBurst(t *testing.T) {
	l, _ := setup(t, 1, 1000)

	reserve(t, l, 10)
	_ = l.Settle("t", 10_000, 0) // a bogus huge refund
	if d := reserve(t, l, 1001); d.Allowed {
		t.Fatalf("bucket must never hold more than burst, got %+v", d)
	}
}

func TestRequestBiggerThanBurstIsTooLarge(t *testing.T) {
	l, _ := setup(t, 600, 1000)
	if d := reserve(t, l, 1001); d.Allowed || !d.TooLarge {
		t.Fatalf("want TooLarge, got %+v", d)
	}
}

func TestTenantWithoutLimits(t *testing.T) {
	l, _ := setup(t, 600, 1000)
	d, err := l.Reserve(context.Background(), "nobody", 10)
	if err != nil || d.Allowed || !d.NoQuota {
		t.Fatalf("want NoQuota, got %+v err=%v", d, err)
	}
}

func TestBucketRefillsOverTime(t *testing.T) {
	l, mr := setup(t, 600, 1000) // 600/min = 10 tokens per second

	reserve(t, l, 1000) // empty it
	if d := reserve(t, l, 100); d.Allowed {
		t.Fatal("bucket should be empty")
	}
	// Pretend the last update was 10 seconds ago → 100 tokens refilled.
	ts, _ := strconv.ParseInt(mr.HGet("quota:t", "ts"), 10, 64)
	mr.HSet("quota:t", "ts", strconv.FormatInt(ts-10_000, 10))

	if d := reserve(t, l, 100); !d.Allowed {
		t.Fatalf("after 10s at 10 tokens/s, 100 should fit; got %+v", d)
	}
}

// The reason reserve-then-settle exists: many requests at the same moment
// must not all pass the check before any of them has paid.
func TestNoOvershootUnderConcurrency(t *testing.T) {
	l, _ := setup(t, 1, 1000)

	const requests, each = 50, 100
	var allowed atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range requests {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start // release all goroutines at once
			d, err := l.Reserve(context.Background(), "t", each)
			if err == nil && d.Allowed {
				allowed.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if got := allowed.Load(); got != 1000/each {
		t.Fatalf("allowed %d of %d concurrent requests, want exactly %d (budget 1000, %d each)",
			got, requests, 1000/each, each)
	}
}

// A request served without a reservation (quota fail-open) settles with
// reserved = 0: that charges its real usage, and can never give credit.
func TestSettleWithoutReservationCharges(t *testing.T) {
	l, _ := setup(t, 1, 1000)
	if err := l.Settle("t", 0, 300); err != nil {
		t.Fatal(err)
	}
	if d := reserve(t, l, 701); d.Allowed {
		t.Fatalf("300 were charged, so only 700 should be left; got %+v", d)
	}
	if d := reserve(t, l, 700); !d.Allowed || d.Remaining != 0 {
		t.Fatalf("exactly 700 should fit, got %+v", d)
	}
}

func TestFullRefundRestoresBucket(t *testing.T) {
	// e.g. the model call failed before generating anything: actual = 0.
	l, _ := setup(t, 1, 1000)
	reserve(t, l, 1000)
	if err := l.Settle("t", 1000, 0); err != nil {
		t.Fatal(err)
	}
	if d := reserve(t, l, 1000); !d.Allowed {
		t.Fatalf("full refund should restore the bucket, got %+v", d)
	}
}
