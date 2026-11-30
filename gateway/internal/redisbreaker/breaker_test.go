package redisbreaker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func setup(t *testing.T) (*Breaker, *redis.Client, *miniredis.Miniredis, *time.Time) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr(), MaxRetries: -1})
	t.Cleanup(func() { _ = rdb.Close() })
	now := time.Unix(1_800_000_000, 0)
	b := &Breaker{Cooldown: 5 * time.Second, Now: func() time.Time { return now }}
	rdb.AddHook(b)
	return b, rdb, mr, &now
}

var ctx = context.Background()

func TestRedisAnswersNeverOpenIt(t *testing.T) {
	b, rdb, mr, _ := setup(t)
	if err := rdb.Get(ctx, "missing").Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("want redis.Nil, got %v", err)
	}
	_ = mr.Set("text", "abc")
	if err := rdb.Incr(ctx, "text").Err(); err == nil {
		t.Fatal("INCR on text should be an error reply")
	}
	if b.IsOpen() {
		t.Fatal("'no such key' and error replies mean Redis is up: must stay closed")
	}
}

func TestOutageFailsFastAfterFirstError(t *testing.T) {
	b, rdb, mr, _ := setup(t)
	mr.Close()

	if err := rdb.Get(ctx, "k").Err(); err == nil || errors.Is(err, ErrOpen) {
		t.Fatalf("first call should really try Redis and fail, got %v", err)
	}
	if !b.IsOpen() {
		t.Fatal("a connection error must open the circuit")
	}

	start := time.Now()
	for range 100 {
		if err := rdb.Get(ctx, "k").Err(); !errors.Is(err, ErrOpen) {
			t.Fatalf("want ErrOpen while open, got %v", err)
		}
	}
	if d := time.Since(start); d > 50*time.Millisecond {
		t.Fatalf("100 calls while open took %v: they must not wait for Redis", d)
	}
}

func TestProbeClosesItWhenRedisIsBack(t *testing.T) {
	b, rdb, mr, now := setup(t)
	mr.Close()
	_ = rdb.Get(ctx, "k").Err() // opens

	*now = now.Add(4 * time.Second)
	if err := rdb.Get(ctx, "k").Err(); !errors.Is(err, ErrOpen) {
		t.Fatalf("still within cooldown: want ErrOpen, got %v", err)
	}

	if err := mr.Restart(); err != nil {
		t.Fatal(err)
	}
	*now = now.Add(2 * time.Second) // past the 5 s cooldown
	if err := rdb.Set(ctx, "k", "v", 0).Err(); err != nil {
		t.Fatalf("probe should reach the restarted Redis, got %v", err)
	}
	if b.IsOpen() {
		t.Fatal("a successful probe must close the circuit")
	}
}

func TestFailedProbeReopens(t *testing.T) {
	b, rdb, mr, now := setup(t)
	mr.Close()
	_ = rdb.Get(ctx, "k").Err()

	*now = now.Add(6 * time.Second)
	if err := rdb.Get(ctx, "k").Err(); err == nil || errors.Is(err, ErrOpen) {
		t.Fatalf("after cooldown one probe should really try, got %v", err)
	}
	if err := rdb.Get(ctx, "k").Err(); !errors.Is(err, ErrOpen) {
		t.Fatalf("failed probe must reopen for another cooldown, got %v", err)
	}
	if !b.IsOpen() {
		t.Fatal("should be open")
	}
}

func TestOnlyOneProbeAtATime(t *testing.T) {
	b, rdb, mr, now := setup(t)
	mr.Close()
	_ = rdb.Get(ctx, "k").Err()
	*now = now.Add(6 * time.Second)

	if ok, probe := b.allow(); !ok || !probe {
		t.Fatal("first caller after cooldown should be the probe")
	}
	if ok, _ := b.allow(); ok {
		t.Fatal("while the probe is in flight, everyone else must still fail fast")
	}
}

func TestCallerCancellationDoesNotOpenIt(t *testing.T) {
	b, _, _, _ := setup(t)
	b.record(context.Canceled, false)
	if b.IsOpen() {
		t.Fatal("a client that gave up says nothing about Redis")
	}
}
