// Package redisbreaker is a circuit breaker for the Redis client. Once Redis
// is unreachable, commands fail instantly instead of each one waiting for a
// timeout, so the gateway's fallbacks (auth cache, quota fail-open) cost
// nothing during an outage.
//
//	closed    → commands go to Redis; a connection error or timeout opens it
//	open      → every command fails at once with ErrOpen, for Cooldown
//	half-open → after Cooldown, one probe command goes through:
//	            success closes it, failure opens it again
package redisbreaker

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

var ErrOpen = errors.New("redis circuit open: Redis was unreachable moments ago")

type Breaker struct {
	Cooldown time.Duration    // how long to skip Redis after a failure
	Now      func() time.Time // for tests; nil means time.Now

	mu        sync.Mutex
	openUntil time.Time // zero: closed
	probing   bool      // a half-open probe is in flight
}

func New(cooldown time.Duration) *Breaker { return &Breaker{Cooldown: cooldown} }

// IsOpen reports whether commands are currently being short-circuited.
func (b *Breaker) IsOpen() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return !b.openUntil.IsZero()
}

// allow decides whether a command may go to Redis now. probe is true when it
// is the single half-open trial.
func (b *Breaker) allow() (ok, probe bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch {
	case b.openUntil.IsZero():
		return true, false // closed
	case b.now().Before(b.openUntil) || b.probing:
		return false, false // open, or someone else is already probing
	default:
		b.probing = true
		return true, true // half-open: this one tries
	}
}

func (b *Breaker) record(err error, probe bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if probe {
		b.probing = false
	}
	switch {
	case isAnswer(err): // Redis answered: it's up
		if !b.openUntil.IsZero() {
			slog.Info("Redis reachable again; circuit closed")
		}
		b.openUntil = time.Time{}
	case errors.Is(err, context.Canceled):
		// The caller gave up (e.g. client disconnected): says nothing about Redis.
	default: // connection error or timeout
		if b.openUntil.IsZero() {
			slog.Warn("Redis unreachable; circuit open", "cooldown", b.Cooldown, "err", err)
		}
		b.openUntil = b.now().Add(b.Cooldown)
	}
}

// isAnswer: Redis replied, even if the reply is "no such key" or a script
// error. Those must never trip the breaker.
func isAnswer(err error) bool {
	if err == nil || errors.Is(err, redis.Nil) {
		return true
	}
	var reply redis.Error
	if errors.As(err, &reply) {
		var netErr net.Error
		return !errors.As(err, &netErr) // a net error can also look like a reply
	}
	return false
}

func (b *Breaker) now() time.Time {
	if b.Now != nil {
		return b.Now()
	}
	return time.Now()
}

// go-redis hook: wraps every command and pipeline on the client.
//
// A command let through marks its context. go-redis runs connection setup
// (HELLO, CLIENT SETINFO) as commands nested inside the command that needed the
// connection, with the same context; the mark lets them through, so they are
// judged as part of that call instead of being blocked by it (a half-open
// probe would otherwise block its own HELLO).

type admittedKey struct{}

func admitted(ctx context.Context) bool { return ctx.Value(admittedKey{}) != nil }

func (b *Breaker) DialHook(next redis.DialHook) redis.DialHook { return next }

func (b *Breaker) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if admitted(ctx) {
			return next(ctx, cmd)
		}
		ok, probe := b.allow()
		if !ok {
			cmd.SetErr(ErrOpen)
			return ErrOpen
		}
		err := next(context.WithValue(ctx, admittedKey{}, true), cmd)
		b.record(err, probe)
		return err
	}
}

func (b *Breaker) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if admitted(ctx) {
			return next(ctx, cmds)
		}
		ok, probe := b.allow()
		if !ok {
			for _, c := range cmds {
				c.SetErr(ErrOpen)
			}
			return ErrOpen
		}
		err := next(context.WithValue(ctx, admittedKey{}, true), cmds)
		b.record(err, probe)
		return err
	}
}
