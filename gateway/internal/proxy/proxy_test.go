package proxy

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/AnshulDekate/tokenfactory/gateway/internal/auth"
	"github.com/AnshulDekate/tokenfactory/gateway/internal/quota"
	"github.com/AnshulDekate/tokenfactory/gateway/internal/redisbreaker"
	"github.com/AnshulDekate/tokenfactory/gateway/internal/router"
)

// captureSink keeps every usage event, like the Kafka sink would send them.
type captureSink struct {
	mu     sync.Mutex
	events []Usage
}

func (c *captureSink) Record(u Usage) { c.mu.Lock(); c.events = append(c.events, u); c.mu.Unlock() }
func (c *captureSink) all() []Usage {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]Usage(nil), c.events...)
}

// The model always reports 7 prompt + 3 completion tokens.
func fakeModel(t *testing.T) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"x","object":"chat.completion","model":"backend-id",
			"choices":[{"index":0,"message":{"role":"assistant","content":"hi there friend"},"finish_reason":"stop"}],
			"usage":{"prompt_tokens":7,"completion_tokens":3,"total_tokens":10}}`))
	}))
	t.Cleanup(srv.Close)
	return srv
}

type env struct {
	h    *Handler
	mr   *miniredis.Miniredis
	sink *captureSink
}

func setup(t *testing.T, failOpen bool) env {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr(), MaxRetries: -1})
	rdb.AddHook(redisbreaker.New(5 * time.Second)) // as in main.go
	t.Cleanup(func() { _ = rdb.Close() })

	sum := sha256.Sum256([]byte("key-acme"))
	_ = mr.Set("apikey:"+hex.EncodeToString(sum[:]), "acme")
	mr.HSet("tenant:acme", "rate_per_min", "1", "burst", "1000") // ~no refill during the test

	model := fakeModel(t)
	sink := &captureSink{}
	h := &Handler{
		Auth:  &auth.Authenticator{Redis: rdb},
		Quota: &quota.Limiter{Redis: rdb},
		Router: router.Static{"m": {Name: "m", URL: model.URL, ModelID: "backend-id", Ready: true,
			InputMicrosPer1K: 100, OutputMicrosPer1K: 400}},
		Client:           NewUpstreamClient(),
		Sink:             sink,
		QuotaFailOpen:    failOpen,
		DefaultMaxTokens: 50,
		MaxTokensLimit:   100,
	}
	return env{h: h, mr: mr, sink: sink}
}

func (e env) call(key string) *httptest.ResponseRecorder {
	body := `{"model":"m","max_tokens":50,"messages":[{"role":"user","content":"hello"}]}`
	r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+key)
	w := httptest.NewRecorder()
	e.h.ChatCompletions(w, r)
	return w
}

func (e env) bucket(t *testing.T) int {
	t.Helper()
	n, err := strconv.ParseFloat(e.mr.HGet("quota:acme", "tokens"), 64)
	if err != nil {
		t.Fatalf("read bucket: %v", err)
	}
	return int(n)
}

func TestRedisUpChargesTheBucketExactly(t *testing.T) {
	e := setup(t, true)
	if w := e.call("key-acme"); w.Code != 200 {
		t.Fatalf("want 200, got %d: %s", w.Code, w.Body)
	}
	// Reserved 1 + 50, settled to the model's 7 + 3 = 10.
	if got := e.bucket(t); got != 990 {
		t.Fatalf("bucket: want 1000 - 10 = 990, got %d", got)
	}
	ev := e.sink.all()
	if len(ev) != 1 || !ev[0].QuotaChecked || ev[0].PromptTokens != 7 || ev[0].CompletionTokens != 3 {
		t.Fatalf("usage event: %+v", ev)
	}
}

func TestFailOpenServesAndBillsWhileRedisIsDown(t *testing.T) {
	e := setup(t, true)
	e.call("key-acme") // key confirmed → in the auth cache; bucket now 990
	before := e.bucket(t)

	e.mr.Close() // Redis outage
	w := e.call("key-acme")
	if w.Code != 200 {
		t.Fatalf("fail-open: want 200 while Redis is down, got %d: %s", w.Code, w.Body)
	}
	if w.Header().Get("X-RateLimit-Remaining-Tokens") != "" {
		t.Fatal("no quota was checked, so no remaining-tokens header")
	}

	// Billing: the request is still recorded with the model's exact usage.
	ev := e.sink.all()
	last := ev[len(ev)-1]
	if len(ev) != 2 || last.QuotaChecked || last.Reserved != 0 || last.PromptTokens != 7 || last.CompletionTokens != 3 {
		t.Fatalf("outage request must be billed exactly and marked unchecked: %+v", last)
	}

	// No settle happened: when Redis returns, the bucket is untouched
	// (a refund for tokens never reserved would have been free credit).
	if err := e.mr.Restart(); err != nil {
		t.Fatal(err)
	}
	if got := e.bucket(t); got != before {
		t.Fatalf("bucket changed during the outage: %d -> %d", before, got)
	}
}

func TestFailClosedRefusesWhileRedisIsDown(t *testing.T) {
	e := setup(t, false)
	e.call("key-acme") // auth cache warm, so auth passes; the quota check is what fails
	e.mr.Close()

	if w := e.call("key-acme"); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("fail-closed: want 503, got %d", w.Code)
	}
	if n := len(e.sink.all()); n != 1 {
		t.Fatalf("a refused request must not be billed; events: %d", n)
	}
}

func TestUnverifiableKeyIsRefusedWhileRedisIsDown(t *testing.T) {
	e := setup(t, true)
	e.mr.Close()
	if w := e.call("key-acme"); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("key never confirmed: want 503 even in fail-open mode, got %d", w.Code)
	}
	if len(e.sink.all()) != 0 {
		t.Fatal("nothing served, nothing billed")
	}
}

// With the circuit breaker, only the first request of an outage waits for
// Redis; the rest fall back to the auth cache and fail-open quota at once.
func TestRequestsStayFastDuringOutage(t *testing.T) {
	e := setup(t, true)
	e.call("key-acme") // warm the auth cache
	e.mr.Close()
	e.call("key-acme") // the first one notices the outage and opens the circuit

	start := time.Now()
	for range 20 {
		if w := e.call("key-acme"); w.Code != 200 {
			t.Fatalf("want 200 during outage, got %d", w.Code)
		}
	}
	d := time.Since(start) / 20
	t.Logf("per request during the outage: %v", d)
	if d > 50*time.Millisecond {
		t.Fatalf("requests during an outage take %v each: should not wait for Redis", d)
	}
	if n := len(e.sink.all()); n != 22 {
		t.Fatalf("every served request must be billed: want 22 events, got %d", n)
	}
}
