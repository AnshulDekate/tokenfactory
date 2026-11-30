// Package proxy is the OpenAI-compatible front door: it takes a client's
// /v1/chat/completions request, sends it to the right model, and streams the
// answer back while counting tokens.
package proxy

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/AnshulDekate/tokenfactory/gateway/internal/auth"
	"github.com/AnshulDekate/tokenfactory/gateway/internal/quota"
	"github.com/AnshulDekate/tokenfactory/gateway/internal/redisbreaker"
	"github.com/AnshulDekate/tokenfactory/gateway/internal/router"
	"github.com/AnshulDekate/tokenfactory/gateway/internal/tokens"
)

const maxBodyBytes = 1 << 20 // 1 MiB request limit

// Usage is what one request consumed. It settles the quota and becomes a
// metering event.
type Usage struct {
	RequestID        string
	Tenant           string
	Model            string
	Reserved         int  // tokens held in the quota while the request ran
	QuotaChecked     bool // false: Redis was down and the request ran without a quota check (fail-open)
	PromptTokens     int
	CompletionTokens int
	Complete         bool // false if the client disconnected mid-stream
	Status           int
	Start            time.Time
	Duration         time.Duration
	// Prices at the time of the request (micro-USD per 1K tokens), copied from
	// the ModelEndpoint so a later price change never rewrites old bills.
	InputMicrosPer1K  int64
	OutputMicrosPer1K int64
}

// UsageSink receives one Usage per finished request. Record must not block:
// it runs at the end of every request.
type UsageSink interface{ Record(Usage) }

// MultiSink sends each Usage to several sinks, e.g. the log and Kafka.
type MultiSink []UsageSink

func (m MultiSink) Record(u Usage) {
	for _, s := range m {
		s.Record(u)
	}
}

type LogSink struct{}

func (LogSink) Record(u Usage) {
	slog.Info("Completed request", "requestID", u.RequestID, "tenant", u.Tenant, "model", u.Model, "status", u.Status,
		"reserved", u.Reserved, "quotaChecked", u.QuotaChecked, "promptTokens", u.PromptTokens, "completionTokens", u.CompletionTokens,
		"complete", u.Complete, "duration", u.Duration.Round(time.Millisecond))
}

type Handler struct {
	Auth   *auth.Authenticator
	Quota  *quota.Limiter
	Router router.Router
	Client *http.Client
	Sink   UsageSink
	// QuotaFailOpen: if Redis can't be reached for the quota check, serve the
	// request anyway (true) or refuse with 503 (false). Billing is exact either
	// way: it uses the model's own token counts, not Redis.
	QuotaFailOpen    bool
	DefaultMaxTokens int // used when the client doesn't send max_tokens
	MaxTokensLimit   int // hard cap, so one request can't reserve a huge amount
}

// NewUpstreamClient is tuned for many concurrent, possibly long, streams.
// No overall timeout: a stream may legitimately run for minutes.
func NewUpstreamClient() *http.Client {
	return &http.Client{Transport: &http.Transport{
		// Fail fast if a connection can't be made (e.g. pod just went away);
		// the OS default is ~75s.
		DialContext:           (&net.Dialer{Timeout: 3 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:          200,
		MaxIdleConnsPerHost:   100,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
	}}
}

// chatRequest holds just the fields the gateway looks at. Everything else
// (temperature, tools, ...) passes through untouched via the raw map.
type chatRequest struct {
	Model    string `json:"model"`
	Messages []struct {
		Content any `json:"content"`
	} `json:"messages"`
	MaxTokens           *int `json:"max_tokens"`
	MaxCompletionTokens *int `json:"max_completion_tokens"`
	Stream              bool `json:"stream"`
	StreamOptions       *struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
}

func (h *Handler) ChatCompletions(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	reqID := "req-" + randomHex(12)
	w.Header().Set("X-Request-Id", reqID)

	// 0. Who are you? (API key → tenant). First, before any other work.
	tenant, err := h.Auth.Tenant(r.Context(), r)
	switch {
	case errors.Is(err, auth.ErrMissingKey), errors.Is(err, auth.ErrUnknownKey):
		writeError(w, http.StatusUnauthorized, "invalid_api_key", err.Error())
		return
	case err != nil:
		// Redis is down and this key wasn't confirmed recently (keys that were
		// are let in from the auth cache): refuse rather than let an unchecked
		// key through.
		if !errors.Is(err, redisbreaker.ErrOpen) { // an outage is logged once by the breaker
			slog.Error("Could not look up API key", "requestID", reqID, "err", err)
		}
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "Authentication is temporarily unavailable")
		return
	}

	// 1. Read the body twice: typed (to look at fields) and raw (to forward everything else).
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "Could not read body: "+err.Error())
		return
	}
	var req chatRequest
	var raw map[string]any
	if json.Unmarshal(body, &req) != nil || json.Unmarshal(body, &raw) != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "Body must be valid JSON")
		return
	}
	if len(req.Messages) == 0 {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "messages must not be empty")
		return
	}

	// 2. Which model? (public name → where it lives)
	route, ok := h.Router.Lookup(req.Model)
	if !ok {
		writeError(w, http.StatusNotFound, "model_not_found", fmt.Sprintf("The model %q does not exist", req.Model))
		return
	}
	if !route.Ready {
		writeError(w, http.StatusServiceUnavailable, "model_not_ready", fmt.Sprintf("The model %q is not ready", req.Model))
		return
	}

	// 3. Always send a bounded max_tokens: default if missing, capped if too big.
	maxTokens := h.DefaultMaxTokens
	if req.MaxCompletionTokens != nil {
		maxTokens = *req.MaxCompletionTokens
	} else if req.MaxTokens != nil {
		maxTokens = *req.MaxTokens
	}
	if maxTokens < 1 {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "max_tokens must be at least 1")
		return
	}
	maxTokens = min(maxTokens, h.MaxTokensLimit)

	// 4. Rewrite the request for the backend.
	raw["model"] = route.ModelID
	raw["max_tokens"] = maxTokens
	delete(raw, "max_completion_tokens")
	clientWantsUsage := req.StreamOptions != nil && req.StreamOptions.IncludeUsage
	if req.Stream {
		// Ask the model for exact usage at the end of the stream; we hide it
		// again below if the client didn't ask for it.
		raw["stream_options"] = map[string]any{"include_usage": true}
	}
	upBody, _ := json.Marshal(raw)

	// 5. Can you afford it? Reserve the worst case: prompt + max_tokens.
	reserved := countPrompt(req) + maxTokens
	dec, err := h.Quota.Reserve(r.Context(), tenant, reserved)
	quotaChecked := err == nil
	switch {
	case err != nil && h.QuotaFailOpen:
		// Fail open: availability over enforcement. Nothing was reserved
		// (reserved = 0), so settle can never refund free credit. The request
		// is still billed exactly from the model's usage.
		// Not logged per request during an outage (the breaker logs it once);
		// the usage log line shows quotaChecked=false.
		if !errors.Is(err, redisbreaker.ErrOpen) {
			slog.Warn("Quota check unavailable; serving without it", "requestID", reqID, "tenant", tenant, "err", err)
		}
		reserved = 0
	case err != nil:
		slog.Error("Could not check quota", "requestID", reqID, "tenant", tenant, "err", err)
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "Quota check is temporarily unavailable")
		return
	case dec.NoQuota:
		writeError(w, http.StatusForbidden, "no_quota", "No token quota is configured for this API key")
		return
	case dec.TooLarge:
		slog.Info("Rejected request", "requestID", reqID, "tenant", tenant, "reason", "too large", "reserve", reserved)
		writeError(w, http.StatusTooManyRequests, "tokens_exceeded", fmt.Sprintf(
			"This request needs up to %d tokens (prompt + max_tokens), more than your limit allows; lower max_tokens", reserved))
		return
	case !dec.Allowed:
		secs := int(math.Ceil(dec.RetryAfter.Seconds()))
		slog.Info("Rejected request", "requestID", reqID, "tenant", tenant, "reason", "quota", "reserve", reserved, "retryAfter", secs)
		w.Header().Set("Retry-After", strconv.Itoa(secs))
		writeError(w, http.StatusTooManyRequests, "rate_limit_exceeded", fmt.Sprintf(
			"Token quota exceeded; retry in %d s", secs))
		return
	}
	if quotaChecked {
		w.Header().Set("X-RateLimit-Remaining-Tokens", strconv.Itoa(dec.Remaining))
	}

	// Prompt tokens only count once the model has actually taken the request
	// (set below); if it never answers, actual usage is 0 and all is refunded.
	usage := Usage{RequestID: reqID, Tenant: tenant, Model: route.Name, Reserved: reserved, QuotaChecked: quotaChecked, Start: start,
		InputMicrosPer1K: route.InputMicrosPer1K, OutputMicrosPer1K: route.OutputMicrosPer1K}
	defer func() {
		// 7. Settle: give back what was reserved but not used. Runs even if
		// the client disconnected or the model failed. After a fail-open
		// request reserved is 0, so this charges the real usage, if Redis is
		// back by now; while it's still down the circuit breaker fails it at once.
		err := h.Quota.Settle(tenant, reserved, usage.PromptTokens+usage.CompletionTokens)
		if err != nil && !errors.Is(err, redisbreaker.ErrOpen) { // outage already logged by the breaker
			slog.Error("Could not settle quota", "requestID", reqID, "tenant", tenant, "err", err)
		}
		usage.Duration = time.Since(start)
		h.Sink.Record(usage)
	}()

	// 6. Call the model. The client's context is passed along: if the client
	// disconnects, the model call is cancelled too and stops generating.
	resp, err := h.callModel(r.Context(), route.URL, upBody, reqID)
	if err != nil {
		usage.Status = 499 // client closed request
		if !errors.Is(err, context.Canceled) {
			usage.Status = http.StatusBadGateway
			writeError(w, http.StatusBadGateway, "upstream_error", "Model server unreachable")
		}
		return
	}
	defer resp.Body.Close()
	usage.Status = resp.StatusCode

	// Model answered with an error (already in OpenAI format): pass it through.
	if resp.StatusCode != http.StatusOK {
		w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
		return
	}

	// The model took the request: the prompt counts from here on. (Replaced
	// by the model's exact numbers when its usage arrives.)
	usage.PromptTokens = countPrompt(req)
	if req.Stream {
		h.streamResponse(w, resp.Body, route.Name, clientWantsUsage, &usage)
	} else {
		h.plainResponse(w, resp.Body, route.Name, &usage)
	}
}

// callModel sends the request to the model. If CONNECTING fails (pod just
// replaced, Service not yet pointing at the new one), it retries once: that's
// safe because the request never reached a model, so nothing ran twice.
func (h *Handler) callModel(ctx context.Context, baseURL string, body []byte, reqID string) (*http.Response, error) {
	var err error
	for attempt := 1; attempt <= 2; attempt++ {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/chat/completions", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-Id", reqID)

		var resp *http.Response
		if resp, err = h.Client.Do(req); err == nil {
			return resp, nil
		}
		var opErr *net.OpError
		if !errors.As(err, &opErr) || opErr.Op != "dial" || ctx.Err() != nil {
			return nil, err // not a connect failure: the model may have seen it, don't retry
		}
		slog.Warn("Could not connect to model, retrying", "requestID", reqID, "attempt", attempt, "err", err)
		time.Sleep(200 * time.Millisecond)
	}
	return nil, err
}

// plainResponse handles a non-streaming answer: read it all, take the usage,
// put the public model name back, send it on.
func (h *Handler) plainResponse(w http.ResponseWriter, body io.Reader, publicName string, usage *Usage) {
	var out map[string]any
	if err := json.NewDecoder(body).Decode(&out); err != nil {
		usage.Status = http.StatusBadGateway
		writeError(w, http.StatusBadGateway, "upstream_error", "Invalid response from model server")
		return
	}
	if u, ok := out["usage"].(map[string]any); ok {
		usage.PromptTokens = intOf(u["prompt_tokens"])
		usage.CompletionTokens = intOf(u["completion_tokens"])
	}
	usage.Complete = true
	out["model"] = publicName
	writeJSON(w, http.StatusOK, out)
}

// countPrompt estimates prompt tokens from the messages (used if the model's
// own usage never arrives, e.g. on disconnect).
func countPrompt(req chatRequest) int {
	n := 0
	for _, m := range req.Messages {
		if s, ok := m.Content.(string); ok {
			n += tokens.Count(s)
		}
	}
	return n
}

func (h *Handler) Models(w http.ResponseWriter, _ *http.Request) {
	data := []map[string]any{}
	for _, rt := range h.Router.List() {
		data = append(data, map[string]any{"id": rt.Name, "object": "model", "owned_by": "tokenfactory"})
	}
	writeJSON(w, http.StatusOK, map[string]any{"object": "list", "data": data})
}

func intOf(v any) int {
	if f, ok := v.(float64); ok {
		return int(f)
	}
	return 0
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, typ, msg string) {
	writeJSON(w, status, map[string]any{"error": map[string]any{"message": msg, "type": typ, "code": nil}})
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
