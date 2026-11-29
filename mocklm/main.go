// mocklm is a fake OpenAI-compatible model server. It behaves like a real one
// from the outside (same API, streaming, usage counts, latency) without needing
// a GPU or gigabytes of RAM.
//
// Tokens are faked as words: 1 word = 1 token. That keeps counts deterministic,
// so billing can be checked exactly.
//
// Env:
//
//	MODEL_ID            model name it answers to      (default "mock-model")
//	PORT                listen port                   (default 8000)
//	COMPLETION_TOKENS   tokens it generates if max_tokens allows (default 32)
//	TTFT_MS             delay before the first token  (default 50)
//	TOKEN_DELAY_MS      delay between tokens          (default 10)
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type config struct {
	modelID          string
	port             string
	completionTokens int
	ttft             time.Duration
	tokenDelay       time.Duration
}

func main() {
	cfg := config{
		modelID:          env("MODEL_ID", "mock-model"),
		port:             env("PORT", "8000"),
		completionTokens: envInt("COMPLETION_TOKENS", 32),
		ttft:             time.Duration(envInt("TTFT_MS", 50)) * time.Millisecond,
		tokenDelay:       time.Duration(envInt("TOKEN_DELAY_MS", 10)) * time.Millisecond,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("GET /v1/models", cfg.handleModels)
	mux.HandleFunc("POST /v1/chat/completions", cfg.handleChat)

	srv := &http.Server{Addr: ":" + cfg.port, Handler: mux, ReadHeaderTimeout: 10 * time.Second}

	// Kubernetes sends SIGTERM before killing a pod: finish in-flight requests first.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	slog.Info("Starting mocklm", "model", cfg.modelID, "port", cfg.port,
		"completionTokens", cfg.completionTokens, "ttft", cfg.ttft, "tokenDelay", cfg.tokenDelay)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("Server failed", "err", err)
		os.Exit(1)
	}
}

// ---- request / response shapes (the subset of the OpenAI API we need) ----

type chatRequest struct {
	Model               string    `json:"model"`
	Messages            []message `json:"messages"`
	MaxTokens           *int      `json:"max_tokens"`
	MaxCompletionTokens *int      `json:"max_completion_tokens"` // newer name for the same limit
	Stream              bool      `json:"stream"`
	StreamOptions       *struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
}

type message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

// ---- handlers ----

func (c config) handleModels(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"object": "list",
		"data":   []map[string]any{{"id": c.modelID, "object": "model", "owned_by": "tokenfactory"}},
	})
}

func (c config) handleChat(w http.ResponseWriter, r *http.Request) {
	var req chatRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "Invalid JSON body: "+err.Error())
		return
	}
	if len(req.Messages) == 0 {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "messages must not be empty")
		return
	}
	// Like a real server: refuse a model it doesn't serve (catches gateway routing bugs).
	if req.Model != "" && req.Model != c.modelID {
		writeError(w, http.StatusNotFound, "model_not_found",
			fmt.Sprintf("The model %q does not exist; this server serves %q", req.Model, c.modelID))
		return
	}

	// How many tokens to generate: our fixed length, cut short by max_tokens.
	n, finish := c.completionTokens, "stop"
	if limit := maxTokens(req); limit != nil && *limit < n {
		n, finish = *limit, "length"
	}
	if n < 0 {
		n = 0
	}

	u := usage{PromptTokens: countTokens(req.Messages), CompletionTokens: n}
	u.TotalTokens = u.PromptTokens + u.CompletionTokens

	id, created := "chatcmpl-"+randomHex(12), time.Now().Unix()
	if req.Stream {
		c.stream(w, r, id, created, n, finish, u, req.StreamOptions != nil && req.StreamOptions.IncludeUsage)
		return
	}

	// Non-streaming: wait as long as generation would take, then answer at once.
	if !sleep(r.Context(), c.ttft+time.Duration(n)*c.tokenDelay) {
		return // client gave up
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"id": id, "object": "chat.completion", "created": created, "model": c.modelID,
		"choices": []map[string]any{{
			"index":         0,
			"message":       message{Role: "assistant", Content: generateText(n)},
			"finish_reason": finish,
		}},
		"usage": u,
	})
}

// stream sends Server-Sent Events: one "data: {...}" line per token, like OpenAI.
func (c config) stream(w http.ResponseWriter, r *http.Request, id string, created int64,
	n int, finish string, u usage, includeUsage bool) {

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "server_error", "Streaming not supported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	send := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = fmt.Fprintf(w, "data: %s\n\n", b)
		flusher.Flush() // push it to the client now, don't buffer
	}
	chunk := func(delta map[string]any, finishReason any) map[string]any {
		return map[string]any{
			"id": id, "object": "chat.completion.chunk", "created": created, "model": c.modelID,
			"choices": []map[string]any{{"index": 0, "delta": delta, "finish_reason": finishReason}},
		}
	}

	if !sleep(r.Context(), c.ttft) {
		return
	}
	send(chunk(map[string]any{"role": "assistant", "content": ""}, nil))

	for i := 0; i < n; i++ {
		if i > 0 && !sleep(r.Context(), c.tokenDelay) {
			return // client disconnected mid-stream: stop generating
		}
		send(chunk(map[string]any{"content": word(i) + " "}, nil))
	}
	send(chunk(map[string]any{}, finish))

	// OpenAI sends usage as one extra chunk with empty choices, only if asked.
	if includeUsage {
		send(map[string]any{
			"id": id, "object": "chat.completion.chunk", "created": created, "model": c.modelID,
			"choices": []any{}, "usage": u,
		})
	}
	_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	flusher.Flush()
}

// ---- helpers ----

func maxTokens(req chatRequest) *int {
	if req.MaxCompletionTokens != nil {
		return req.MaxCompletionTokens
	}
	return req.MaxTokens
}

// countTokens fakes a tokenizer: 1 word = 1 token.
func countTokens(msgs []message) int {
	total := 0
	for _, m := range msgs {
		total += len(strings.Fields(m.Content))
	}
	return total
}

var vocab = strings.Fields("the quick brown fox jumps over the lazy dog while tokens flow " +
	"through the factory and every single one is counted exactly once")

func word(i int) string { return vocab[i%len(vocab)] }

func generateText(n int) string {
	words := make([]string, n)
	for i := range words {
		words[i] = word(i)
	}
	return strings.Join(words, " ")
}

// sleep waits for d, or returns false early if the client went away.
func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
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

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(key)); err == nil {
		return v
	}
	return def
}
