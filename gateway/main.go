// The tokenfactory gateway: the OpenAI-compatible front door to all models.
//
// Env:
//
//	PORT                 listen port (default 8080)
//	REDIS_ADDR           Redis host:port (default redis.tokenfactory.svc.cluster.local:6379)
//	WATCH_NAMESPACE      namespace whose ModelEndpoints are routed (default tokenfactory)
//	STATIC_ROUTES        "name|url|modelID,..." fixed routes instead of watching (for tests)
//	DEFAULT_MAX_TOKENS   max_tokens when the client sends none (default 512)
//	MAX_TOKENS_LIMIT     hard cap on max_tokens (default 4096)
//	KAFKA_BROKERS        "host:port,..." to send usage events to Kafka (unset: log only)
//	KAFKA_TOPIC          topic for usage events (default usage-events)
//	QUOTA_FAIL_MODE      "open" (default): serve without a quota check while Redis
//	                     is down; "closed": refuse with 503. Billing is exact either way.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/AnshulDekate/tokenfactory/gateway/internal/auth"
	"github.com/AnshulDekate/tokenfactory/gateway/internal/metering"
	"github.com/AnshulDekate/tokenfactory/gateway/internal/proxy"
	"github.com/AnshulDekate/tokenfactory/gateway/internal/quota"
	"github.com/AnshulDekate/tokenfactory/gateway/internal/redisbreaker"
	"github.com/AnshulDekate/tokenfactory/gateway/internal/router"
)

func main() {
	// On SIGTERM (pod shutdown), stop accepting and let in-flight streams finish.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	routes, err := newRouter(ctx)
	if err != nil {
		slog.Error("Could not set up model routing", "err", err)
		os.Exit(1)
	}

	rdb := redis.NewClient(&redis.Options{
		Addr:         env("REDIS_ADDR", "redis.tokenfactory.svc.cluster.local:6379"),
		DialTimeout:  time.Second,
		ReadTimeout:  500 * time.Millisecond,
		WriteTimeout: 500 * time.Millisecond,
	})
	// While Redis is unreachable, fail Redis calls instantly instead of each
	// waiting for a timeout; auth and quotas then fall back at no cost.
	rdb.AddHook(redisbreaker.New(5 * time.Second))
	if err := rdb.Ping(ctx).Err(); err != nil {
		// Keep running: requests get 503 until Redis is back.
		slog.Warn("Redis not reachable yet", "addr", rdb.Options().Addr, "err", err)
	}

	// Usage events: always logged; also sent to Kafka when KAFKA_BROKERS is set.
	sink := proxy.MultiSink{proxy.LogSink{}}
	var kafkaSink *metering.KafkaSink
	if brokers := os.Getenv("KAFKA_BROKERS"); brokers != "" {
		kafkaSink, err = metering.NewKafkaSink(strings.Split(brokers, ","), env("KAFKA_TOPIC", "usage-events"))
		if err != nil {
			slog.Error("Could not set up Kafka", "err", err)
			os.Exit(1)
		}
		sink = append(sink, kafkaSink)
	}

	var quotaFailOpen bool
	switch mode := env("QUOTA_FAIL_MODE", "open"); mode {
	case "open":
		quotaFailOpen = true
	case "closed":
	default:
		slog.Error("QUOTA_FAIL_MODE must be open or closed", "got", mode)
		os.Exit(1)
	}

	h := &proxy.Handler{
		Auth:             &auth.Authenticator{Redis: rdb},
		Quota:            &quota.Limiter{Redis: rdb},
		Router:           routes,
		Client:           proxy.NewUpstreamClient(),
		Sink:             sink,
		QuotaFailOpen:    quotaFailOpen,
		DefaultMaxTokens: envInt("DEFAULT_MAX_TOKENS", 512),
		MaxTokensLimit:   envInt("MAX_TOKENS_LIMIT", 4096),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	mux.HandleFunc("GET /v1/models", h.Models)
	mux.HandleFunc("POST /v1/chat/completions", h.ChatCompletions)

	srv := &http.Server{Addr: ":" + env("PORT", "8080"), Handler: mux, ReadHeaderTimeout: 10 * time.Second}

	// Shutdown: stop accepting, wait for in-flight requests (their usage events
	// are recorded as they finish), then send the events still buffered.
	// Total stays under the pod's 30 s terminationGracePeriodSeconds.
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
		if kafkaSink != nil {
			flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			kafkaSink.Close(flushCtx)
		}
	}()

	slog.Info("Starting gateway", "addr", srv.Addr, "models", len(routes.List()), "kafka", kafkaSink != nil,
		"quotaFailOpen", quotaFailOpen)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("Server failed", "err", err)
		os.Exit(1)
	}
	// ListenAndServe returns as soon as Shutdown starts; wait for it to finish.
	<-shutdownDone
}

// newRouter uses STATIC_ROUTES if set (handy for tests), otherwise watches
// ModelEndpoints live. The Kubernetes connection comes from the pod's
// ServiceAccount in the cluster, or from ~/.kube/config on a laptop.
func newRouter(ctx context.Context) (router.Router, error) {
	if s := os.Getenv("STATIC_ROUTES"); s != "" {
		return router.ParseStatic(s)
	}
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		clientcmd.NewDefaultClientConfigLoadingRules(), &clientcmd.ConfigOverrides{}).ClientConfig()
	if err != nil {
		return nil, err
	}
	client, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return router.NewWatcher(ctx, client, env("WATCH_NAMESPACE", "tokenfactory"))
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
