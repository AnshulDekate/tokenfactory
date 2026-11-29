// Package metering turns finished requests into usage events on Kafka.
// ClickHouse reads the topic by itself (deploy/clickhouse-schema.sql).
package metering

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AnshulDekate/tokenfactory/gateway/internal/proxy"
)

// Event is one usage message. Field names must match metering.usage_queue.
type Event struct {
	RequestID         string `json:"request_id"`
	Tenant            string `json:"tenant"`
	Model             string `json:"model"`
	PromptTokens      int    `json:"prompt_tokens"`
	CompletionTokens  int    `json:"completion_tokens"`
	InputMicrosPer1K  int64  `json:"input_micros_per_1k"`
	OutputMicrosPer1K int64  `json:"output_micros_per_1k"`
	Status            int    `json:"status"`
	Complete          bool   `json:"complete"`
	DurationMs        int64  `json:"duration_ms"`
	TsMs              int64  `json:"ts_ms"` // request start, Unix milliseconds
}

func EventFrom(u proxy.Usage) Event {
	return Event{
		RequestID:         u.RequestID,
		Tenant:            u.Tenant,
		Model:             u.Model,
		PromptTokens:      u.PromptTokens,
		CompletionTokens:  u.CompletionTokens,
		InputMicrosPer1K:  u.InputMicrosPer1K,
		OutputMicrosPer1K: u.OutputMicrosPer1K,
		Status:            u.Status,
		Complete:          u.Complete,
		DurationMs:        u.Duration.Milliseconds(),
		TsMs:              u.Start.UnixMilli(),
	}
}

// MaxBuffered is how many events the gateway holds in memory while Kafka is
// unreachable (~a few MB). Beyond that, new events are dropped and logged,
// so a long Kafka outage can never make requests slow or crash the gateway.
const MaxBuffered = 20_000

// KafkaSink sends events in the background. Record never waits for Kafka.
type KafkaSink struct {
	client  *kgo.Client
	Dropped atomic.Int64 // events lost because the buffer was full
}

func NewKafkaSink(brokers []string, topic string) (*KafkaSink, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DefaultProduceTopic(topic),
		// Wait for the broker to store each batch. With franz-go's default
		// idempotent producer, a retried batch is never written twice.
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(50*time.Millisecond), // batch events for up to 50 ms
		kgo.MaxBufferedRecords(MaxBuffered),
		// Retry failed sends for as long as the event stays buffered (the
		// franz-go default); a Kafka restart just delays events.
	)
	if err != nil {
		return nil, err
	}
	return &KafkaSink{client: client}, nil
}

func (s *KafkaSink) Record(u proxy.Usage) {
	value, err := json.Marshal(EventFrom(u))
	if err != nil {
		slog.Error("Could not encode usage event", "requestID", u.RequestID, "err", err)
		return
	}
	// Key = request_id: a retry lands in the same partition, and ClickHouse
	// dedups on it.
	rec := &kgo.Record{Key: []byte(u.RequestID), Value: value}

	// TryProduce fails at once if the buffer is full, instead of blocking.
	s.client.TryProduce(context.Background(), rec, func(r *kgo.Record, err error) {
		if err == nil || errors.Is(err, kgo.ErrClientClosed) {
			return // closed: Close already logged how many were unsent
		}
		if errors.Is(err, kgo.ErrMaxBuffered) {
			n := s.Dropped.Add(1)
			slog.Error("Dropped usage event: buffer full, Kafka unreachable", "requestID", string(r.Key), "droppedTotal", n)
			return
		}
		slog.Error("Could not send usage event", "requestID", string(r.Key), "err", err)
	})
}

// Close sends what is still buffered (up to the context's deadline), then
// disconnects. Called on shutdown so a pod restart doesn't lose events.
func (s *KafkaSink) Close(ctx context.Context) {
	if err := s.client.Flush(ctx); err != nil {
		slog.Error("Usage events still unsent at shutdown", "buffered", s.client.BufferedProduceRecords(), "err", err)
	}
	s.client.Close()
}
