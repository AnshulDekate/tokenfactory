package metering

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AnshulDekate/tokenfactory/gateway/internal/proxy"
)

var sample = proxy.Usage{
	RequestID: "req-1", Tenant: "acme", Model: "tiny-llama",
	PromptTokens: 5, CompletionTokens: 32, Complete: true, Status: 200,
	Start:    time.UnixMilli(1_764_400_000_123),
	Duration: 120 * time.Millisecond, InputMicrosPer1K: 100, OutputMicrosPer1K: 400,
}

// The JSON keys are the contract with ClickHouse: they must be exactly the
// columns of metering.usage_queue.
func TestEventMatchesClickHouseColumns(t *testing.T) {
	b, _ := json.Marshal(EventFrom(sample))
	var m map[string]any
	_ = json.Unmarshal(b, &m)

	want := []string{"complete", "completion_tokens", "duration_ms", "input_micros_per_1k", "model",
		"output_micros_per_1k", "prompt_tokens", "request_id", "status", "tenant", "ts_ms"}
	if got := slices.Sorted(maps.Keys(m)); !slices.Equal(got, want) {
		t.Fatalf("event keys\n got  %v\n want %v", got, want)
	}
	if m["ts_ms"] != float64(1_764_400_000_123) || m["duration_ms"] != float64(120) {
		t.Fatalf("bad time fields: %v", m)
	}
}

func TestKafkaSinkDeliversEvents(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, "usage-events"))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()

	sink, err := NewKafkaSink(cluster.ListenAddrs(), "usage-events")
	if err != nil {
		t.Fatal(err)
	}
	sink.Record(sample) // returns at once; sent in the background
	second := sample
	second.RequestID = "req-2"
	sink.Record(second)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sink.Close(ctx) // flushes the buffer

	consumer, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...),
		kgo.ConsumeTopics("usage-events"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	got := map[string]Event{}
	for len(got) < 2 {
		fetches := consumer.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("only got %d of 2 events", len(got))
		}
		fetches.EachRecord(func(r *kgo.Record) {
			var e Event
			if err := json.Unmarshal(r.Value, &e); err != nil {
				t.Errorf("bad JSON: %v", err)
			}
			if string(r.Key) != e.RequestID {
				t.Errorf("key %q should be the request_id %q", r.Key, e.RequestID)
			}
			got[e.RequestID] = e
		})
	}
	if got["req-1"] != EventFrom(sample) {
		t.Fatalf("event changed on the way: %+v", got["req-1"])
	}
	if sink.Dropped.Load() != 0 {
		t.Fatalf("nothing should be dropped, got %d", sink.Dropped.Load())
	}
}

// Kafka is down and stays down: Record must still return immediately.
func TestRecordNeverBlocksWhenKafkaIsDown(t *testing.T) {
	sink, err := NewKafkaSink([]string{"127.0.0.1:1"}, "usage-events") // nothing listens here
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		sink.Close(ctx)
	}()

	start := time.Now()
	for range MaxBuffered + 50 {
		sink.Record(sample)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("Record blocked: %d events took %v", MaxBuffered+50, d)
	}
	// Drops are reported by franz-go's background goroutine, so give it a moment.
	deadline := time.Now().Add(2 * time.Second)
	for sink.Dropped.Load() < 50 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n := sink.Dropped.Load(); n != 50 {
		t.Fatalf("want exactly the 50 events over the buffer dropped, got %d", n)
	}
}
