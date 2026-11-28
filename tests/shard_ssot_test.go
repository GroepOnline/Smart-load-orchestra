package tests

import (
	"encoding/json"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
)

func TestEventShardSSOT(t *testing.T) {
	var eventSchema struct {
		Properties struct {
			Shard struct {
				Minimum *int `json:"minimum"`
				Maximum *int `json:"maximum"`
			} `json:"shard"`
		} `json:"properties"`
	}
	if err := json.Unmarshal(readFile(t, "../schemas/event.schema.json"), &eventSchema); err != nil {
		t.Fatal(err)
	}
	if eventSchema.Properties.Shard.Minimum == nil {
		t.Fatal("schemas/event.schema.json shard.minimum is missing")
	}
	if eventSchema.Properties.Shard.Maximum == nil {
		t.Fatal("schemas/event.schema.json shard.maximum is missing")
	}
	if got := *eventSchema.Properties.Shard.Minimum; got != domain.EventShardMin {
		t.Errorf("schemas/event.schema.json shard.minimum = %d, want domain.EventShardMin (%d)", got, domain.EventShardMin)
	}
	if got := *eventSchema.Properties.Shard.Maximum; got != domain.EventShardMax {
		t.Errorf("schemas/event.schema.json shard.maximum = %d, want domain.EventShardMax (%d)", got, domain.EventShardMax)
	}
	if wantCount := domain.EventShardMax - domain.EventShardMin + 1; domain.EventShardCount != wantCount {
		t.Errorf("domain.EventShardCount = %d, want %d", domain.EventShardCount, wantCount)
	}
	if !domain.ValidEventShard(domain.EventShardMin) || !domain.ValidEventShard(domain.EventShardMax) {
		t.Errorf("ValidEventShard rejected boundary [%d, %d]", domain.EventShardMin, domain.EventShardMax)
	}
	if domain.ValidEventShard(domain.EventShardMin-1) || domain.ValidEventShard(domain.EventShardMax+1) {
		t.Errorf("ValidEventShard accepted out-of-range shard outside [%d, %d]", domain.EventShardMin, domain.EventShardMax)
	}
	if !domain.ValidEventShardCount(1) || !domain.ValidEventShardCount(domain.EventShardCount) {
		t.Errorf("ValidEventShardCount rejected boundary [1, %d]", domain.EventShardCount)
	}
	if domain.ValidEventShardCount(0) || domain.ValidEventShardCount(domain.EventShardCount+1) {
		t.Errorf("ValidEventShardCount accepted out-of-range count outside [1, %d]", domain.EventShardCount)
	}
}

// TestEventStreamKeyMatchesTelemetryRouter pins the two builders of the same
// {ev:<n>} keyspace to each other. redisstore.EventStreamKey is the
// bounds-checked writer-side builder; telemetry.Router.StreamKey is the
// component-side builder. PR #47 centralized the bounds, so a drift in the
// key format would silently split readers and writers across streams.
func TestEventStreamKeyMatchesTelemetryRouter(t *testing.T) {
	router, err := telemetry.NewRouter(telemetry.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if router.ShardCount() != domain.EventShardCount {
		t.Fatalf("router shard count = %d, want %d", router.ShardCount(), domain.EventShardCount)
	}
	for shard := domain.EventShardMin; shard <= domain.EventShardMax; shard++ {
		key, err := redisstore.EventStreamKey(shard)
		if err != nil {
			t.Fatalf("EventStreamKey(%d): %v", shard, err)
		}
		if got := router.StreamKey(shard); got != key {
			t.Errorf("StreamKey(%d) = %q, EventStreamKey = %q", shard, got, key)
		}
	}
}
