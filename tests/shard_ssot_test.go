package tests

import (
	"encoding/json"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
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
