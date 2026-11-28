package domain

// Event shard stream contract bounds. Telemetry configures 1..EventShardCount
// global streams ({ev:0}..{ev:15}), while Event.Shard addresses [EventShardMin,
// EventShardMax] matching schemas/event.schema.json.
const (
	EventShardMin   int = 0
	EventShardMax   int = 15
	EventShardCount int = EventShardMax - EventShardMin + 1
)

// ValidEventShard reports whether shard is a valid event stream shard index.
func ValidEventShard(shard int) bool {
	return shard >= EventShardMin && shard <= EventShardMax
}

// ValidEventShardCount reports whether count is a valid configured shard count.
func ValidEventShardCount(count int) bool {
	return count >= 1 && count <= EventShardCount
}
