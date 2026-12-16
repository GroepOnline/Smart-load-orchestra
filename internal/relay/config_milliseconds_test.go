package relay

import (
	"math"
	"testing"
	"time"
)

func TestFileConfigMillisecondBounds(t *testing.T) {
	cfg, err := LoadFileConfig("../../configs/relay.json")
	if err != nil {
		t.Fatal(err)
	}
	const largest = math.MaxInt64 / int64(time.Millisecond)
	for name, field := range map[string]*int64{
		"OutboxPollIntervalMS":     &cfg.OutboxPollIntervalMS,
		"StreamReadBlockMS":        &cfg.StreamReadBlockMS,
		"StreamClaimMinIdleMS":     &cfg.StreamClaimMinIdleMS,
		"StreamClaimIntervalMS":    &cfg.StreamClaimIntervalMS,
		"WebhookDeliveryTimeoutMS": &cfg.WebhookDeliveryTimeoutMS,
		"HTTPReadHeaderTimeoutMS":  &cfg.HTTPReadHeaderTimeoutMS,
		"HTTPShutdownTimeoutMS":    &cfg.HTTPShutdownTimeoutMS,
		"WorkerShutdownTimeoutMS":  &cfg.WorkerShutdownTimeoutMS,
		"WaitAOF.TimeoutMS":        &cfg.WaitAOF.TimeoutMS,
	} {
		t.Run(name, func(t *testing.T) {
			original := *field
			defer func() { *field = original }()
			*field = largest
			if err := cfg.Validate(); err != nil {
				t.Fatalf("largest representable interval rejected: %v", err)
			}
			*field = largest + 1
			if err := cfg.Validate(); err == nil {
				t.Error("unrepresentable interval accepted")
			}
		})
	}
}
