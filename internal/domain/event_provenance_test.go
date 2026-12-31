package domain

import "testing"

func TestEventProvenanceValidation(t *testing.T) {
	cases := []struct {
		name       string
		provenance EventProvenance
		wantValid  bool
	}{
		{"empty legacy provenance", "", true},
		{"internal provenance", EventProvenanceInternal, true},
		{"webhook provenance", EventProvenanceWebhook, true},
		{"unknown provenance", EventProvenance("forged"), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ev := &Event{
				Envelope:   env("evt"),
				Type:       "job.failed",
				Provenance: tc.provenance,
				Shard:      int64(EventShardMin),
				Data:       map[string]any{},
			}
			err := ev.Validate()
			if tc.wantValid && err != nil {
				t.Fatalf("Validate() unexpected error: %v", err)
			}
			if !tc.wantValid && err == nil {
				t.Fatalf("Validate() expected error for provenance %q", tc.provenance)
			}
		})
	}
}
