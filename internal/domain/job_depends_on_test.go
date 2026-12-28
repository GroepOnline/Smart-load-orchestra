package domain

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func validTestJobForDeps(id string) Job {
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	return Job{
		Envelope: Envelope{
			ID:            id,
			SchemaVersion: SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		TenantID:       "tenant-1",
		PoolID:         "polp_01J00000000000000000000001",
		SourceID:       "src_01J00000000000000000000001",
		ProfileID:      "prf_01J00000000000000000000001",
		Priority:       10,
		TrustTier:      "standard",
		HandoffMode:    HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "idem-dep-test",
		State:          JobQueued,
	}
}

func TestJobDependsOnValidation(t *testing.T) {
	jobID := "job_01J00000000000000000000010"
	up1 := "job_01J00000000000000000000001"
	up2 := "job_01J00000000000000000000002"

	j := validTestJobForDeps(jobID)
	j.DependsOn = []JobDependency{
		{JobID: up1},
		{JobID: up2, AllowFailure: true},
	}
	if err := j.Validate(); err != nil {
		t.Fatalf("valid depends_on rejected: %v", err)
	}
	raw, err := json.Marshal(j)
	if err != nil {
		t.Fatalf("marshal job: %v", err)
	}
	var roundtrip Job
	if err := json.Unmarshal(raw, &roundtrip); err != nil {
		t.Fatalf("unmarshal job: %v", err)
	}
	if len(roundtrip.DependsOn) != 2 || roundtrip.DependsOn[0].JobID != up1 || !roundtrip.DependsOn[1].AllowFailure {
		t.Fatalf("roundtrip DependsOn = %+v", roundtrip.DependsOn)
	}

	t.Run("self_reference", func(t *testing.T) {
		bad := validTestJobForDeps(jobID)
		bad.DependsOn = []JobDependency{{JobID: jobID}}
		err := bad.Validate()
		if err == nil || !strings.Contains(err.Error(), "must not reference the job itself") {
			t.Fatalf("self-reference err=%v, want self-reference error", err)
		}
	})

	t.Run("duplicate_job_id", func(t *testing.T) {
		bad := validTestJobForDeps(jobID)
		bad.DependsOn = []JobDependency{{JobID: up1}, {JobID: up1, AllowFailure: true}}
		err := bad.Validate()
		if err == nil || !strings.Contains(err.Error(), "duplicate dependency") {
			t.Fatalf("duplicate err=%v, want duplicate dependency error", err)
		}
	})

	t.Run("invalid_ulid", func(t *testing.T) {
		bad := validTestJobForDeps(jobID)
		bad.DependsOn = []JobDependency{{JobID: "not-a-job-id"}}
		if err := bad.Validate(); err == nil {
			t.Fatal("expected invalid job_id error")
		}
	})

	t.Run("exceeds_max_dependencies", func(t *testing.T) {
		bad := validTestJobForDeps(jobID)
		deps := make([]JobDependency, MaxJobDependencies+1)
		const alphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
		for i := range deps {
			deps[i] = JobDependency{
				JobID: "job_01J000000000000000000000" + string(alphabet[i/32]) + string(alphabet[i%32]),
			}
		}
		bad.DependsOn = deps
		err := bad.Validate()
		if err == nil || !strings.Contains(err.Error(), "at most") {
			t.Fatalf("exceeds max err=%v, want max dependencies error", err)
		}
	})
}
