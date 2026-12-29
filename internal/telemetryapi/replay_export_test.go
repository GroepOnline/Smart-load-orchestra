package telemetryapi

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

func TestExportReplayBundleDeterministicAndStripsSecrets(t *testing.T) {
	t.Parallel()
	store := newMemEntities()
	now := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	env := func(id string, at time.Time) domain.Envelope {
		return domain.Envelope{
			ID:            id,
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     at,
			UpdatedAt:     at,
		}
	}
	store.put(t, domain.KindPool, domain.Pool{
		Envelope: env("polp_01ARZ3NDEKTSV4RRFFQ69G5FAV", now),
		Name:     "prod-secret-pool",
		Tiers:    []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	secRef := "sec_SUPER_SECRET_CREDENTIAL_01"
	budRef := "bud_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	store.put(t, domain.KindSystem, domain.System{
		Envelope:           env("sys_01ARZ3NDEKTSV4RRFFQ69G5FAV", now),
		AdapterTypeID:      "adt_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		PoolID:             "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Tier:               1,
		Resources:          domain.Resources{CPUMillis: 4000, MemoryBytes: 8 << 30},
		SupportedIsolation: []string{"container"},
		HandoffModes:       []domain.HandoffMode{domain.HandoffJITEphemeral},
		Capabilities:       []string{"docker"},
		Labels:             []string{"tenant-secret-label"},
		TrustPolicy:        "secret-trust-policy",
		BudgetRef:          &budRef,
		SecretRef:          &secRef,
		MaxConcurrency:     4,
		Status:             domain.SystemOnline,
	})
	store.put(t, domain.KindExecutionProfile, domain.ExecutionProfile{
		Envelope:                env("prf_01ARZ3NDEKTSV4RRFFQ69G5FAV", now),
		PreferredIsolationOrder: []string{"container"},
		DefaultResources:        domain.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30},
		TimeoutSec:              300,
	})
	store.put(t, domain.KindJob, domain.Job{
		Envelope:       env("job_01ARZ3NDEKTSV4RRFFQ69G5FAV", now.Add(time.Second)),
		TenantID:       "tenant-top-secret-acme",
		PoolID:         "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		SourceID:       "src_SECRET_SOURCE_ID",
		ProfileID:      "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 120,
		IdempotencyKey: "idem-secret-token-xyz",
		BudgetID:       &budRef,
		State:          domain.JobSucceeded,
	})
	durMs := int64(85)
	usage := int64(90)
	store.put(t, domain.KindAttempt, domain.Attempt{
		Envelope:           env("att_01ARZ3NDEKTSV4RRFFQ69G5FAV", now.Add(2*time.Second)),
		JobID:              "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		SystemID:           "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		HandoffMode:        domain.HandoffJITEphemeral,
		IsolationClass:     "container",
		EstimatedUnits:     120,
		MeasuredDurationMS: &durMs,
		MeasuredUsage:      &usage,
		State:              domain.AttemptSucceeded,
	})
	sysID := "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	store.put(t, domain.KindEvent, domain.Event{
		Envelope:     env("evt_01ARZ3NDEKTSV4RRFFQ69G5FAV", now.Add(500*time.Millisecond)),
		Type:         "system.psi.observed",
		FromSystemID: &sysID,
		Data: map[string]any{
			"system_id":        sysID,
			"psi_cpu_avg10":    25_000_000,
			"psi_memory_avg10": 35_000_000,
			"psi_io_avg10":     5_000_000,
			"status":           "online",
			"raw_secret_token": "ghp_SHOULD_NOT_LEAK",
		},
	})

	svc := newTestEventService(t, store, 50, 100)
	var buf1, buf2 bytes.Buffer
	sum1, err := svc.ExportReplayBundle(context.Background(), &buf1, ReplayExportOptions{Salt: "fixed-salt"})
	if err != nil {
		t.Fatalf("ExportReplayBundle 1: %v", err)
	}
	sum2, err := svc.ExportReplayBundle(context.Background(), &buf2, ReplayExportOptions{Salt: "fixed-salt"})
	if err != nil {
		t.Fatalf("ExportReplayBundle 2: %v", err)
	}
	if sum1.Digest != sum2.Digest || buf1.String() != buf2.String() {
		t.Fatalf("expected deterministic export, digests %q vs %q", sum1.Digest, sum2.Digest)
	}
	if sum1.Pools != 1 || sum1.Systems != 1 || sum1.PSIObservations != 1 || sum1.JobArrivals != 1 || sum1.Outcomes != 1 {
		t.Fatalf("unexpected summary: %+v", sum1)
	}

	rawOut := buf1.String()
	for _, secret := range []string{
		"tenant-top-secret-acme",
		"sec_SUPER_SECRET_CREDENTIAL_01",
		"secret-trust-policy",
		"tenant-secret-label",
		"idem-secret-token-xyz",
		"ghp_SHOULD_NOT_LEAK",
		"prod-secret-pool",
		"src_SECRET_SOURCE_ID",
		"job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		"sys_01ARZ3NDEKTSV4RRFFQ69G5FAV",
	} {
		if strings.Contains(rawOut, secret) {
			t.Errorf("replay export leaked sensitive string %q", secret)
		}
	}

	// Verify round-trip directly into ilbsim.LoadReplayBundle and RunReplay.
	bundle, err := ilbsim.LoadReplayBundle(strings.NewReader(rawOut))
	if err != nil {
		t.Fatalf("LoadReplayBundle: %v", err)
	}
	res, err := ilbsim.RunReplay(bundle, ilbsim.DefaultPolicy())
	if err != nil {
		t.Fatalf("RunReplay: %v", err)
	}
	if len(res.Violations) != 0 || res.Stats.Decisions != 1 || res.Digest == "" {
		t.Fatalf("unexpected replay result: %+v", res)
	}
}
