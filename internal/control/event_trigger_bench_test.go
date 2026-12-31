package control

import (
	"context"
	"fmt"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func seedBenchEventTriggers(
	b *testing.B,
	spy *batchLoadSpyStore,
	clock *testClock,
	ids *domain.ULIDGenerator,
	tenantCount, triggersPerTenant int,
) (poolID, sourceID, profileID string) {
	b.Helper()
	now := clock.Now().UTC()
	poolID, _ = ids.NewEntityID(domain.KindPool)
	sourceID, _ = ids.NewEntityID(domain.KindSource)
	profileID, _ = ids.NewEntityID(domain.KindExecutionProfile)
	seedBatchEntity(b, spy, domain.KindPool, domain.Pool{
		ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		Name: "bench-pool",
	})
	seedBatchEntity(b, spy, domain.KindSource, domain.Source{
		ID: sourceID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		TrustTier:       "trusted",
		CronPriorityCap: 50,
	})
	seedBatchEntity(b, spy, domain.KindExecutionProfile, domain.ExecutionProfile{
		ID: profileID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
	})
	for tIdx := range tenantCount {
		tenantID := fmt.Sprintf("tenant-%02d", tIdx)
		for k := range triggersPerTenant {
			tid, err := ids.NewEntityID(domain.KindEventTrigger)
			if err != nil {
				b.Fatal(err)
			}
			src := domain.EventTriggerSourceWebhook
			evType := "spoor.alert.fired"
			if k%2 == 1 {
				src = domain.EventTriggerSourceInternalEvent
				evType = "job.failed"
			}
			seedBatchEntity(b, spy, domain.KindEventTrigger, domain.EventTrigger{
				ID: tid, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
				Name:        fmt.Sprintf("trg-%02d-%02d", tIdx, k),
				TenantID:    tenantID,
				Enabled:     true,
				EventSource: src,
				EventTypes:  []string{evType},
				Filter:      &domain.EventTriggerFilter{Subject: "never-match-subject"},
				JobTemplate: domain.ScheduleJobTemplate{
					TenantID:       tenantID,
					PoolID:         poolID,
					SourceID:       sourceID,
					ProfileID:      profileID,
					Priority:       10,
					TrustTier:      "trusted",
					HandoffMode:    domain.HandoffJITEphemeral,
					EstimatedUnits: 1,
				},
			})
		}
	}
	return poolID, sourceID, profileID
}

func BenchmarkEvaluateEventTriggersMultiTenant(b *testing.B) {
	for _, tc := range []struct {
		name     string
		tenantID string
	}{
		{name: "zero_matching_tenant", tenantID: "tenant-empty"},
		{name: "active_tenant", tenantID: "tenant-00"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			svc, spy, clock, ids := newBatchBenchService(b)
			seedBenchEventTriggers(b, spy, clock, ids, 50, 10)
			ctx := context.Background()
			input := TriggerEventInput{
				EventID:   "msg_bench_001",
				Source:    domain.EventTriggerSourceWebhook,
				TenantID:  tc.tenantID,
				EventType: "spoor.alert.fired",
				RawSource: "spoor",
				Subject:   "prod-api",
			}

			spy.resetCounts()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := svc.EvaluateEventTriggers(ctx, input); err != nil {
					b.Fatalf("EvaluateEventTriggers: %v", err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(spy.scanCalls[domain.KindEventTrigger])/float64(b.N), "trigger_scans/op")
		})
	}
}

func BenchmarkDispatchInternalEventTriggersBatch(b *testing.B) {
	svc, spy, clock, ids := newBatchBenchService(b)
	poolID, sourceID, profileID := seedBenchEventTriggers(b, spy, clock, ids, 50, 10)
	ctx := context.Background()
	now := clock.Now().UTC()

	const eventCount = 100
	events := make([]domain.Event, eventCount)
	for i := range eventCount {
		tenantID := fmt.Sprintf("tenant-%02d", i%50)
		rootJobID, err := ids.NewEntityID(domain.KindJob)
		if err != nil {
			b.Fatal(err)
		}
		seedBatchEntity(b, spy, domain.KindJob, domain.Job{
			ID: rootJobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
			TenantID:       tenantID,
			PoolID:         poolID,
			SourceID:       sourceID,
			ProfileID:      profileID,
			Priority:       10,
			TrustTier:      "trusted",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
			IdempotencyKey: fmt.Sprintf("root-job-%d", i),
			State:          domain.JobFailed,
		})
		parentEvID, err := ids.NewEntityID(domain.KindEvent)
		if err != nil {
			b.Fatal(err)
		}
		seedBatchEntity(b, spy, domain.KindEvent, domain.Event{
			ID:            parentEvID,
			SchemaVersion: domain.SchemaV1,
			Type:          "job.failed",
			Data:          map[string]any{"job_id": rootJobID, "tenant_id": tenantID},
		})
		childJobID, err := ids.NewEntityID(domain.KindJob)
		if err != nil {
			b.Fatal(err)
		}
		seedBatchEntity(b, spy, domain.KindJob, domain.Job{
			ID: childJobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
			TenantID:       tenantID,
			PoolID:         poolID,
			SourceID:       sourceID,
			ProfileID:      profileID,
			Priority:       10,
			TrustTier:      "trusted",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
			IdempotencyKey: fmt.Sprintf("trg:trg_01J00000000000000000000001:%s", parentEvID),
			State:          domain.JobFailed,
		})
		evID, err := ids.NewEntityID(domain.KindEvent)
		if err != nil {
			b.Fatal(err)
		}
		events[i] = domain.Event{
			ID:         evID,
			Type:       "attempt.completed",
			Provenance: domain.EventProvenanceInternal,
			Shard:      0,
			Data:       map[string]any{"job_id": childJobID, "tenant_id": tenantID},
		}
		if err := spy.Append(ctx, events[i]); err != nil {
			b.Fatalf("Append(%d): %v", i, err)
		}
	}

	spy.resetCounts()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := svc.EvaluateInternalEventsBatch(ctx, events); err != nil {
			b.Fatalf("EvaluateInternalEventsBatch: %v", err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(spy.scanCalls[domain.KindEventTrigger])/float64(b.N), "trigger_scans/op")
	b.ReportMetric(float64(spy.loadCalls[domain.KindJob])/float64(b.N), "job_loads/op")
	b.ReportMetric(float64(spy.loadCalls[domain.KindEvent])/float64(b.N), "event_loads/op")
	b.ReportMetric(float64(spy.jobsBatchCalls)/float64(b.N), "job_batch_loads/op")
}
