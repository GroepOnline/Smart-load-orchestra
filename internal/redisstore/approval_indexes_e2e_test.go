package redisstore_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type approvalIndexE2EEnv struct {
	svc      *control.Service
	entities *redisstore.EntityStore
	client   *redis.Client
	cmds     *atomic.Int64
	clock    fixedClock
	ids      *domain.ULIDGenerator
	jobID    string
}

func setupApprovalIndexE2E(tb testing.TB) *approvalIndexE2EEnv {
	tb.Helper()
	addr, cmds := redisstore.TrackFakeServerCommandsForTest(tb)
	client := redis.NewClient(&redis.Options{Addr: addr})
	tb.Cleanup(func() { _ = client.Close() })

	pin := redisstore.NewStandalonePin(client)
	clock := fixedClock{t: time.Date(2026, 12, 23, 15, 0, 0, 0, time.UTC)}
	wPin := redisstore.Pin{Local: 1, Timeout: time.Second}

	entities, err := redisstore.NewEntityStore(pin, clock, wPin)
	if err != nil {
		tb.Fatal(err)
	}
	leases, err := redisstore.NewExclusiveLeaseStore(pin, clock, wPin)
	if err != nil {
		tb.Fatal(err)
	}
	outbox, err := redisstore.NewOutboxStore(pin, clock, 16, wPin)
	if err != nil {
		tb.Fatal(err)
	}
	idem, err := redisstore.NewIdempotencyStore(pin, clock, wPin)
	if err != nil {
		tb.Fatal(err)
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		tb.Fatal(err)
	}
	attemptStore, err := redisstore.NewStore(pin, clock)
	if err != nil {
		tb.Fatal(err)
	}
	svc, err := control.NewService(control.Config{
		Planes:                     []string{domain.Control},
		SchemaCount:                20,
		IdemInflightTTL:            30 * time.Second,
		IdemDoneTTL:                24 * time.Hour,
		MutationJournalTTL:         48 * time.Hour,
		DefaultPageLimit:           20,
		MaxPageLimit:               100,
		EventShardCount:            16,
		DefaultDispatchMode:        domain.DispatchShadow,
		DefaultDedupePolicy:        domain.DedupeNone,
		JobCancellationMaxAttempts: 3,
		ApprovalPolicy: control.ApprovalPolicy{
			Required: map[domain.ApprovalAction]bool{
				domain.ApprovalDLQReplay:     true,
				domain.ApprovalSystemsDelete: true,
			},
			ReviewerScopes:    []string{"control:approve"},
			ConsumeMaxRetries: 2,
		},
		ILBPolicy: ilb.PolicyConfig{
			EWMADecay: 0.85, PeakDecay: 0.95, UCB1Mu: 0.5, DiscountGamma: 0.95,
			Weights:        ilb.Weights{Fit: 1, Load: 1, Pressure: 1, Latency: 1, Health: 1, Cost: 1},
			MaxErrorStreak: 3, FitSaturation: 2, MinEstimatedUnits: 1,
		},
	}, control.Dependencies{
		Entities:    entities,
		Aux:         entities,
		Leases:      leases,
		Outbox:      outbox,
		Idempotency: idem,
		Validator:   newRealValidatorTB(tb),
		Clock:       clock,
		IDs:         ids,
		Attempts:    attemptStore,
		AttemptPin:  wPin,
	})
	if err != nil {
		tb.Fatal(err)
	}

	ctx := context.Background()
	if _, err := entities.BackfillApprovalSecondaryIndexes(ctx, 100); err != nil {
		tb.Fatalf("initial approval backfill: %v", err)
	}

	// Seed a target job for ReplayDLQ approval checks.
	jobID, err := ids.NewEntityID(domain.KindJob)
	if err != nil {
		tb.Fatal(err)
	}
	now := clock.Now().UTC()
	job := domain.Job{
		Envelope: domain.Envelope{
			ID:            jobID,
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		TenantID:       "tenant-1",
		ProfileID:      "prf_01ARZ3NDEKTSV4RRFFQ69G5FA1",
		SourceID:       "src_01ARZ3NDEKTSV4RRFFQ69G5FA1",
		State:          domain.JobFailed,
		IdempotencyKey: "idem-job-1",
	}
	rawJob, err := json.Marshal(job)
	if err != nil {
		tb.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindJob, rawJob); err != nil {
		tb.Fatalf("seed job: %v", err)
	}

	return &approvalIndexE2EEnv{
		svc:      svc,
		entities: entities,
		client:   client,
		cmds:     cmds,
		clock:    clock,
		ids:      ids,
		jobID:    jobID,
	}
}

func seedHistoricalConsumedApprovals(tb testing.TB, env *approvalIndexE2EEnv, count int) {
	tb.Helper()
	ctx := context.Background()
	now := env.clock.Now().UTC()
	reviewer := "hist-reviewer"
	for i := 0; i < count; i++ {
		id, err := env.ids.NewEntityID(domain.KindApproval)
		if err != nil {
			tb.Fatal(err)
		}
		a := domain.Approval{
			Envelope: domain.Envelope{
				ID:            id,
				SchemaVersion: domain.SchemaV1,
				Revision:      2,
				CreatedAt:     now,
				UpdatedAt:     now,
			},
			Action:     domain.ApprovalDLQReplay,
			ResourceID: fmt.Sprintf("job_hist_%06d", i),
			Status:     domain.ApprovalApproved,
			Reviewer:   &reviewer,
			Consumption: &domain.ApprovalConsumption{
				Token:      fmt.Sprintf("evt_hist_tok_%06d", i),
				ConsumedAt: now,
			},
		}
		raw, err := json.Marshal(a)
		if err != nil {
			tb.Fatal(err)
		}
		if err := env.entities.Create(ctx, domain.KindApproval, raw); err != nil {
			tb.Fatalf("seed historical approval %d: %v", i, err)
		}
	}
}

func TestApprovalSecondaryIndexesE2ELifecycleAndCrashRecoveryReplay(t *testing.T) {
	env := setupApprovalIndexE2E(t)
	ctx := context.Background()
	reviewerOpts := func(etag string) control.MutateOptions {
		return control.MutateOptions{
			Precondition: control.Precondition{IfMatch: &etag},
			Reviewer:     "alice",
			Scopes:       []string{"control:approve"},
		}
	}

	// Create two approvals for the same (dlq:replay, jobID) and approve both.
	a1, _, err := env.svc.CreateApproval(ctx, control.MutateOptions{IdempotencyKey: "create-a1"}, domain.Approval{
		Action:     domain.ApprovalDLQReplay,
		ResourceID: env.jobID,
	})
	if err != nil {
		t.Fatalf("CreateApproval a1: %v", err)
	}
	a2, _, err := env.svc.CreateApproval(ctx, control.MutateOptions{IdempotencyKey: "create-a2"}, domain.Approval{
		Action:     domain.ApprovalDLQReplay,
		ResourceID: env.jobID,
	})
	if err != nil {
		t.Fatalf("CreateApproval a2: %v", err)
	}
	a1.Status = domain.ApprovalApproved
	if _, _, err := env.svc.PutApproval(ctx, a1.ID, reviewerOpts(`"rev-1"`), a1); err != nil {
		t.Fatalf("approve a1: %v", err)
	}
	a2.Status = domain.ApprovalApproved
	if _, _, err := env.svc.PutApproval(ctx, a2.ID, reviewerOpts(`"rev-1"`), a2); err != nil {
		t.Fatalf("approve a2: %v", err)
	}

	// Execute ReplayDLQ with IdempotencyKey="replay-crash-1" -> consumes a1.
	replayOpts := control.MutateOptions{IdempotencyKey: "replay-crash-1", TenantID: "tenant-1"}
	if _, err := env.svc.ReplayDLQ(ctx, replayOpts, env.jobID); err != nil {
		t.Fatalf("first ReplayDLQ: %v", err)
	}

	// Verify a1 was consumed and removed from active index, while a2 remains active.
	activeIDs, _, err := env.entities.ListActiveApprovalIDs(ctx, domain.ApprovalDLQReplay, env.jobID, "", 10)
	if err != nil || len(activeIDs) != 1 || activeIDs[0] != a2.ID {
		t.Fatalf("activeIDs after first replay = (%v, %v), want [%s]", activeIDs, err, a2.ID)
	}
	loadedA1, _, err := env.svc.GetApproval(ctx, a1.ID)
	if err != nil || loadedA1.Consumption == nil {
		t.Fatalf("loadedA1 = (%+v, %v), want consumed", loadedA1, err)
	}
	gotID, found, err := env.entities.LookupConsumedApprovalID(ctx, loadedA1.Consumption.Token)
	if err != nil || !found || gotID != a1.ID {
		t.Fatalf("LookupConsumedApprovalID = (%q, %v, %v), want %q", gotID, found, err, a1.ID)
	}

	// Simulate crash before idempotency commit by deleting the idempotency record,
	// then replaying the exact same ReplayDLQ request. It MUST reuse a1 via the
	// consumption token index and MUST NOT spend a2.
	scopedKey := "dlq_replay|" + env.jobID + "|" + replayOpts.IdempotencyKey
	idemKey, err := redisstore.IdempotencySlotKey("tenant-1", scopedKey)
	if err != nil {
		t.Fatalf("IdempotencySlotKey: %v", err)
	}
	if err := env.client.Del(ctx, idemKey).Err(); err != nil {
		t.Fatalf("delete idempotency key: %v", err)
	}

	if _, err := env.svc.ReplayDLQ(ctx, replayOpts, env.jobID); err != nil {
		t.Fatalf("crash-recovery ReplayDLQ: %v", err)
	}
	activeIDs, _, err = env.entities.ListActiveApprovalIDs(ctx, domain.ApprovalDLQReplay, env.jobID, "", 10)
	if err != nil || len(activeIDs) != 1 || activeIDs[0] != a2.ID {
		t.Fatalf("crash-recovery replay spent a2! activeIDs = (%v, %v), want [%s]", activeIDs, err, a2.ID)
	}

	// Reject a third approval and verify it is removed from active index.
	a3, _, err := env.svc.CreateApproval(ctx, control.MutateOptions{IdempotencyKey: "create-a3"}, domain.Approval{
		Action:     domain.ApprovalDLQReplay,
		ResourceID: env.jobID,
	})
	if err != nil {
		t.Fatalf("CreateApproval a3: %v", err)
	}
	a3.Status = domain.ApprovalRejected
	if _, _, err := env.svc.PutApproval(ctx, a3.ID, reviewerOpts(`"rev-1"`), a3); err != nil {
		t.Fatalf("reject a3: %v", err)
	}
	// Delete a1 (consumed) and verify its consumption token is removed.
	etagRev3 := `"rev-3"`
	if err := env.svc.DeleteApproval(ctx, a1.ID, control.MutateOptions{
		Precondition: control.Precondition{IfMatch: &etagRev3},
	}); err != nil {
		t.Fatalf("DeleteApproval a1: %v", err)
	}
	if _, found, err := env.entities.LookupConsumedApprovalID(ctx, loadedA1.Consumption.Token); err != nil || found {
		t.Fatalf("LookupConsumedApprovalID after DeleteApproval = (%v, %v), want not found", found, err)
	}

	// ListApprovals still returns remaining historical records intact (a2 and a3).
	page, err := env.svc.ListApprovals(ctx, control.ApprovalListFilter{}, "", 10)
	if err != nil || len(page.Items) != 2 {
		t.Fatalf("ListApprovals len=%d err=%v, want 2", len(page.Items), err)
	}
}

func TestApprovalLookupConstantCommandCountAcrossHistorySizes(t *testing.T) {
	measure := func(historyCount int) int64 {
		env := setupApprovalIndexE2E(t)
		ctx := context.Background()
		seedHistoricalConsumedApprovals(t, env, historyCount)

		// Create one active approved approval for our target job.
		a, _, err := env.svc.CreateApproval(ctx, control.MutateOptions{IdempotencyKey: "create-target"}, domain.Approval{
			Action:     domain.ApprovalDLQReplay,
			ResourceID: env.jobID,
		})
		if err != nil {
			t.Fatal(err)
		}
		etag := `"rev-1"`
		a.Status = domain.ApprovalApproved
		if _, _, err := env.svc.PutApproval(ctx, a.ID, control.MutateOptions{
			Precondition: control.Precondition{IfMatch: &etag},
			Reviewer:     "alice",
			Scopes:       []string{"control:approve"},
		}, a); err != nil {
			t.Fatal(err)
		}

		// Warm the one-time backfill marker check on Service.
		if _, err := env.svc.ReplayDLQ(ctx, control.MutateOptions{DryRun: true, IdempotencyKey: "warmup"}, env.jobID); err != nil {
			t.Fatal(err)
		}

		env.cmds.Store(0)
		if _, err := env.svc.ReplayDLQ(ctx, control.MutateOptions{DryRun: true, IdempotencyKey: "measure-1"}, env.jobID); err != nil {
			t.Fatal(err)
		}
		return env.cmds.Load()
	}

	cmds100 := measure(100)
	cmds10000 := measure(10000)
	if cmds100 != cmds10000 {
		t.Fatalf("Valkey commands grew with history size: 100=%d, 10000=%d", cmds100, cmds10000)
	}
	if cmds100 > 15 {
		t.Fatalf("Valkey commands per approval lookup too high: %d", cmds100)
	}
}

func BenchmarkFindApprovalForConsumptionHistory(b *testing.B) {
	for _, historyCount := range []int{100, 10000} {
		b.Run(fmt.Sprintf("history_%d", historyCount), func(b *testing.B) {
			env := setupApprovalIndexE2E(b)
			ctx := context.Background()
			seedHistoricalConsumedApprovals(b, env, historyCount)

			a, _, err := env.svc.CreateApproval(ctx, control.MutateOptions{IdempotencyKey: "bench-target"}, domain.Approval{
				Action:     domain.ApprovalDLQReplay,
				ResourceID: env.jobID,
			})
			if err != nil {
				b.Fatal(err)
			}
			etag := `"rev-1"`
			a.Status = domain.ApprovalApproved
			if _, _, err := env.svc.PutApproval(ctx, a.ID, control.MutateOptions{
				Precondition: control.Precondition{IfMatch: &etag},
				Reviewer:     "alice",
				Scopes:       []string{"control:approve"},
			}, a); err != nil {
				b.Fatal(err)
			}

			// Warm one-time marker verification.
			if _, err := env.svc.ReplayDLQ(ctx, control.MutateOptions{DryRun: true, IdempotencyKey: "warmup"}, env.jobID); err != nil {
				b.Fatal(err)
			}

			env.cmds.Store(0)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := env.svc.ReplayDLQ(ctx, control.MutateOptions{DryRun: true, IdempotencyKey: "bench-check"}, env.jobID); err != nil {
					if !errors.Is(err, context.Canceled) {
						b.Fatal(err)
					}
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(env.cmds.Load())/float64(b.N), "valkey-cmds/op")
		})
	}
}
