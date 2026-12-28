package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestJobDependencyKeysShareJobSlot(t *testing.T) {
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	entKey, err := EntitySlotKey(domain.KindJob, "job_01J00000000000000000000001")
	if err != nil {
		t.Fatal(err)
	}
	waitKey := JobDepsWaitingIndexKey()
	downKey1, err := JobDepsDownstreamKey("job_01J00000000000000000000001")
	if err != nil {
		t.Fatal(err)
	}
	downKey2, err := JobDepsDownstreamKey("job_01J00000000000000000000002")
	if err != nil {
		t.Fatal(err)
	}
	allKeys := []string{idxKey, entKey, waitKey, downKey1, downKey2}
	if err := AssertSameSlot(allKeys); err != nil {
		t.Fatalf("job dependency keys must share one Valkey hash slot: %v", err)
	}
	for _, k := range allKeys {
		if HashTag(k) != "tenant:ctl-job" {
			t.Fatalf("key %q hash tag = %q, want tenant:ctl-job", k, HashTag(k))
		}
		if !strings.HasPrefix(k, "{tenant:ctl-job}:") {
			t.Fatalf("key %q does not share {tenant:ctl-job} hash tag", k)
		}
	}
	if _, err := JobDepsDownstreamKey("bad{key"); !errors.Is(err, ErrKey) {
		t.Fatalf("invalid downstream key err=%v, want ErrKey", err)
	}
}

func TestJobDependencyRegisterScanListPrune(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 4)

	createJob := func(id string, state domain.JobState) {
		t.Helper()
		raw, err := json.Marshal(map[string]any{
			"id":        id,
			"tenant_id": "t1",
			"state":     string(state),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := env.entities.Create(ctx, domain.KindJob, raw); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
	}

	up1 := "job_01J00000000000000000000001"
	up2 := "job_01J00000000000000000000002"
	child1 := "job_01J00000000000000000000003"
	child2 := "job_01J00000000000000000000004"
	doneJob := "job_01J00000000000000000000005"

	createJob(up1, domain.JobQueued)
	createJob(up2, domain.JobQueued)
	createJob(child1, domain.JobQueued)
	createJob(child2, domain.JobQueued)
	createJob(doneJob, domain.JobSucceeded)

	if err := env.entities.RegisterJobDependencies(ctx, child1, []string{up1, up2}); err != nil {
		t.Fatalf("RegisterJobDependencies(child1): %v", err)
	}
	if err := env.entities.RegisterJobDependencies(ctx, child2, []string{up1}); err != nil {
		t.Fatalf("RegisterJobDependencies(child2): %v", err)
	}
	// Terminal job does not enqueue in idx:deps_waiting or write reverse edges.
	if err := env.entities.RegisterJobDependencies(ctx, doneJob, []string{up2}); err != nil {
		t.Fatalf("RegisterJobDependencies(doneJob): %v", err)
	}
	up2Down, _, err := env.entities.ListDependentJobIDs(ctx, up2, "", 10)
	if err != nil || len(up2Down) != 1 || up2Down[0] != child1 {
		t.Fatalf("up2 downstream = (%v, %v), want [%s] (no terminal doneJob)", up2Down, err, child1)
	}

	// ScanWaitingDependentJobIDs with cursor pagination.
	page1, next1, err := env.entities.ScanWaitingDependentJobIDs(ctx, "", 1)
	if err != nil || len(page1) != 1 || page1[0] != child1 || next1 != child1 {
		t.Fatalf("scan page1 = (%v, %q, %v), want ([%s], %q, nil)", page1, next1, err, child1, child1)
	}
	page2, next2, err := env.entities.ScanWaitingDependentJobIDs(ctx, next1, 10)
	if err != nil || len(page2) != 1 || page2[0] != child2 || next2 != "" {
		t.Fatalf("scan page2 = (%v, %q, %v), want ([%s], '', nil)", page2, next2, err, child2)
	}

	// ListDependentJobIDs for up1 returns child1 and child2.
	down1, nextD, err := env.entities.ListDependentJobIDs(ctx, up1, "", 1)
	if err != nil || len(down1) != 1 || down1[0] != child1 || nextD != child1 {
		t.Fatalf("down1 = (%v, %q, %v)", down1, nextD, err)
	}
	down2, nextD2, err := env.entities.ListDependentJobIDs(ctx, up1, nextD, 10)
	if err != nil || len(down2) != 1 || down2[0] != child2 || nextD2 != "" {
		t.Fatalf("down2 = (%v, %q, %v)", down2, nextD2, err)
	}

	// Non-forced prune retains still-queued job and its reverse edges.
	pruned, err := env.entities.PruneWaitingDependentJob(ctx, child1, []string{up1, up2}, false)
	if err != nil || pruned {
		t.Fatalf("non-forced prune of queued child1 = (%v, %v), want (false, nil)", pruned, err)
	}

	// Forced prune removes queued job and its reverse edges (used immediately after dispatch).
	pruned, err = env.entities.PruneWaitingDependentJob(ctx, child1, []string{up1, up2}, true)
	if err != nil || !pruned {
		t.Fatalf("forced prune of child1 = (%v, %v), want (true, nil)", pruned, err)
	}
	// Repeated forced prune returns false.
	pruned, err = env.entities.PruneWaitingDependentJob(ctx, child1, []string{up1, up2}, true)
	if err != nil || pruned {
		t.Fatalf("second forced prune of child1 = (%v, %v), want (false, nil)", pruned, err)
	}
	up2Down, _, err = env.entities.ListDependentJobIDs(ctx, up2, "", 10)
	if err != nil || len(up2Down) != 0 {
		t.Fatalf("up2 downstream after child1 prune = (%v, %v), want empty", up2Down, err)
	}

	// Transition child2 to cancelled, then non-forced prune removes it and its reverse edge.
	rawCancelled, _ := json.Marshal(map[string]any{"id": child2, "tenant_id": "t1", "state": "cancelled"})
	if _, err := env.entities.Save(ctx, domain.KindJob, rawCancelled, 1); err != nil {
		t.Fatalf("save child2 cancelled: %v", err)
	}
	pruned, err = env.entities.PruneWaitingDependentJob(ctx, child2, []string{up1}, false)
	if err != nil || !pruned {
		t.Fatalf("non-forced prune of cancelled child2 = (%v, %v), want (true, nil)", pruned, err)
	}

	remaining, _, err := env.entities.ScanWaitingDependentJobIDs(ctx, "", 10)
	if err != nil || len(remaining) != 0 {
		t.Fatalf("remaining waiting = (%v, %v), want empty", remaining, err)
	}
	up1Down, _, err := env.entities.ListDependentJobIDs(ctx, up1, "", 10)
	if err != nil || len(up1Down) != 0 {
		t.Fatalf("up1 downstream after all prunes = (%v, %v), want empty", up1Down, err)
	}

	// Input validation checks.
	if err := env.entities.RegisterJobDependencies(ctx, child1, []string{child1}); !errors.Is(err, ErrBadInput) {
		t.Fatalf("self-dep err=%v, want ErrBadInput", err)
	}
	if err := env.entities.RegisterJobDependencies(ctx, child1, []string{up1, up1}); !errors.Is(err, ErrBadInput) {
		t.Fatalf("dup-dep err=%v, want ErrBadInput", err)
	}
	if err := env.entities.RegisterJobDependencies(ctx, "job_01J00000000000000000000099", []string{up1}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing job err=%v, want ErrNotFound", err)
	}
}
