package redisstore

import (
	"context"
	"encoding/json"
	"slices"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestCreateJobBatchAdmissionPersistsMatrixGroupAndReconcilesSlots(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 4)
	es := env.entities

	groupID := "mgrp_test_001"
	failFast := true
	maxParallel := int64(2)
	ids := []string{
		"job_01ARZ3NDEKTSV4RRFFQ69G5FB1",
		"job_01ARZ3NDEKTSV4RRFFQ69G5FB2",
		"job_01ARZ3NDEKTSV4RRFFQ69G5FB3",
		"job_01ARZ3NDEKTSV4RRFFQ69G5FB4",
	}
	entries := make([]JobBatchAdmissionEntry, len(ids))
	for i, id := range ids {
		raw, err := json.Marshal(domain.Job{
			ID: id, SchemaVersion: domain.SchemaV1, Revision: 1,
			TenantID:       "tenant-a",
			PoolID:         "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			SourceID:       "src_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			ProfileID:      "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			TrustTier:      "standard",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
			IdempotencyKey: "matrix-cell-" + id,
			State:          domain.JobQueued,
			JobMatrixConfig: domain.JobMatrixConfig{
				MatrixGroupID: &groupID,
				FailFast:      &failFast,
				MaxParallel:   &maxParallel,
			},
		})
		if err != nil {
			t.Fatalf("marshal %s: %v", id, err)
		}
		entries[i] = JobBatchAdmissionEntry{Payload: raw}
	}

	if err := es.CreateJobBatchAdmission(ctx, "tenant-a", 10, 0, entries); err != nil {
		t.Fatalf("CreateJobBatchAdmission: %v", err)
	}

	activeGroups, nextCursor, err := es.ScanActiveJobMatrixGroups(ctx, "", 10)
	if err != nil {
		t.Fatalf("ScanActiveJobMatrixGroups: %v", err)
	}
	if nextCursor != "" || !slices.Equal(activeGroups, []string{groupID}) {
		t.Fatalf("activeGroups = %v (cursor=%q), want [%s]", activeGroups, nextCursor, groupID)
	}

	state, err := es.LoadJobMatrixGroupState(ctx, groupID)
	if err != nil {
		t.Fatalf("LoadJobMatrixGroupState: %v", err)
	}
	if !state.Found || !state.FailFast || state.MaxParallel != 2 {
		t.Fatalf("unexpected group state: %+v", state)
	}
	if !slices.Equal(state.Members, ids) {
		t.Fatalf("members = %v, want %v", state.Members, ids)
	}
	if !slices.Equal(state.Active, ids[:2]) || !slices.Equal(state.Pending, ids[2:]) {
		t.Fatalf("active=%v pending=%v, want active=%v pending=%v", state.Active, state.Pending, ids[:2], ids[2:])
	}

	promoted, err := es.ReconcileJobMatrixGroupSlots(ctx, groupID, []string{ids[0]}, false)
	if err != nil {
		t.Fatalf("ReconcileJobMatrixGroupSlots(1): %v", err)
	}
	if !slices.Equal(promoted, []string{ids[2]}) {
		t.Fatalf("promoted = %v, want [%s]", promoted, ids[2])
	}

	state, err = es.LoadJobMatrixGroupState(ctx, groupID)
	if err != nil {
		t.Fatalf("LoadJobMatrixGroupState after promote: %v", err)
	}
	if !slices.Equal(state.Active, []string{ids[1], ids[2]}) || !slices.Equal(state.Pending, []string{ids[3]}) {
		t.Fatalf("after promote active=%v pending=%v", state.Active, state.Pending)
	}

	promoted, err = es.ReconcileJobMatrixGroupSlots(ctx, groupID, ids[1:], true)
	if err != nil {
		t.Fatalf("ReconcileJobMatrixGroupSlots(prune): %v", err)
	}
	if len(promoted) != 0 {
		t.Fatalf("promoted on prune = %v, want empty", promoted)
	}
	activeGroups, _, err = es.ScanActiveJobMatrixGroups(ctx, "", 10)
	if err != nil {
		t.Fatalf("ScanActiveJobMatrixGroups after prune: %v", err)
	}
	if len(activeGroups) != 0 {
		t.Fatalf("activeGroups after prune = %v, want empty", activeGroups)
	}
}
