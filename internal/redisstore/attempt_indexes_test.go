package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestAttemptJobIndexCRUDPaginationAndLatest(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	if _, err := AttemptJobIndexKey(""); !errors.Is(err, ErrKey) {
		t.Fatalf("empty job id err=%v, want ErrKey", err)
	}
	if _, err := AttemptJobIndexKey("bad{id"); !errors.Is(err, ErrKey) {
		t.Fatalf("brace job id err=%v, want ErrKey", err)
	}
	idxKey, err := AttemptJobIndexKey("job_01")
	if err != nil {
		t.Fatalf("AttemptJobIndexKey: %v", err)
	}
	entKey, err := EntitySlotKey(domain.KindAttempt, "att_01")
	if err != nil {
		t.Fatalf("EntitySlotKey: %v", err)
	}
	if HashTag(idxKey) != HashTag(entKey) {
		t.Fatalf("index key %q and entity key %q must share hash tag", idxKey, entKey)
	}

	att1 := json.RawMessage(`{"id":"att_01ARZ3NDEKTSV4RRFFQ69G5FA1","revision":1,"job_id":"job_01","system_id":"sys_1"}`)
	att2 := json.RawMessage(`{"id":"att_01ARZ3NDEKTSV4RRFFQ69G5FA2","revision":1,"job_id":"job_01","system_id":"sys_1"}`)
	att3 := json.RawMessage(`{"id":"att_01ARZ3NDEKTSV4RRFFQ69G5FA3","revision":1,"job_id":"job_01","system_id":"sys_1"}`)
	other := json.RawMessage(`{"id":"att_01ARZ3NDEKTSV4RRFFQ69G5FA9","revision":1,"job_id":"job_02","system_id":"sys_1"}`)
	for _, raw := range []json.RawMessage{att1, att2, att3, other} {
		if err := env.entities.Create(ctx, domain.KindAttempt, raw); err != nil {
			t.Fatalf("Create attempt: %v", err)
		}
	}

	// Paginated lookup for job_01 returns only job_01 attempts in deterministic order.
	page1, next1, err := env.entities.ListJobAttempts(ctx, "job_01", "", 2)
	if err != nil {
		t.Fatalf("ListJobAttempts page1: %v", err)
	}
	if len(page1) != 2 || next1 != "att_01ARZ3NDEKTSV4RRFFQ69G5FA2" {
		t.Fatalf("page1 len=%d next=%q", len(page1), next1)
	}
	page2, next2, err := env.entities.ListJobAttempts(ctx, "job_01", next1, 2)
	if err != nil {
		t.Fatalf("ListJobAttempts page2: %v", err)
	}
	if len(page2) != 1 || next2 != "" {
		t.Fatalf("page2 len=%d next=%q", len(page2), next2)
	}

	// LatestJobAttemptID returns the greatest attempt ID for job_01.
	latest, found, err := env.entities.LatestJobAttemptID(ctx, "job_01")
	if err != nil || !found || latest != "att_01ARZ3NDEKTSV4RRFFQ69G5FA3" {
		t.Fatalf("LatestJobAttemptID=(%q, %v, %v)", latest, found, err)
	}

	// Unknown/queued job has no attempts.
	emptyPage, emptyNext, err := env.entities.ListJobAttempts(ctx, "job_empty", "", 10)
	if err != nil || len(emptyPage) != 0 || emptyNext != "" {
		t.Fatalf("empty ListJobAttempts=(%d, %q, %v)", len(emptyPage), emptyNext, err)
	}
	if latest, found, err := env.entities.LatestJobAttemptID(ctx, "job_empty"); err != nil || found || latest != "" {
		t.Fatalf("empty LatestJobAttemptID=(%q, %v, %v)", latest, found, err)
	}

	// Removing latest attempt updates LatestJobAttemptID to att2.
	if err := env.entities.Remove(ctx, domain.KindAttempt, "att_01ARZ3NDEKTSV4RRFFQ69G5FA3", 1); err != nil {
		t.Fatalf("Remove attempt: %v", err)
	}
	latest, found, err = env.entities.LatestJobAttemptID(ctx, "job_01")
	if err != nil || !found || latest != "att_01ARZ3NDEKTSV4RRFFQ69G5FA2" {
		t.Fatalf("LatestJobAttemptID after remove=(%q, %v, %v)", latest, found, err)
	}

	// Stale index member (no backing entity) is pruned transparently.
	if err := env.entities.SyncAttemptJobIndex(ctx, "job_01", "att_01ARZ3NDEKTSV4RRFFQ69G5FZZ"); err != nil {
		t.Fatalf("SyncAttemptJobIndex stale: %v", err)
	}
	latest, found, err = env.entities.LatestJobAttemptID(ctx, "job_01")
	if err != nil || !found || latest != "att_01ARZ3NDEKTSV4RRFFQ69G5FA2" {
		t.Fatalf("LatestJobAttemptID after stale prune=(%q, %v, %v)", latest, found, err)
	}

	// Input validation errors.
	if _, _, err := env.entities.ListJobAttempts(ctx, "job_01", "", 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("limit=0 err=%v, want ErrBadInput", err)
	}
	if _, _, err := env.entities.ListJobAttempts(ctx, "job_01", "bad{cursor", 2); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad cursor err=%v, want ErrBadInput", err)
	}
	if _, _, err := env.entities.ListJobAttempts(ctx, "bad{job", "", 2); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad job err=%v, want ErrBadInput", err)
	}
	if _, _, err := env.entities.LatestJobAttemptID(ctx, "bad{job"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad job latest err=%v, want ErrBadInput", err)
	}
	if err := env.entities.SyncAttemptJobIndex(ctx, "job_01", "bad{att"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad att sync err=%v, want ErrBadInput", err)
	}
	if err := env.entities.RemoveAttemptJobIndex(ctx, "job_01", "bad{att"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad att remove err=%v, want ErrBadInput", err)
	}
}
