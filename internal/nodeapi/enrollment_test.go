package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestEnrollmentLifecycleAndReplay(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	const subA = "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	const subB = "sys_01ARZ3NDEKTSV4RRFFQ69G5FAW"
	resources := domain.Resources{CPUMillis: 2000, MemoryBytes: 2048}
	raw := []byte(`{"capabilities":["linux"],"resources":{"cpu_millis":2000,"memory_bytes":2048}}`)

	if _, _, _, err := env.svc.EnrollNode(ctx, "", "enroll-empty", raw, []string{"linux"}, resources); !errors.Is(err, ErrForbidden) {
		t.Fatalf("empty subject enroll err=%v, want ErrForbidden", err)
	}

	enr, status, body, err := env.svc.EnrollNode(ctx, subA, "enroll-1", raw, []string{"linux"}, resources)
	if err != nil {
		t.Fatal(err)
	}
	if status != 202 || enr.Status != domain.RegistrationPending || len(body) == 0 {
		t.Fatalf("bad enrollment: %d %#v", status, enr)
	}
	indexed, _, err := env.entities.ListRegistrationStatusIDs(ctx, domain.RegistrationPending, "", 10)
	if err != nil {
		t.Fatalf("ListRegistrationStatusIDs: %v", err)
	}
	if len(indexed) != 1 || indexed[0] != enr.ID {
		t.Fatalf("pending registration index=%v, want [%s]", indexed, enr.ID)
	}
	_, replayStatus, replayBody, err := env.svc.EnrollNode(ctx, subA, "enroll-1", raw, []string{"linux"}, resources)
	if err != nil {
		t.Fatal(err)
	}
	if replayStatus != 202 || string(replayBody) != string(body) {
		t.Fatalf("replay mismatch")
	}

	// Same Idempotency-Key from a different subject must not collide or replay Subject A's registration.
	rawB := []byte(`{"capabilities":["linux","arm64"],"resources":{"cpu_millis":4000,"memory_bytes":4096}}`)
	enrB, statusB, bodyB, err := env.svc.EnrollNode(ctx, subB, "enroll-1", rawB, []string{"linux", "arm64"}, domain.Resources{CPUMillis: 4000, MemoryBytes: 4096})
	if err != nil {
		t.Fatalf("subject B enroll with shared idempotency key: %v", err)
	}
	if statusB != 202 || len(bodyB) == 0 || enrB.ID == enr.ID {
		t.Fatalf("subject B collided with subject A: status=%d enrA=%s enrB=%s", statusB, enr.ID, enrB.ID)
	}

	// Persisted registration stores the owning subject.
	storedRaw, _, err := env.entities.Load(ctx, domain.KindRegistration, enr.ID)
	if err != nil {
		t.Fatalf("load registration: %v", err)
	}
	var stored domain.Registration
	if err := json.Unmarshal(storedRaw, &stored); err != nil {
		t.Fatalf("decode stored registration: %v", err)
	}
	if stored.OwnerSubject != subA {
		t.Fatalf("stored owner_subject=%q, want %q", stored.OwnerSubject, subA)
	}

	got, err := env.svc.GetEnrollment(ctx, subA, enr.ID)
	if err != nil || got.ID != enr.ID {
		t.Fatalf("get enrollment: %#v %v", got, err)
	}
	if _, err := env.svc.GetEnrollment(ctx, subB, enr.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cross-subject get enrollment err=%v, want ErrNotFound", err)
	}
	if _, err := env.svc.GetEnrollment(ctx, subA, enrB.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cross-subject get enrollment B err=%v, want ErrNotFound", err)
	}
	if _, err := env.svc.GetEnrollment(ctx, "", enr.ID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("empty subject get enrollment err=%v, want ErrForbidden", err)
	}
	if _, err := env.svc.GetEnrollment(ctx, subA, "reg_missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing err=%v", err)
	}

	// Legacy/unowned registration without owner_subject fails closed.
	unownedID := env.id(t, domain.KindRegistration)
	now := env.clock.Now().UTC()
	unownedRaw, err := json.Marshal(domain.Registration{
		Envelope:     domain.Envelope{ID: unownedID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Status:       domain.RegistrationPending,
		Resources:    resources,
		Capabilities: []string{"linux"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindRegistration, unownedRaw); err != nil {
		t.Fatal(err)
	}
	if _, err := env.svc.GetEnrollment(ctx, subA, unownedID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unowned registration err=%v, want ErrNotFound", err)
	}

	if _, _, _, err := env.svc.EnrollNode(ctx, subA, "bad", []byte(`{}`), nil, resources); err == nil {
		t.Fatal("invalid enrollment accepted")
	}
}

func TestEnrollmentScopeSeparatesDelimitedSubjects(t *testing.T) {
	env := newNodeTestEnv(t)
	enroll := func(sub, key string) string {
		t.Helper()
		reg, _, _, err := env.svc.EnrollNode(t.Context(), sub, key, []byte("{}"), []string{"linux"}, domain.Resources{CPUMillis: 1, MemoryBytes: 1})
		if err != nil {
			t.Fatal(err)
		}
		return reg.ID
	}
	if enroll("runner:one", "key") == enroll("runner", "one:key") {
		t.Fatal("overlapping subject and key replayed another registration")
	}
}

func TestEnrollmentRecoversOriginalID(t *testing.T) {
	for _, stored := range []bool{false, true} {
		env := newNodeTestEnv(t)
		svc := env.svc
		ctx := t.Context()
		const subject = "runner"
		key := "enroll/" + hashRequest([]byte(subject)) + ":retry"
		body := []byte(`{"capabilities":["linux"],"resources":{"cpu_millis":2,"memory_bytes":4}}`)
		resources := domain.Resources{CPUMillis: 2, MemoryBytes: 4}
		id := env.id(t, domain.KindRegistration)
		if _, err := svc.deps.Idempotency.Begin(ctx, svc.cfg.IdempotencyTenant, key, hashRequest(body), id, "", svc.cfg.IdempotencyTTL); err != nil {
			t.Fatal(err)
		}
		now := env.clock.Now().UTC()
		if stored {
			reg := domain.Registration{
				Envelope:     domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				OwnerSubject: subject, Status: domain.RegistrationPending, Resources: resources, Capabilities: []string{"linux"},
			}
			raw, err := json.Marshal(reg)
			if err != nil {
				t.Fatal(err)
			}
			if err := env.entities.Create(ctx, domain.KindRegistration, raw); err != nil {
				t.Fatal(err)
			}
		}
		env.clock.Advance(svc.cfg.IdempotencyTTL)
		for range 2 {
			got, status, _, err := svc.EnrollNode(ctx, subject, "retry", body, []string{"linux"}, resources)
			if err != nil || status != 202 || got.ID != id || (stored && !got.CreatedAt.Equal(now)) {
				t.Fatalf("recovery stored=%v: got %+v, status=%d err=%v, want %s", stored, got, status, err, id)
			}
		}
	}
}

type faultyRegistrationIndexerStore struct {
	*redisstore.EntityStore
	syncErr   error
	removeErr error
}

func (f *faultyRegistrationIndexerStore) SyncRegistrationStatusIndex(ctx context.Context, id string, status domain.RegistrationStatus) error {
	if f.syncErr != nil {
		return f.syncErr
	}
	return f.EntityStore.SyncRegistrationStatusIndex(ctx, id, status)
}

func (f *faultyRegistrationIndexerStore) Remove(ctx context.Context, kind domain.EntityKind, id string, ifMatch int64) error {
	if f.removeErr != nil {
		return f.removeErr
	}
	return f.EntityStore.Remove(ctx, kind, id, ifMatch)
}

func TestEnrollmentStatusIndexSyncFailureRollsBackAndAllowsRetry(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	const subA = "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	errSync := errors.New("status index unavailable")
	faulty := &faultyRegistrationIndexerStore{EntityStore: env.entities, syncErr: errSync}
	env.svc.deps.Entities = faulty

	resources := domain.Resources{CPUMillis: 2000, MemoryBytes: 2048}
	raw := []byte(`{"capabilities":["linux"],"resources":{"cpu_millis":2000,"memory_bytes":2048}}`)

	if _, _, _, err := env.svc.EnrollNode(ctx, subA, "enroll-sync-fail", raw, []string{"linux"}, resources); !errors.Is(err, errSync) {
		t.Fatalf("first EnrollNode err=%v, want %v", err, errSync)
	}
	items, _, err := env.entities.Scan(ctx, domain.KindRegistration, "", 10)
	if err != nil {
		t.Fatalf("Scan registrations: %v", err)
	}
	if len(items) != 0 {
		t.Fatalf("expected rolled-back registration store to be empty, got %d items", len(items))
	}

	faulty.syncErr = nil
	enr, status, body, err := env.svc.EnrollNode(ctx, subA, "enroll-sync-fail", raw, []string{"linux"}, resources)
	if err != nil {
		t.Fatalf("immediate retry EnrollNode err=%v", err)
	}
	if status != 202 || enr.Status != domain.RegistrationPending || len(body) == 0 {
		t.Fatalf("unexpected retry enrollment: status=%d enr=%#v", status, enr)
	}
	indexed, _, err := env.entities.ListRegistrationStatusIDs(ctx, domain.RegistrationPending, "", 10)
	if err != nil {
		t.Fatalf("ListRegistrationStatusIDs: %v", err)
	}
	if len(indexed) != 1 || indexed[0] != enr.ID {
		t.Fatalf("pending registration index=%v, want [%s]", indexed, enr.ID)
	}
}

func TestEnrollmentStatusIndexSyncFailureRecoversWhenRollbackFails(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	const subA = "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	errSync := errors.New("status index unavailable")
	errRemove := errors.New("rollback unavailable")
	faulty := &faultyRegistrationIndexerStore{EntityStore: env.entities, syncErr: errSync, removeErr: errRemove}
	env.svc.deps.Entities = faulty

	resources := domain.Resources{CPUMillis: 2000, MemoryBytes: 2048}
	raw := []byte(`{"capabilities":["linux"],"resources":{"cpu_millis":2000,"memory_bytes":2048}}`)

	if _, _, _, err := env.svc.EnrollNode(ctx, subA, "enroll-recover", raw, []string{"linux"}, resources); !errors.Is(err, errSync) {
		t.Fatalf("first EnrollNode err=%v, want %v", err, errSync)
	}
	items, _, err := env.entities.Scan(ctx, domain.KindRegistration, "", 10)
	if err != nil || len(items) != 1 {
		t.Fatalf("expected 1 persisted registration after failed rollback, got %d err=%v", len(items), err)
	}
	var persisted domain.Registration
	if err := json.Unmarshal(items[0], &persisted); err != nil {
		t.Fatalf("unmarshal persisted registration: %v", err)
	}

	faulty.syncErr = nil
	faulty.removeErr = nil
	if _, _, _, err := env.svc.EnrollNode(ctx, subA, "enroll-recover", raw, []string{"linux"}, resources); !errors.Is(err, redisstore.ErrIdempotencyInflight) {
		t.Fatalf("inflight retry err=%v, want ErrIdempotencyInflight", err)
	}

	env.clock.Advance(2 * time.Minute)
	enr, status, body, err := env.svc.EnrollNode(ctx, subA, "enroll-recover", raw, []string{"linux"}, resources)
	if err != nil {
		t.Fatalf("recovery EnrollNode err=%v", err)
	}
	if status != 202 || enr.ID != persisted.ID || len(body) == 0 {
		t.Fatalf("recovery enrollment mismatch: status=%d id=%q want=%q", status, enr.ID, persisted.ID)
	}
	items, _, err = env.entities.Scan(ctx, domain.KindRegistration, "", 10)
	if err != nil || len(items) != 1 {
		t.Fatalf("expected exactly 1 registration after recovery, got %d err=%v", len(items), err)
	}
	indexed, _, err := env.entities.ListRegistrationStatusIDs(ctx, domain.RegistrationPending, "", 10)
	if err != nil {
		t.Fatalf("ListRegistrationStatusIDs: %v", err)
	}
	if len(indexed) != 1 || indexed[0] != persisted.ID {
		t.Fatalf("pending registration index=%v, want [%s]", indexed, persisted.ID)
	}
	replayed, replayStatus, replayBody, err := env.svc.EnrollNode(ctx, subA, "enroll-recover", raw, []string{"linux"}, resources)
	if err != nil || replayStatus != 202 || replayed.ID != persisted.ID || string(replayBody) != string(body) {
		t.Fatalf("post-recovery replay mismatch: status=%d id=%q err=%v", replayStatus, replayed.ID, err)
	}
}
