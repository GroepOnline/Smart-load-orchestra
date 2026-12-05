package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// seedInflightIdem leaves an idempotency record in the inflight phase, as a
// crash between the entity write and the commit would. The next EnrollNode
// call must recover instead of re-executing the mutation.
func seedInflightIdem(t *testing.T, env *nodeTestEnv, key string, raw []byte, resourceID string) {
	t.Helper()
	rec, err := env.svc.deps.Idempotency.Begin(context.Background(), env.svc.cfg.IdempotencyTenant, "enroll:"+key, hashRequest(raw), resourceID, "", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Outcome != redisstore.IdemStarted {
		t.Fatalf("seed outcome=%v, want STARTED", rec.Outcome)
	}
	env.clock.Advance(6 * time.Second)
}

func TestEnrollRecoversCommittedRegistration(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	resources := domain.Resources{CPUMillis: 2000, MemoryBytes: 2048}
	raw := []byte(`{"capabilities":["linux"],"resources":{"cpu_millis":2000,"memory_bytes":2048}}`)
	regID := env.id(t, domain.KindRegistration)
	seedInflightIdem(t, env, "recover-entity", raw, regID)

	now := env.clock.Now().UTC()
	reg := domain.Registration{
		Envelope:     domain.Envelope{ID: regID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Status:       domain.RegistrationPending,
		Resources:    resources,
		Capabilities: []string{"linux"},
	}
	stored, err := json.Marshal(reg)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindRegistration, stored); err != nil {
		t.Fatal(err)
	}

	enr, status, body, err := env.svc.EnrollNode(ctx, "recover-entity", raw, []string{"linux"}, resources)
	if err != nil {
		t.Fatal(err)
	}
	if status != 201 || enr.ID != regID || string(body) != string(stored) {
		t.Fatalf("recovery = %d %q %q, want 201 %s", status, enr.ID, body, regID)
	}
	if _, _, replay, err := env.svc.EnrollNode(ctx, "recover-entity", raw, []string{"linux"}, resources); err != nil || string(replay) != string(stored) {
		t.Fatalf("replay after recovery = %q, %v", replay, err)
	}
}

func TestEnrollRecoversMissingRegistrationByRecreating(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	resources := domain.Resources{CPUMillis: 1000, MemoryBytes: 1024}
	raw := []byte(`{"capabilities":["linux"],"resources":{"cpu_millis":1000,"memory_bytes":1024}}`)
	regID := env.id(t, domain.KindRegistration)
	seedInflightIdem(t, env, "recover-missing", raw, regID)

	enr, status, _, err := env.svc.EnrollNode(ctx, "recover-missing", raw, []string{"linux"}, resources)
	if err != nil {
		t.Fatal(err)
	}
	if status != 201 || enr.ID != regID {
		t.Fatalf("recreate = %d %q, want 201 with recovered resource id %q", status, enr.ID, regID)
	}
	if _, err := env.svc.GetEnrollment(ctx, regID); err != nil {
		t.Fatalf("recreated registration not readable: %v", err)
	}
}

func TestGetEnrollmentRejectsCorruptDocument(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	regID := env.id(t, domain.KindRegistration)
	if err := env.entities.Create(ctx, domain.KindRegistration, []byte(`{"id":"`+regID+`","revision":"not-a-number"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := env.svc.GetEnrollment(ctx, regID); err == nil || errors.Is(err, ErrNotFound) {
		t.Fatalf("corrupt registration err=%v, want decode error", err)
	}
}

func TestHeartbeatRejectsSystemWithoutPool(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	sysID := env.id(t, domain.KindSystem)
	now := env.clock.Now().UTC()
	sys := domain.System{
		Envelope: domain.Envelope{ID: sysID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Status:   domain.SystemOnline,
	}
	raw, err := json.Marshal(sys)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindSystem, raw); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.svc.Heartbeat(ctx, sysID, "hb-no-pool", []byte(`{}`), 1, domain.Resources{CPUMillis: 1, MemoryBytes: 1}); !errors.Is(err, ErrConflict) {
		t.Fatalf("system without pool err=%v, want ErrConflict", err)
	}
}

func TestHelperErrorBranches(t *testing.T) {
	env := newNodeTestEnv(t)
	if _, err := NewHandler(nil, nil); err == nil {
		t.Fatal("nil service accepted")
	}
	if _, err := NewHandler(env.svc, nil); err == nil {
		t.Fatal("nil authenticator accepted")
	}
	if _, err := principalSubject(httptest.NewRequest("GET", "/", nil)); !errors.Is(err, ErrForbidden) {
		t.Fatalf("missing principal err=%v", err)
	}
	if err := decodeRaw([]byte(`{"a":1} {"b":2}`), &map[string]any{}); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("trailing document err=%v", err)
	}
	if err := decodeRaw([]byte("  "), &map[string]any{}); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("empty document err=%v", err)
	}
	rec := httptest.NewRecorder()
	writeJSON(rec, 200, make(chan int))
	if rec.Code != 500 {
		t.Fatalf("marshal failure status=%d, want 500", rec.Code)
	}
	if got := translateLeaseErr(redisstore.ErrLogLimit); !errors.Is(got, ErrUnprocessable) {
		t.Fatalf("log limit err=%v, want ErrUnprocessable", got)
	}
}

func TestConfigValidationRemainingBranches(t *testing.T) {
	env := newNodeTestEnv(t)
	deps := Dependencies{Entities: env.entities, Store: env.store, Slots: redisstore.NewStandalonePin(newClient(t, env.fake.addr)), Idempotency: newControlTestEnv(t, 16).idem, Clock: env.clock, IDs: env.ids}
	base := Config{AcceptLeaseTTL: time.Second, RunningLeaseTTL: time.Second, IdempotencyInflightTTL: time.Second, IdempotencyDoneTTL: time.Second, IdempotencyTenant: "t", MaxBodyBytes: 1024, MaxLogMessages: 10, MaxLogMessageBytes: 100, MaxStoredLogLines: 100, LogRetentionTTL: time.Second}
	for name, mutate := range map[string]func(*Config){
		"max log messages":      func(c *Config) { c.MaxLogMessages = 0 },
		"max log message bytes": func(c *Config) { c.MaxLogMessageBytes = 0 },
		"max stored log lines":  func(c *Config) { c.MaxStoredLogLines = 0 },
		"log retention ttl":     func(c *Config) { c.LogRetentionTTL = 0 },
	} {
		cfg := base
		mutate(&cfg)
		if _, err := NewService(cfg, deps); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}
