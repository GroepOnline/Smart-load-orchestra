package nodeapi

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type nodeTestEnv struct {
	fake     *fakeServer
	clock    *testClock
	svc      *Service
	store    *redisstore.Store
	ids      *domain.ULIDGenerator
	entities *redisstore.EntityStore
}

func newNodeTestEnv(t *testing.T) *nodeTestEnv {
	t.Helper()
	base := newControlTestEnv(t, 16)
	pin := redisstore.NewStandalonePin(newClient(t, base.fake.addr))
	store, err := redisstore.NewStore(pin, base.clock)
	if err != nil {
		t.Fatal(err)
	}
	ids, err := domain.NewULIDGenerator(base.clock, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		AcceptLeaseTTL:         20 * time.Second,
		RunningLeaseTTL:        45 * time.Second,
		IdempotencyInflightTTL: 5 * time.Second,
		IdempotencyDoneTTL:     time.Minute,
		IdempotencyTenant:      "node-test",
		MaxBodyBytes:           1 << 20,
		MaxLogMessages:         100,
		MaxLogMessageBytes:     1024,
		MaxStoredLogLines:      1000,
		LogRetentionTTL:        time.Minute,
		WritePin:               redisstore.Pin{},
	}
	svc, err := NewService(cfg, Dependencies{
		Entities:    base.entities,
		Store:       store,
		Slots:       pin,
		Idempotency: base.idem,
		Clock:       base.clock,
		IDs:         ids,
	})
	if err != nil {
		t.Fatal(err)
	}
	return &nodeTestEnv{fake: base.fake, clock: base.clock, svc: svc, store: store, ids: ids, entities: base.entities}
}

func (e *nodeTestEnv) id(t *testing.T, kind domain.EntityKind) string {
	t.Helper()
	id, err := e.ids.NewEntityID(kind)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func (e *nodeTestEnv) createSystem(t *testing.T, status domain.SystemStatus) (string, string) {
	t.Helper()
	poolID := e.id(t, domain.KindPool)
	sysID := e.id(t, domain.KindSystem)
	now := e.clock.Now().UTC()
	sys := domain.System{
		Envelope:      domain.Envelope{ID: sysID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		AdapterTypeID: e.id(t, domain.KindAdapterType), PoolID: poolID, Tier: 1,
		Resources:          domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
		SupportedIsolation: []string{"moby-rootless"},
		HandoffModes:       []domain.HandoffMode{domain.HandoffJITEphemeral},
		Capabilities:       []string{"linux"}, Labels: []string{"amd64"}, TrustPolicy: "trusted",
		MaxConcurrency: 2, Status: status,
	}
	raw, err := json.Marshal(sys)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.entities.Create(context.Background(), domain.KindSystem, raw); err != nil {
		t.Fatal(err)
	}
	return poolID, sysID
}

func (e *nodeTestEnv) offerAttempt(t *testing.T, poolID, sysID, attemptID, jobID string, kind domain.HandoffMode, isolation string, estimated int64) {
	t.Helper()
	key, err := redisstore.PoolAttemptKey(poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	now := strconv.FormatInt(e.clock.Now().UnixMilli(), 10)
	e.fake.mu.Lock()
	defer e.fake.mu.Unlock()
	att := e.fake.hash(key)
	att["state"] = "offered"
	att["kind"] = string(kind)
	att["sys"] = sysID
	att["job"] = jobID
	att["isolation"] = isolation
	att["estimated_units"] = strconv.FormatInt(estimated, 10)
	att["revision"] = "0"
	att["created_ms"] = now
	att["updated_ms"] = now
}

func TestEnrollmentLifecycleAndReplay(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	resources := domain.Resources{CPUMillis: 2000, MemoryBytes: 2048}
	raw := []byte(`{"capabilities":["linux"],"resources":{"cpu_millis":2000,"memory_bytes":2048}}`)
	enr, status, body, err := env.svc.EnrollNode(ctx, "enroll-1", raw, []string{"linux"}, resources)
	if err != nil {
		t.Fatal(err)
	}
	if status != 201 || enr.Status != domain.RegistrationPending || len(body) == 0 {
		t.Fatalf("bad enrollment: %d %#v", status, enr)
	}
	_, replayStatus, replayBody, err := env.svc.EnrollNode(ctx, "enroll-1", raw, []string{"linux"}, resources)
	if err != nil {
		t.Fatal(err)
	}
	if replayStatus != 201 || string(replayBody) != string(body) {
		t.Fatalf("replay mismatch")
	}
	got, err := env.svc.GetEnrollment(ctx, enr.ID)
	if err != nil || got.ID != enr.ID {
		t.Fatalf("get enrollment: %#v %v", got, err)
	}
	if _, err := env.svc.GetEnrollment(ctx, "reg_missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing err=%v", err)
	}
	if _, _, _, err := env.svc.EnrollNode(ctx, "bad", []byte(`{}`), nil, resources); err == nil {
		t.Fatal("invalid enrollment accepted")
	}
}

func TestLeaseLifecycleLogsCompletionAndReplay(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	resources := domain.Resources{CPUMillis: 4000, MemoryBytes: 4096}
	hbRaw := []byte(`{"available_slots":1,"resources":{"cpu_millis":4000,"memory_bytes":4096}}`)
	status, body, err := env.svc.Heartbeat(ctx, sysID, "hb-1", hbRaw, 1, resources)
	if err != nil || status != 202 || len(body) == 0 {
		t.Fatalf("heartbeat: %d %v", status, err)
	}
	if st, replay, err := env.svc.Heartbeat(ctx, sysID, "hb-1", hbRaw, 1, resources); err != nil || st != 202 || string(replay) != string(body) {
		t.Fatalf("heartbeat replay")
	}

	attemptID := env.id(t, domain.KindAttempt)
	jobID := env.id(t, domain.KindJob)
	env.offerAttempt(t, poolID, sysID, attemptID, jobID, domain.HandoffJITEphemeral, "moby-rootless", 1)

	claimRaw := []byte(`{"attempt_id":"` + attemptID + `"}`)
	att, status, claimBody, err := env.svc.ClaimLease(ctx, sysID, "claim-1", claimRaw, attemptID)
	if err != nil || status != 200 {
		t.Fatalf("claim: %d %v", status, err)
	}
	if att.State != domain.AttemptClaimed || att.FenceToken != 1 || att.SystemID != sysID {
		t.Fatalf("bad claim %#v", att)
	}
	if _, st, replay, err := env.svc.ClaimLease(ctx, sysID, "claim-1", claimRaw, attemptID); err != nil || st != 200 || string(replay) != string(claimBody) {
		t.Fatalf("claim replay")
	}

	if err := env.svc.AppendAttemptLogs(ctx, sysID, attemptID, att.FenceToken, 0, []string{"one", "two"}, "log-1", []byte(`{"offset":0,"messages":["one","two"]}`)); err != nil {
		t.Fatal(err)
	}
	if err := env.svc.AppendAttemptLogs(ctx, sysID, attemptID, att.FenceToken+1, 2, []string{"bad"}, "log-bad", []byte(`{}`)); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale log fence=%v", err)
	}

	renewRaw := []byte(`{}`)
	renewed, status, renewBody, err := env.svc.RenewLease(ctx, sysID, attemptID, att.FenceToken, "renew-1", renewRaw)
	if err != nil || status != 200 {
		t.Fatalf("renew: %d %v", status, err)
	}
	if renewed.State != domain.AttemptRunning || renewed.Revision <= att.Revision {
		t.Fatalf("bad renew %#v", renewed)
	}
	if _, st, replay, err := env.svc.RenewLease(ctx, sysID, attemptID, att.FenceToken, "renew-1", renewRaw); err != nil || st != 200 || string(replay) != string(renewBody) {
		t.Fatalf("renew replay")
	}
	if _, _, _, err := env.svc.RenewLease(ctx, sysID, attemptID, att.FenceToken+9, "renew-stale", renewRaw); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale renew=%v", err)
	}

	completeRaw := []byte(`{"exit_code":0,"completion_id":"cmp"}`)
	done, status, completeBody, err := env.svc.CompleteAttempt(ctx, sysID, attemptID, att.FenceToken, 0, "complete-1", completeRaw)
	if err != nil || status != 200 {
		t.Fatalf("complete: %d %v", status, err)
	}
	if done.State != domain.AttemptSucceeded {
		t.Fatalf("bad completion %#v", done)
	}
	if _, st, replay, err := env.svc.CompleteAttempt(ctx, sysID, attemptID, att.FenceToken, 0, "complete-1", completeRaw); err != nil || st != 200 || string(replay) != string(completeBody) {
		t.Fatalf("complete replay")
	}
}

func TestOfflineAndWrongSystemCannotClaim(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	_, otherID := env.createSystem(t, domain.SystemPaused)
	attemptID := env.id(t, domain.KindAttempt)
	jobID := env.id(t, domain.KindJob)
	key, _ := redisstore.PoolSystemKey(poolID, sysID)
	env.fake.mu.Lock()
	env.fake.hash(key)["status"] = "online"
	env.fake.mu.Unlock()
	env.offerAttempt(t, poolID, sysID, attemptID, jobID, domain.HandoffJITEphemeral, "moby-rootless", 1)
	if _, _, _, err := env.svc.ClaimLease(ctx, otherID, "claim-off", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID); !errors.Is(err, ErrConflict) {
		t.Fatalf("offline claim=%v", err)
	}
	if _, _, _, err := env.svc.ClaimLease(ctx, otherID, "claim-other", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID); err == nil {
		t.Fatal("wrong system claim accepted")
	}
}

func TestValidationAndErrorBranches(t *testing.T) {
	env := newNodeTestEnv(t)
	validCfg := Config{AcceptLeaseTTL: time.Second, RunningLeaseTTL: time.Second, IdempotencyInflightTTL: time.Second, IdempotencyDoneTTL: time.Second, IdempotencyTenant: "t", MaxBodyBytes: 1024, MaxLogMessages: 10, MaxLogMessageBytes: 100, MaxStoredLogLines: 100, LogRetentionTTL: time.Second, WritePin: redisstore.Pin{}}
	validDeps := Dependencies{Entities: env.entities, Store: env.store, Slots: redisstore.NewStandalonePin(newClient(t, env.fake.addr)), Idempotency: newControlTestEnv(t, 16).idem, Clock: env.clock, IDs: env.ids}
	if _, err := NewService(Config{}, validDeps); err == nil {
		t.Fatal("empty config accepted")
	}
	badTTL := validCfg
	badTTL.AcceptLeaseTTL = 0
	if _, err := NewService(badTTL, validDeps); err == nil {
		t.Fatal("bad accept ttl accepted")
	}
	badDeps := validDeps
	badDeps.Entities = nil
	if _, err := NewService(validCfg, badDeps); err == nil {
		t.Fatal("nil entities accepted")
	}
	badDeps = validDeps
	badDeps.Store = nil
	if _, err := NewService(validCfg, badDeps); err == nil {
		t.Fatal("nil store accepted")
	}
	badDeps = validDeps
	badDeps.Slots = nil
	if _, err := NewService(validCfg, badDeps); err == nil {
		t.Fatal("nil slots accepted")
	}
	badDeps = validDeps
	badDeps.Idempotency = nil
	if _, err := NewService(validCfg, badDeps); err == nil {
		t.Fatal("nil idem accepted")
	}
	badDeps = validDeps
	badDeps.Clock = nil
	if _, err := NewService(validCfg, badDeps); err == nil {
		t.Fatal("nil clock accepted")
	}
	badDeps = validDeps
	badDeps.IDs = nil
	if _, err := NewService(validCfg, badDeps); err == nil {
		t.Fatal("nil ids accepted")
	}

	ctx := context.Background()
	if _, _, err := env.svc.Heartbeat(ctx, "missing", "h", []byte(`{}`), -1, domain.Resources{}); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("heartbeat validation=%v", err)
	}
	if _, _, _, err := env.svc.ClaimLease(ctx, "missing", "c", []byte(`{}`), ""); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("claim validation=%v", err)
	}
	if _, _, _, err := env.svc.ClaimLease(ctx, "missing", "c", []byte(`{}`), "att_x"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing system=%v", err)
	}
	if _, _, _, err := env.svc.RenewLease(ctx, "missing", "att_x", 1, "r", []byte(`{}`)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("renew missing=%v", err)
	}
	if _, _, _, err := env.svc.CompleteAttempt(ctx, "missing", "att_x", 1, 1, "c", []byte(`{}`)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("complete missing=%v", err)
	}
	if got := outcomeForExit(2); got != redisstore.OutcomeFailed {
		t.Fatalf("outcome=%v", got)
	}
	for in, want := range map[error]error{
		redisstore.ErrNoAttempt:           ErrNotFound,
		redisstore.ErrFenceMismatch:       ErrConflict,
		redisstore.ErrNotHolder:           ErrForbidden,
		redisstore.ErrSystemNotOnline:     ErrConflict,
		redisstore.ErrAttemptNotClaimable: ErrConflict,
		redisstore.ErrAttemptState:        ErrConflict,
		redisstore.ErrNoLease:             ErrConflict,
	} {
		if got := translateLeaseErr(in); !errors.Is(got, want) {
			t.Errorf("translate %v = %v, want %v", in, got, want)
		}
	}
}

func TestAttemptReadAndLogStateBranches(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID := env.id(t, domain.KindAttempt)
	key, err := redisstore.PoolAttemptKey(poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	env.fake.mu.Lock()
	h := env.fake.hash(key)
	h["state"] = string(domain.AttemptClaimed)
	h["kind"] = string(domain.HandoffJITEphemeral)
	h["sys"] = sysID
	h["job"] = env.id(t, domain.KindJob)
	h["isolation"] = "moby-rootless"
	h["estimated_units"] = "2"
	h["fence"] = "7"
	h["lease_exp"] = "1"
	h["revision"] = "3"
	h["measured_usage"] = "5"
	env.fake.mu.Unlock()

	otherID := env.id(t, domain.KindSystem)
	now := env.clock.Now().UTC()
	other := domain.System{Envelope: domain.Envelope{ID: otherID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, AdapterTypeID: env.id(t, domain.KindAdapterType), PoolID: poolID, Tier: 1, Resources: domain.Resources{CPUMillis: 1, MemoryBytes: 1}, SupportedIsolation: []string{"moby-rootless"}, HandoffModes: []domain.HandoffMode{domain.HandoffJITEphemeral}, Capabilities: []string{"linux"}, Labels: []string{"amd64"}, TrustPolicy: "trusted", MaxConcurrency: 1, Status: domain.SystemOnline}
	oraw, _ := json.Marshal(other)
	if err := env.entities.Create(ctx, domain.KindSystem, oraw); err != nil {
		t.Fatal(err)
	}
	att, err := env.svc.readAttempt(ctx, poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if att.MeasuredUsage == nil || *att.MeasuredUsage != 5 || !att.CreatedAt.IsZero() {
		t.Fatalf("bad read %#v", att)
	}
	if err := env.svc.AppendAttemptLogs(ctx, otherID, attemptID, 7, 0, []string{"x"}, "l-holder", []byte(`{}`)); !errors.Is(err, ErrForbidden) {
		t.Fatalf("holder=%v", err)
	}
	if err := env.svc.AppendAttemptLogs(ctx, sysID, attemptID, 7, 0, []string{"x"}, "l-expired", []byte(`{}`)); !errors.Is(err, ErrConflict) {
		t.Fatalf("expired=%v", err)
	}
	h["lease_exp"] = "9999999999999"
	h["state"] = string(domain.AttemptSucceeded)
	if err := env.svc.AppendAttemptLogs(ctx, sysID, attemptID, 7, 0, []string{"x"}, "l-state", []byte(`{}`)); !errors.Is(err, ErrConflict) {
		t.Fatalf("state=%v", err)
	}
	if _, err := env.svc.readAttempt(ctx, poolID, env.id(t, domain.KindAttempt)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing attempt=%v", err)
	}
}

func TestConfigValidationBranches(t *testing.T) {
	env := newNodeTestEnv(t)
	deps := Dependencies{Entities: env.entities, Store: env.store, Slots: redisstore.NewStandalonePin(newClient(t, env.fake.addr)), Idempotency: newControlTestEnv(t, 16).idem, Clock: env.clock, IDs: env.ids}
	base := Config{AcceptLeaseTTL: time.Second, RunningLeaseTTL: time.Second, IdempotencyInflightTTL: time.Second, IdempotencyDoneTTL: time.Second, IdempotencyTenant: "t", MaxBodyBytes: 1024, MaxLogMessages: 10, MaxLogMessageBytes: 100, MaxStoredLogLines: 100, LogRetentionTTL: time.Second}
	for name, mutate := range map[string]func(*Config){
		"running":           func(c *Config) { c.RunningLeaseTTL = 0 },
		"idem inflight ttl": func(c *Config) { c.IdempotencyInflightTTL = 0 },
		"idem done ttl":     func(c *Config) { c.IdempotencyDoneTTL = 0 },
		"tenant":            func(c *Config) { c.IdempotencyTenant = "" },
		"max body":          func(c *Config) { c.MaxBodyBytes = 0 },
	} {
		cfg := base
		mutate(&cfg)
		if _, err := NewService(cfg, deps); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

func TestAbortIdemOnFailurePaths(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	resources := domain.Resources{CPUMillis: 4000, MemoryBytes: 4096}

	hbRaw := []byte(`{"available_slots":1}`)
	if _, _, err := env.svc.Heartbeat(ctx, "sys_missing", "idem-hb-retry", hbRaw, 1, resources); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing heartbeat err=%v", err)
	}
	if _, _, err := env.svc.Heartbeat(ctx, "sys_missing", "idem-hb-retry", hbRaw, 1, resources); !errors.Is(err, ErrNotFound) {
		t.Fatalf("retry heartbeat after abort err=%v, want ErrNotFound (not inflight)", err)
	}
	if _, _, err := env.svc.Heartbeat(ctx, sysID, "idem-hb-ok", hbRaw, 1, resources); err != nil {
		t.Fatalf("online heartbeat err=%v", err)
	}

	attemptID := env.id(t, domain.KindAttempt)
	jobID := env.id(t, domain.KindJob)
	claimRaw := []byte(`{"attempt_id":"` + attemptID + `"}`)
	if _, _, _, err := env.svc.ClaimLease(ctx, sysID, "idem-claim-retry", claimRaw, attemptID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing attempt claim err=%v", err)
	}
	env.offerAttempt(t, poolID, sysID, attemptID, jobID, domain.HandoffJITEphemeral, "moby-rootless", 1)
	att, status, _, err := env.svc.ClaimLease(ctx, sysID, "idem-claim-retry", claimRaw, attemptID)
	if err != nil || status != 200 {
		t.Fatalf("retry claim after abort: status=%d err=%v", status, err)
	}

	logRaw := []byte(`{"offset":0,"messages":["hello"]}`)
	if err := env.svc.AppendAttemptLogs(ctx, sysID, attemptID, att.FenceToken+99, 0, []string{"hello"}, "idem-log-retry", logRaw); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale log fence err=%v", err)
	}
	if err := env.svc.AppendAttemptLogs(ctx, sysID, attemptID, att.FenceToken, 0, []string{"hello"}, "idem-log-retry", logRaw); err != nil {
		t.Fatalf("retry log after abort err=%v", err)
	}

	renewRaw := []byte(`{}`)
	if _, _, _, err := env.svc.RenewLease(ctx, sysID, attemptID, att.FenceToken+99, "idem-renew-retry", renewRaw); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale renew fence err=%v", err)
	}
	if _, status, _, err := env.svc.RenewLease(ctx, sysID, attemptID, att.FenceToken, "idem-renew-retry", renewRaw); err != nil || status != 200 {
		t.Fatalf("retry renew after abort: status=%d err=%v", status, err)
	}

	completeRaw := []byte(`{"exit_code":0,"completion_id":"cmp"}`)
	if _, _, _, err := env.svc.CompleteAttempt(ctx, sysID, attemptID, att.FenceToken+99, 0, "idem-complete-retry", completeRaw); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale complete fence err=%v", err)
	}
	if _, status, _, err := env.svc.CompleteAttempt(ctx, sysID, attemptID, att.FenceToken, 0, "idem-complete-retry", completeRaw); err != nil || status != 200 {
		t.Fatalf("retry complete after abort: status=%d err=%v", status, err)
	}
}

func TestAppendAttemptLogsOverflowGuard(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	_, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID := env.id(t, domain.KindAttempt)

	if err := env.svc.AppendAttemptLogs(ctx, sysID, attemptID, 1, math.MaxInt64, []string{"a"}, "ovf-1", []byte(`{}`)); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("MaxInt64 offset err=%v, want ErrUnprocessable", err)
	}
	if err := env.svc.AppendAttemptLogs(ctx, sysID, attemptID, 1, math.MaxInt64-1, []string{"a", "b"}, "ovf-2", []byte(`{}`)); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("MaxInt64-1 with 2 messages err=%v, want ErrUnprocessable", err)
	}
}

func TestAppendAttemptLogsPolicyLimits(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	tooMany := make([]string, env.svc.cfg.MaxLogMessages+1)
	if err := env.svc.AppendAttemptLogs(ctx, "sys_x", "att_x", 1, 0, tooMany, "lim-count", []byte(`{}`)); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("count limit err=%v", err)
	}
	tooLarge := []string{strings.Repeat("x", int(env.svc.cfg.MaxLogMessageBytes)+1)}
	if err := env.svc.AppendAttemptLogs(ctx, "sys_x", "att_x", 1, 0, tooLarge, "lim-bytes", []byte(`{}`)); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("bytes limit err=%v", err)
	}
}
