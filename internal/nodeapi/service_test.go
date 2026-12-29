package nodeapi

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/wsticket"
)

type memNodeTickets struct {
	items map[string]wsticket.Record
	next  int
}

func (m *memNodeTickets) Issue(ctx context.Context, subject string, ttl time.Duration) (wsticket.Record, error) {
	if m.items == nil {
		m.items = map[string]wsticket.Record{}
	}
	m.next++
	rec := wsticket.Record{Token: "node-ticket-" + string(rune('a'+m.next)), Subject: subject, ExpiresAt: time.UnixMilli(1700000000000).Add(ttl)}
	m.items[rec.Token] = rec
	return rec, nil
}
func (m *memNodeTickets) Consume(ctx context.Context, token string) (wsticket.Record, error) {
	rec, ok := m.items[token]
	if !ok {
		return wsticket.Record{}, wsticket.ErrNotFound
	}
	delete(m.items, token)
	return rec, nil
}

type nodeTestEnv struct {
	fake     *fakeServer
	clock    *testClock
	svc      *Service
	store    *redisstore.Store
	ids      *domain.ULIDGenerator
	entities *redisstore.EntityStore
}

func TestBudgetSettlementRejectsMissingUsage(t *testing.T) {
	svc := new(Service)
	budgetID := "budget"
	if err := svc.settleAttemptBudget(t.Context(), Attempt{ID: "attempt", budgetID: &budgetID}); err == nil || !strings.Contains(err.Error(), "missing terminal usage") {
		t.Fatalf("missing terminal usage error = %v", err)
	}
	noBudget := ""
	if err := svc.settleAttemptBudget(t.Context(), Attempt{ID: "unbudgeted", budgetID: &noBudget}); err != nil {
		t.Fatalf("settle unbudgeted attempt: %v", err)
	}
	if settled, failed := svc.BudgetSettlementCounts(); settled != 0 || failed != 1 {
		t.Fatalf("settlement counts = (%d, %d), want (0, 1)", settled, failed)
	}
}

func newNodeTestEnv(t testing.TB) *nodeTestEnv {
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
		AcceptLeaseTTL:          20 * time.Second,
		RunningLeaseTTL:         45 * time.Second,
		IdempotencyTTL:          time.Minute,
		IdempotencyTenant:       "node-test",
		TicketTTL:               time.Minute,
		TicketTenant:            "node-ws-test",
		ChannelPollInterval:     10 * time.Millisecond,
		SettlementRetryInterval: 10 * time.Millisecond,
		SettlementScanPageSize:  10,
		ChannelPageLimit:        10,
		ReaperBatchSize:         10,
		MaxBodyBytes:            1 << 20,
		MaxLogMessages:          8,
		MaxLogMessageBytes:      128,
		MaxStoredLogLines:       64,
		LogRetentionTTL:         time.Minute,
		EventShardCount:         16,
		WritePin:                redisstore.Pin{},
	}
	svc, err := NewService(cfg, Dependencies{
		Entities:    base.entities,
		Outbox:      base.outbox,
		Store:       store,
		Slots:       pin,
		Idempotency: base.idem,
		Tickets:     &memNodeTickets{},
		Clock:       base.clock,
		IDs:         ids,
	})
	if err != nil {
		t.Fatal(err)
	}
	return &nodeTestEnv{fake: base.fake, clock: base.clock, svc: svc, store: store, ids: ids, entities: base.entities}
}

func (e *nodeTestEnv) id(t testing.TB, kind domain.EntityKind) string {
	t.Helper()
	id, err := e.ids.NewEntityID(kind)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func (e *nodeTestEnv) createSystem(t testing.TB, status domain.SystemStatus) (string, string) {
	t.Helper()
	poolID := e.id(t, domain.KindPool)
	return poolID, e.createSystemInPool(t, status, poolID)
}

func (e *nodeTestEnv) createSystemInPool(t testing.TB, status domain.SystemStatus, poolID string) string {
	t.Helper()
	sysID := e.id(t, domain.KindSystem)
	now := e.clock.Now().UTC()
	sys := domain.System{
		Envelope:      domain.Envelope{ID: sysID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		AdapterTypeID: e.id(t, domain.KindAdapterType), PoolID: poolID, Tier: 1,
		Resources:          domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
		SupportedIsolation: []string{"moby-rootless"},
		HandoffModes:       []domain.HandoffMode{domain.HandoffJITEphemeral},
		Capabilities:       []string{"linux"}, Labels: []string{"amd64"}, TrustPolicy: "trusted",
		ToolchainCapabilities: []domain.ToolchainCapability{{Toolchain: domain.ToolchainNode, Version: "22.23.2", ProbeOutput: "v22.23.2", ProbedAt: now}},
		MaxConcurrency:        2, Status: status,
	}
	raw, err := json.Marshal(sys)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.entities.Create(context.Background(), domain.KindSystem, raw); err != nil {
		t.Fatal(err)
	}
	if err := e.entities.SyncPoolSystem(context.Background(), sys, 1); err != nil {
		t.Fatalf("sync system projection: %v", err)
	}
	return sysID
}

func offerTestAttempt(t testing.TB, store *redisstore.Store, poolID, sysID, attemptID, jobID string) {
	t.Helper()
	offerBudgetedTestAttempt(t, store, poolID, sysID, attemptID, jobID, "")
}

func offerBudgetedTestAttempt(t testing.TB, store *redisstore.Store, poolID, sysID, attemptID, jobID, budgetID string) {
	t.Helper()
	_, err := store.OfferAttempt(context.Background(), redisstore.OfferAttemptInput{
		BudgetID: budgetID,
		PoolID:   poolID, SystemID: sysID, AttemptID: attemptID, JobID: jobID,
		HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
		Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100}, AcceptTTL: 30 * time.Second,
	}, redisstore.Pin{})
	if err != nil {
		t.Fatalf("offer attempt: %v", err)
	}
}

func createNodeTestJob(t *testing.T, env *nodeTestEnv, poolID, jobID string, impact *domain.JobImpact) {
	t.Helper()
	now := env.clock.Now().UTC()
	job := domain.Job{
		Envelope:       domain.Envelope{ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TenantID:       "tenant-a",
		PoolID:         poolID,
		SourceID:       env.id(t, domain.KindSource),
		ProfileID:      env.id(t, domain.KindExecutionProfile),
		Priority:       1,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "job-impact-test",
		State:          domain.JobRunning,
		Impact:         impact,
	}
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(context.Background(), domain.KindJob, raw); err != nil {
		t.Fatal(err)
	}
}

func testJobImpact(scannedAt time.Time) *domain.JobImpact {
	return &domain.JobImpact{
		WorkloadID:       "workload-test",
		WorkloadVersion:  "v1",
		Repo:             "org/repo",
		HeadSHA:          "1111111111111111111111111111111111111111",
		TreeSHA:          "2222222222222222222222222222222222222222",
		Command:          "go test ./...",
		LockfileDigest:   "sha256:3333333333333333333333333333333333333333333333333333333333333333",
		Platform:         "linux/amd64",
		PolicyDigest:     "sha256:4444444444444444444444444444444444444444444444444444444444444444",
		ScanFreshnessSec: 60,
		ScannedAt:        scannedAt,
		DependencyClosure: []domain.ImpactDependency{{
			Name:   "dep",
			Digest: "sha256:5555555555555555555555555555555555555555555555555555555555555555",
		}},
		UnknownChanges: true,
	}
}

func TestGetAttemptJobReturnsImpactOnlyForLiveHolder(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID, jobID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
	want := testJobImpact(env.clock.Now().UTC())
	want.ToolchainRequirements = []domain.ImpactToolchainRequirement{{Toolchain: domain.ToolchainNode, VersionSpec: "22", Action: "actions/setup-node@49933ea5288caeca8642d1e84afbd3f7d6820020"}}
	createNodeTestJob(t, env, poolID, jobID, want)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	if _, status, _, err := env.svc.ClaimLease(ctx, sysID, "claim-impact", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID); err != nil || status != 200 {
		t.Fatalf("claim status=%d err=%v", status, err)
	}

	got, err := env.svc.GetAttemptJob(ctx, sysID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if got.JobID != jobID || got.SourceID == "" || got.ProfileID == "" || got.TrustTier != "trusted" || got.HandoffMode != domain.HandoffJITEphemeral || got.Impact.HeadSHA != want.HeadSHA || got.Impact.TreeSHA != want.TreeSHA || got.Impact.Command != want.Command {
		t.Fatalf("attempt job=%+v", got)
	}
	if len(got.ToolchainBindings) != 1 || got.ToolchainBindings[0].Toolchain != domain.ToolchainNode || got.ToolchainBindings[0].Version != "22.23.2" || got.ToolchainBindings[0].ProbeOutput != "v22.23.2" {
		t.Fatalf("toolchain bindings=%+v", got.ToolchainBindings)
	}

	otherSysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
	if _, err := env.svc.GetAttemptJob(ctx, otherSysID, attemptID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("wrong holder err=%v, want forbidden", err)
	}

	env.clock.Advance(46 * time.Second)
	if _, err := env.svc.GetAttemptJob(ctx, sysID, attemptID); !errors.Is(err, ErrConflict) {
		t.Fatalf("expired lease err=%v, want conflict", err)
	}
}

func TestGetAttemptJobReportsActiveCancellation(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID, jobID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
	createNodeTestJob(t, env, poolID, jobID, testJobImpact(env.clock.Now().UTC()))
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	if _, status, _, err := env.svc.ClaimLease(ctx, sysID, "claim-cancel-impact", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID); err != nil || status != 200 {
		t.Fatalf("claim status=%d err=%v", status, err)
	}
	cancelCanonicalLifecycleJob(t, env, jobID)

	got, err := env.svc.GetAttemptJob(ctx, sysID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if got.CancelRequested {
		t.Fatal("attempt job exposed cancellation before pool activation")
	}
	if state, err := env.store.ActivateAttemptCancellation(ctx, poolID, attemptID, jobID, redisstore.Pin{}); err != nil || state != string(domain.AttemptClaimed) {
		t.Fatalf("activate cancellation state=%q err=%v, want claimed", state, err)
	}
	got, err = env.svc.GetAttemptJob(ctx, sysID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if !got.CancelRequested {
		t.Fatal("attempt job cancel_requested=false, want true after pool activation")
	}
}

func TestGetAttemptJobFailsClosedWithoutImpactEvidence(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID, jobID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
	createNodeTestJob(t, env, poolID, jobID, nil)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	if _, status, _, err := env.svc.ClaimLease(ctx, sysID, "claim-no-impact", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID); err != nil || status != 200 {
		t.Fatalf("claim status=%d err=%v", status, err)
	}
	if _, err := env.svc.GetAttemptJob(ctx, sysID, attemptID); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("missing impact err=%v, want unprocessable", err)
	}
}

func TestOfferedAttemptsOmitsExpiredOffer(t *testing.T) {
	env := newNodeTestEnv(t)
	env.svc.deps.Clock = newTestClock()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID := env.id(t, domain.KindAttempt)
	jobID := env.id(t, domain.KindJob)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)

	attempts, err := env.svc.OfferedAttempts(context.Background(), sysID)
	if err != nil || len(attempts) != 1 || attempts[0].ID != attemptID {
		t.Fatalf("live offer=%+v err=%v, want %s", attempts, err, attemptID)
	}

	env.clock.Advance(31 * time.Second)
	attempts, err = env.svc.OfferedAttempts(context.Background(), sysID)
	if err != nil || len(attempts) != 0 {
		t.Fatalf("expired offer=%+v err=%v, want none", attempts, err)
	}
}

func TestEnrollmentLifecycleAndReplay(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	const subject = "node-subject-1"
	resources := domain.Resources{CPUMillis: 2000, MemoryBytes: 2048}
	raw := []byte(`{"capabilities":["linux"],"resources":{"cpu_millis":2000,"memory_bytes":2048}}`)
	enr, status, body, err := env.svc.EnrollNode(ctx, subject, "enroll-1", raw, []string{"linux"}, resources)
	if err != nil {
		t.Fatal(err)
	}
	if status != 201 || enr.Status != domain.RegistrationPending || enr.EnrollingSubject != subject || len(body) == 0 {
		t.Fatalf("bad enrollment: %d %#v", status, enr)
	}
	indexed, _, err := env.entities.ListRegistrationStatusIDs(ctx, domain.RegistrationPending, "", 10)
	if err != nil {
		t.Fatalf("ListRegistrationStatusIDs: %v", err)
	}
	if len(indexed) != 1 || indexed[0] != enr.ID {
		t.Fatalf("pending registration index=%v, want [%s]", indexed, enr.ID)
	}
	replayed, replayStatus, replayBody, err := env.svc.EnrollNode(ctx, subject, "enroll-1", raw, []string{"linux"}, resources)
	if err != nil {
		t.Fatal(err)
	}
	if replayStatus != 201 || replayed.EnrollingSubject != subject || string(replayBody) != string(body) {
		t.Fatalf("replay mismatch: status=%d enr=%#v", replayStatus, replayed)
	}
	got, err := env.svc.GetEnrollment(ctx, subject, enr.ID)
	if err != nil || got.ID != enr.ID || got.EnrollingSubject != subject {
		t.Fatalf("get enrollment: %#v %v", got, err)
	}
	if _, err := env.svc.GetEnrollment(ctx, subject, "reg_missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing err=%v", err)
	}
	if _, _, _, err := env.svc.EnrollNode(ctx, subject, "bad", []byte(`{}`), nil, resources); err == nil {
		t.Fatal("invalid enrollment accepted")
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
	const subject = "node-subject-sync"
	errSync := errors.New("status index unavailable")
	faulty := &faultyRegistrationIndexerStore{EntityStore: env.entities, syncErr: errSync}
	env.svc.deps.Entities = faulty

	resources := domain.Resources{CPUMillis: 2000, MemoryBytes: 2048}
	raw := []byte(`{"capabilities":["linux"],"resources":{"cpu_millis":2000,"memory_bytes":2048}}`)

	if _, _, _, err := env.svc.EnrollNode(ctx, subject, "enroll-sync-fail", raw, []string{"linux"}, resources); !errors.Is(err, errSync) {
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
	enr, status, body, err := env.svc.EnrollNode(ctx, subject, "enroll-sync-fail", raw, []string{"linux"}, resources)
	if err != nil {
		t.Fatalf("immediate retry EnrollNode err=%v", err)
	}
	if status != 201 || enr.Status != domain.RegistrationPending || enr.EnrollingSubject != subject || len(body) == 0 {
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
	const subject = "node-subject-recover"
	errSync := errors.New("status index unavailable")
	errRemove := errors.New("rollback unavailable")
	faulty := &faultyRegistrationIndexerStore{EntityStore: env.entities, syncErr: errSync, removeErr: errRemove}
	env.svc.deps.Entities = faulty

	resources := domain.Resources{CPUMillis: 2000, MemoryBytes: 2048}
	raw := []byte(`{"capabilities":["linux"],"resources":{"cpu_millis":2000,"memory_bytes":2048}}`)

	if _, _, _, err := env.svc.EnrollNode(ctx, subject, "enroll-recover", raw, []string{"linux"}, resources); !errors.Is(err, errSync) {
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
	if _, _, _, err := env.svc.EnrollNode(ctx, subject, "enroll-recover", raw, []string{"linux"}, resources); !errors.Is(err, redisstore.ErrIdempotencyInflight) {
		t.Fatalf("inflight retry err=%v, want ErrIdempotencyInflight", err)
	}

	env.clock.Advance(2 * time.Minute)
	enr, status, body, err := env.svc.EnrollNode(ctx, subject, "enroll-recover", raw, []string{"linux"}, resources)
	if err != nil {
		t.Fatalf("recovery EnrollNode err=%v", err)
	}
	if status != 201 || enr.ID != persisted.ID || enr.EnrollingSubject != subject || len(body) == 0 {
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
	replayed, replayStatus, replayBody, err := env.svc.EnrollNode(ctx, subject, "enroll-recover", raw, []string{"linux"}, resources)
	if err != nil || replayStatus != 201 || replayed.ID != persisted.ID || replayed.EnrollingSubject != subject || string(replayBody) != string(body) {
		t.Fatalf("post-recovery replay mismatch: status=%d id=%q err=%v", replayStatus, replayed.ID, err)
	}
}
