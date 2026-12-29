package nodeapi

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"math"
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
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)

	claimRaw := []byte(`{"attempt_id":"` + attemptID + `"}`)
	att, status, claimBody, err := env.svc.ClaimLease(ctx, sysID, "claim-1", claimRaw, attemptID)
	if err != nil || status != 200 {
		t.Fatalf("claim: %d %v", status, err)
	}
	if att.State != domain.AttemptClaimed || att.FenceToken != 1 || att.SystemID != sysID {
		t.Fatalf("bad claim %#v", att)
	}
	if want := env.clock.Now().Add(env.svc.cfg.RunningLeaseTTL).UnixMilli(); att.LeaseExpiresAtMs != want {
		t.Fatalf("claim lease expires at %d, want running lease expiry %d", att.LeaseExpiresAtMs, want)
	}
	if _, st, replay, err := env.svc.ClaimLease(ctx, sysID, "claim-1", claimRaw, attemptID); err != nil || st != 200 || string(replay) != string(claimBody) {
		t.Fatalf("claim replay")
	}

	logRaw := []byte(`{"offset":0,"messages":["one","two"]}`)
	if err := env.svc.AppendAttemptLogs(ctx, sysID, attemptID, att.FenceToken, 0, []string{"one", "two"}, "log-1", logRaw); err != nil {
		t.Fatal(err)
	}
	if err := env.svc.AppendAttemptLogs(ctx, sysID, attemptID, att.FenceToken, 0, []string{"one", "two"}, "log-1", logRaw); err != nil {
		t.Fatalf("exact log replay: %v", err)
	}
	if err := env.svc.AppendAttemptLogs(ctx, sysID, attemptID, att.FenceToken+1, 0, []string{"one", "two"}, "log-1", logRaw); !errors.Is(err, ErrConflict) {
		t.Fatalf("wrong-fence log replay err=%v, want conflict", err)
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

	completeRaw := []byte(`{"exit_code":0,"measured_usage":-1}`)
	badMeasured := int64(-1)
	if _, _, _, err := env.svc.CompleteAttempt(ctx, sysID, attemptID, att.FenceToken, 0, &badMeasured, "complete-negative", completeRaw); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("negative measured usage err=%v", err)
	}
	tooLargeMeasured := int64(1 << 53)
	if _, _, _, err := env.svc.CompleteAttempt(ctx, sysID, attemptID, att.FenceToken, 0, &tooLargeMeasured, "complete-large", completeRaw); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("too-large measured usage err=%v", err)
	}
	badDuration := int64(-1)
	if _, _, _, err := env.svc.CompleteAttemptWithOutcomeClass(ctx, sysID, attemptID, att.FenceToken, 0, "", "", nil, &badDuration, nil, "complete-negative-duration", completeRaw); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("negative measured duration err=%v", err)
	}
	tooLargeDuration := int64(1 << 53)
	if _, _, _, err := env.svc.CompleteAttemptWithOutcomeClass(ctx, sysID, attemptID, att.FenceToken, 0, "", "", nil, &tooLargeDuration, nil, "complete-large-duration", completeRaw); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("too-large measured duration err=%v", err)
	}
	completeRaw = []byte(`{"exit_code":0,"measured_usage":2}`)
	measured := int64(2)
	done, status, completeBody, err := env.svc.CompleteAttempt(ctx, sysID, attemptID, att.FenceToken, 0, &measured, "complete-1", completeRaw)
	if err != nil || status != 200 {
		t.Fatalf("complete: %d %v", status, err)
	}
	if done.State != domain.AttemptSucceeded || done.MeasuredUsage == nil || *done.MeasuredUsage != 2 {
		t.Fatalf("bad completion %#v", done)
	}
	if _, st, replay, err := env.svc.CompleteAttempt(ctx, sysID, attemptID, att.FenceToken, 0, nil, "complete-1", completeRaw); err != nil || st != 200 || string(replay) != string(completeBody) {
		t.Fatalf("complete replay")
	}
	if _, _, _, err := env.svc.CompleteAttempt(ctx, sysID, attemptID, att.FenceToken+1, 0, nil, "complete-1", completeRaw); !errors.Is(err, ErrConflict) {
		t.Fatalf("wrong-fence complete replay err=%v, want conflict", err)
	}
}

func TestOutcomeClassTerminalMapping(t *testing.T) {
	cases := []struct {
		name        string
		exitCode    int64
		class       string
		wantState   domain.AttemptState
		wantClass   domain.OutcomeClass
		wantFailure bool
	}{
		{name: "default zero exit passes", exitCode: 0, wantState: domain.AttemptSucceeded, wantClass: domain.OutcomeClassPassed},
		{name: "default nonzero exit fails", exitCode: 1, wantState: domain.AttemptFailed, wantClass: domain.OutcomeClassFailed},
		{name: "skipped is not green", exitCode: 0, class: "skipped", wantState: domain.AttemptCancelled, wantClass: domain.OutcomeClassSkipped},
		{name: "cancelled is not green", exitCode: 0, class: "cancelled", wantState: domain.AttemptCancelled, wantClass: domain.OutcomeClassCancelled},
		{name: "superseded is not green", exitCode: 0, class: "superseded", wantState: domain.AttemptCancelled, wantClass: domain.OutcomeClassSuperseded},
		{name: "timed out is failed but distinct", exitCode: 124, class: "timed_out", wantState: domain.AttemptFailed, wantClass: domain.OutcomeClassTimedOut},
		{name: "infra error is failed but distinct", exitCode: 0, class: "infra_error", wantState: domain.AttemptFailed, wantClass: domain.OutcomeClassInfraError},
		{name: "missing evidence is failed but distinct", exitCode: 0, class: "missing_evidence", wantState: domain.AttemptFailed, wantClass: domain.OutcomeClassMissingEvidence},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newNodeTestEnv(t)
			ctx := context.Background()
			poolID, sysID := env.createSystem(t, domain.SystemOnline)
			attemptID, jobID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
			offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
			claimRaw := []byte(`{"attempt_id":"` + attemptID + `"}`)
			att, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-"+attemptID, claimRaw, attemptID)
			if err != nil {
				t.Fatal(err)
			}
			completion := map[string]any{"exit_code": tc.exitCode, "completion_id": attemptID + ":completion"}
			if tc.class != "" {
				completion["outcome_class"] = tc.class
			}
			raw, err := json.Marshal(completion)
			if err != nil {
				t.Fatal(err)
			}
			done, status, _, err := env.svc.CompleteAttemptWithOutcomeClass(ctx, sysID, attemptID, att.FenceToken, tc.exitCode, tc.class, "", nil, nil, nil, "complete-"+attemptID, raw)
			if err != nil || status != 200 {
				t.Fatalf("complete status=%d err=%v", status, err)
			}
			if done.State != tc.wantState {
				t.Fatalf("state=%s, want %s", done.State, tc.wantState)
			}
			if done.OutcomeClass == nil || *done.OutcomeClass != tc.wantClass {
				t.Fatalf("outcome class=%v, want %s", done.OutcomeClass, tc.wantClass)
			}
			if done.LogComplete != nil {
				t.Fatalf("legacy completion without runner log evidence has log_complete=%v", *done.LogComplete)
			}
		})
	}
}

func TestLegacyCompletionEventOmitsLogCompleteness(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	measured := int64(1)
	class := domain.OutcomeClassPassed
	att := Attempt{
		ID:               env.id(t, domain.KindAttempt),
		JobID:            env.id(t, domain.KindJob),
		SystemID:         env.id(t, domain.KindSystem),
		State:            domain.AttemptSucceeded,
		OutcomeClass:     &class,
		MeasuredUsage:    &measured,
		HandoffMode:      domain.HandoffJITEphemeral,
		IsolationClass:   "moby-rootless",
		EstimatedUnits:   1,
		FenceToken:       1,
		LeaseExpiresAtMs: env.clock.Now().Add(time.Minute).UnixMilli(),
	}
	if err := env.svc.emitAttemptCompleted(ctx, att); err != nil {
		t.Fatal(err)
	}
	eventID := domain.DeterministicEntityID(domain.KindEvent, "node-attempt-completed-v1", att.ID)
	raw, _, err := env.entities.Load(ctx, domain.KindEvent, eventID)
	if err != nil {
		t.Fatal(err)
	}
	var event domain.Event
	if err := json.Unmarshal(raw, &event); err != nil {
		t.Fatal(err)
	}
	if _, ok := event.Data["log_complete"]; ok {
		t.Fatalf("legacy completion event invents log completeness: %#v", event.Data)
	}
}

func TestOutcomeClassRejectsFalseGreenInput(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID, jobID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	claimRaw := []byte(`{"attempt_id":"` + attemptID + `"}`)
	att, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-false-green", claimRaw, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	raw := []byte(`{"exit_code":1,"completion_id":"false-green","outcome_class":"passed"}`)
	if _, _, _, err := env.svc.CompleteAttemptWithOutcomeClass(ctx, sysID, attemptID, att.FenceToken, 1, "passed", "", nil, nil, nil, "complete-false-green", raw); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("passed/nonzero err=%v", err)
	}
	after, err := env.svc.readAttempt(ctx, poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if after.State != domain.AttemptClaimed || after.OutcomeClass != nil {
		t.Fatalf("false green mutated attempt: %#v", after)
	}

	raw = []byte(`{"exit_code":0,"completion_id":"bad-class","outcome_class":"green"}`)
	if _, _, _, err := env.svc.CompleteAttemptWithOutcomeClass(ctx, sysID, attemptID, att.FenceToken, 0, "green", "", nil, nil, nil, "complete-bad-class", raw); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("invalid class err=%v", err)
	}

	raw = []byte(`{"exit_code":0,"completion_id":"bad-digest","executor_digest":"sha256:not-hex"}`)
	if _, _, _, err := env.svc.CompleteAttemptWithOutcomeClass(ctx, sysID, attemptID, att.FenceToken, 0, "", "sha256:not-hex", nil, nil, nil, "complete-bad-digest", raw); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("invalid executor digest err=%v", err)
	}
}

func TestCompletionSettlementRecoversFromDurableIntent(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	now := env.clock.Now().UTC()
	pool := domain.Pool{Envelope: domain.Envelope{ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, Name: "settlement", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}}
	poolRaw, err := json.Marshal(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindPool, poolRaw); err != nil {
		t.Fatal(err)
	}
	attemptID, jobID, budgetID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob), env.id(t, domain.KindBudget)
	if err := env.entities.SyncBudgetLimit(ctx, budgetID, 10, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.entities.ReserveBudget(ctx, budgetID, attemptID, 1, env.clock.Now().Add(time.Minute).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	offerBudgetedTestAttempt(t, env.store, poolID, sysID, attemptID, jobID, budgetID)
	claimRaw := []byte(`{"attempt_id":"` + attemptID + `"}`)
	att, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-settlement", claimRaw, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	// Commit the pool-slot completion without performing the inline settlement,
	// modeling a process crash immediately after the atomic write. No Job exists.
	if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, poolID, sysID, attemptID, att.FenceToken, redisstore.OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 1, nil, nil, "", redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	processed, err := env.svc.ReconcileBudgetActions(ctx, env.svc.cfg.SettlementRetryInterval)
	if err != nil || processed != 1 {
		t.Fatalf("settlement recovery processed=%d err=%v", processed, err)
	}
	applied, spent, err := env.entities.SettleBudget(ctx, budgetID, attemptID, 1)
	if err != nil || applied || spent != 1 {
		t.Fatalf("settlement replay applied=%v spent=%d err=%v", applied, spent, err)
	}
	pending, err := env.store.PendingBudgetActions(ctx, poolID, 10)
	if err != nil || len(pending) != 0 {
		t.Fatalf("pending=%v err=%v", pending, err)
	}
}

func TestSettlementFailureDoesNotBlockLaterIntents(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	now := env.clock.Now().UTC()
	pool := domain.Pool{Envelope: domain.Envelope{ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, Name: "settlement-order", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}}
	poolRaw, err := json.Marshal(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindPool, poolRaw); err != nil {
		t.Fatal(err)
	}

	completeAttempt := func(attemptID, jobID, budgetID string, withReservation bool) {
		t.Helper()
		if err := env.entities.SyncBudgetLimit(ctx, budgetID, 10, 1); err != nil {
			t.Fatal(err)
		}
		if _, _, err := env.entities.ReserveBudget(ctx, budgetID, attemptID, 1, env.clock.Now().Add(time.Minute).UnixMilli()); err != nil {
			t.Fatal(err)
		}
		offerBudgetedTestAttempt(t, env.store, poolID, sysID, attemptID, jobID, budgetID)
		claimRaw := []byte(`{"attempt_id":"` + attemptID + `"}`)
		att, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-"+attemptID, claimRaw, attemptID)
		if err != nil {
			t.Fatal(err)
		}
		if withReservation {
			if _, _, _, err := env.svc.CompleteAttempt(ctx, sysID, attemptID, att.FenceToken, 0, nil, "complete-"+attemptID, []byte(`{"exit_code":0}`)); err != nil {
				t.Fatal(err)
			}
			return
		}
		if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, poolID, sysID, attemptID, att.FenceToken, redisstore.OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 1, nil, nil, "", redisstore.Pin{}); err != nil {
			t.Fatal(err)
		}
		if _, err := env.store.BudgetRelease(ctx, budgetID, attemptID, redisstore.Pin{}); err != nil {
			t.Fatal(err)
		}
	}

	blockedAttempt, missingJob, blockedBudget := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob), env.id(t, domain.KindBudget)
	completeAttempt(blockedAttempt, missingJob, blockedBudget, false)
	env.clock.Advance(time.Millisecond)
	laterAttempt, laterJob, laterBudget := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob), env.id(t, domain.KindBudget)
	completeAttempt(laterAttempt, laterJob, laterBudget, true)

	processed, err := env.svc.ReconcileBudgetActions(ctx, env.svc.cfg.SettlementRetryInterval)
	if err == nil {
		t.Fatal("settlement without its reservation unexpectedly succeeded")
	}
	if processed != 1 {
		t.Fatalf("processed=%d, want only later intent settled", processed)
	}
	env.clock.Advance(20 * time.Millisecond)
	pending, err := env.store.PendingBudgetActions(ctx, poolID, 10)
	if err != nil || len(pending) != 1 || pending[0] != blockedAttempt {
		t.Fatalf("pending=%v err=%v, want only blocked attempt", pending, err)
	}
	applied, spent, err := env.entities.SettleBudget(ctx, laterBudget, laterAttempt, 1)
	if err != nil || applied || spent != 1 {
		t.Fatalf("later settlement replay applied=%v spent=%d err=%v", applied, spent, err)
	}
}

func TestValidateLogBatchPolicyBounds(t *testing.T) {
	env := newNodeTestEnv(t)
	for name, tc := range map[string]struct {
		offset   int64
		messages []string
	}{
		"empty batch":   {0, nil},
		"too many":      {0, make([]string, env.svc.cfg.MaxLogMessages+1)},
		"message bytes": {0, []string{strings.Repeat("x", int(env.svc.cfg.MaxLogMessageBytes)+1)}},
		"offset end":    {math.MaxInt64, []string{"x", "y"}},
	} {
		if err := env.svc.validateLogBatch(tc.offset, tc.messages); !errors.Is(err, ErrUnprocessable) {
			t.Errorf("%s err=%v, want ErrUnprocessable", name, err)
		}
	}
}

func TestReapExpiredLeasesFencesAcrossPoolEntities(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	now := env.clock.Now().UTC()
	pool := domain.Pool{Envelope: domain.Envelope{ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, Name: "reaper", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}}
	rawPool, err := json.Marshal(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindPool, rawPool); err != nil {
		t.Fatal(err)
	}
	attemptID := env.id(t, domain.KindAttempt)
	jobID := env.id(t, domain.KindJob)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	claimRaw := []byte(`{"attempt_id":"` + attemptID + `"}`)
	att, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-reaper", claimRaw, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	env.clock.Advance(env.svc.cfg.RunningLeaseTTL + time.Millisecond)
	env.clock.Advance(2 * time.Minute)
	reaped, err := env.svc.ReapExpiredLeases(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if reaped != 1 {
		t.Fatalf("reaped=%d", reaped)
	}
	after, err := env.svc.readAttempt(ctx, poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if after.State != domain.AttemptReconciling || after.FenceToken == att.FenceToken {
		t.Fatalf("bad reaped attempt %#v", after)
	}
	if _, _, _, err := env.svc.CompleteAttempt(ctx, sysID, attemptID, att.FenceToken, 0, nil, "complete-stale", []byte(`{"exit_code":0}`)); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale completion=%v", err)
	}
}

func TestNaturalCompletionAfterCancellationMarkerFailsClosed(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID := env.id(t, domain.KindAttempt)
	jobID := env.id(t, domain.KindJob)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	claimed, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-cancel-race", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if state, err := env.store.ActivateAttemptCancellation(ctx, poolID, attemptID, jobID, redisstore.Pin{}); err != nil || state != string(domain.AttemptClaimed) {
		t.Fatalf("request cancellation state=%q err=%v", state, err)
	}
	_, _, _, err = env.svc.CompleteAttemptWithOutcomeClass(ctx, sysID, attemptID, claimed.FenceToken, 0, "passed", "", nil, nil, nil, "complete-natural-race", []byte(`{"exit_code":0}`))
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("natural completion after cancellation marker err=%v, want conflict fail-closed", err)
	}
	att, err := env.svc.readAttempt(ctx, poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if att.State != domain.AttemptClaimed || att.OutcomeClass != nil || att.MeasuredUsage != nil {
		t.Fatalf("rejected natural completion mutated attempt=%+v", att)
	}
	_, _, _, err = env.svc.CompleteAttemptWithOutcomeClass(ctx, sysID, attemptID, claimed.FenceToken, 125, "cancelled", "", nil, nil, nil, "complete-cancelled-race", []byte(`{"exit_code":125,"outcome_class":"cancelled"}`))
	if err != nil {
		t.Fatalf("cancelled completion after marker: %v", err)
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
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	if _, _, _, err := env.svc.ClaimLease(ctx, otherID, "claim-off", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID); !errors.Is(err, ErrConflict) {
		t.Fatalf("offline claim=%v", err)
	}
	if _, _, _, err := env.svc.ClaimLease(ctx, otherID, "claim-other", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID); err == nil {
		t.Fatal("wrong system claim accepted")
	}
}

func TestValidationAndErrorBranches(t *testing.T) {
	env := newNodeTestEnv(t)
	validCfg := Config{AcceptLeaseTTL: time.Second, RunningLeaseTTL: time.Second, IdempotencyTTL: time.Second, IdempotencyTenant: "t", MaxBodyBytes: 1, MaxLogMessages: 1, MaxLogMessageBytes: 1, MaxStoredLogLines: 1, LogRetentionTTL: time.Second, EventShardCount: 1, WritePin: redisstore.Pin{}}
	validDeps := Dependencies{Entities: env.entities, Outbox: env.svc.deps.Outbox, Store: env.store, Slots: redisstore.NewStandalonePin(newClient(t, env.fake.addr)), Idempotency: newControlTestEnv(t, 16).idem, Clock: env.clock, IDs: env.ids}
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
	if _, _, _, err := env.svc.CompleteAttempt(ctx, "missing", "att_x", 1, 1, nil, "c", []byte(`{}`)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("complete missing=%v", err)
	}
	if got, err := normalizeOutcomeClass(2, ""); err != nil || got != domain.OutcomeClassFailed {
		t.Fatalf("outcome=%v err=%v", got, err)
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
	if _, err := ParsePositiveFence("0"); err == nil {
		t.Fatal("zero fence accepted")
	}
	if got, err := ParsePositiveFence("2"); err != nil || got != 2 {
		t.Fatalf("fence=%d %v", got, err)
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
	deps := Dependencies{Entities: env.entities, Outbox: env.svc.deps.Outbox, Store: env.store, Slots: redisstore.NewStandalonePin(newClient(t, env.fake.addr)), Idempotency: newControlTestEnv(t, 16).idem, Clock: env.clock, IDs: env.ids}
	base := Config{AcceptLeaseTTL: time.Second, RunningLeaseTTL: time.Second, IdempotencyTTL: time.Second, IdempotencyTenant: "t", MaxBodyBytes: 1, MaxLogMessages: 1, MaxLogMessageBytes: 1, MaxStoredLogLines: 1, LogRetentionTTL: time.Second, EventShardCount: 1}
	for name, mutate := range map[string]func(*Config){
		"running":  func(c *Config) { c.RunningLeaseTTL = 0 },
		"idem ttl": func(c *Config) { c.IdempotencyTTL = 0 },
		"tenant":   func(c *Config) { c.IdempotencyTenant = "" },
	} {
		cfg := base
		mutate(&cfg)
		if _, err := NewService(cfg, deps); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

func ctxBG() context.Context { return context.Background() }

func TestNodeTicketServiceValidation(t *testing.T) {
	env := newNodeTestEnv(t)
	_, sysID := env.createSystem(t, domain.SystemOnline)
	if _, _, _, err := env.svc.IssueTicket(context.Background(), sysID, ""); err == nil {
		t.Fatal("missing idempotency accepted")
	}
	if err := env.svc.ConsumeTicket(context.Background(), sysID, ""); err == nil {
		t.Fatal("empty consume accepted")
	}
	if err := env.svc.ConsumeTicket(context.Background(), sysID, "missing"); !errors.Is(err, ErrForbidden) {
		t.Fatalf("missing ticket %v", err)
	}
	if _, _, _, err := env.svc.IssueTicket(context.Background(), env.id(t, domain.KindSystem), "ticket-missing-system"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing system ticket err=%v", err)
	}
	_, offlineID := env.createSystem(t, domain.SystemStatus("offline"))
	if _, _, _, err := env.svc.IssueTicket(context.Background(), offlineID, "ticket-offline-system"); !errors.Is(err, ErrConflict) {
		t.Fatalf("offline system ticket err=%v", err)
	}
	if _, status, _, err := env.svc.IssueTicket(context.Background(), sysID, "ticket-offline-replay"); err != nil || status != 200 {
		t.Fatalf("initial ticket status=%d err=%v", status, err)
	}
	if _, status, _, err := env.svc.IssueTicket(context.Background(), sysID, "ticket-offline-replay"); err != nil || status != 200 {
		t.Fatalf("online ticket replay status=%d err=%v", status, err)
	}
	rawSystem, revision, err := env.entities.Load(context.Background(), domain.KindSystem, sysID)
	if err != nil {
		t.Fatal(err)
	}
	var system domain.System
	if err := json.Unmarshal(rawSystem, &system); err != nil {
		t.Fatal(err)
	}
	system.Status = domain.SystemStatus("offline")
	updatedSystem, err := json.Marshal(system)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.SaveWithJournal(context.Background(), domain.KindSystem, updatedSystem, revision, "mut_ticket_offline", json.RawMessage(`{"test":"offline"}`), time.Minute, ""); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := env.svc.IssueTicket(context.Background(), sysID, "ticket-offline-replay"); !errors.Is(err, ErrConflict) {
		t.Fatalf("offline ticket replay err=%v, want conflict", err)
	}
	expired, err := env.svc.deps.Tickets.Issue(ctxBG(), sysID, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	env.clock.Advance(time.Minute)
	if err := env.svc.ConsumeTicket(context.Background(), sysID, expired.Token); !errors.Is(err, ErrForbidden) {
		t.Fatalf("expired ticket err=%v", err)
	}
	cfg := Config{}
	if err := cfg.validate(); err == nil {
		t.Fatal("empty config accepted")
	}
	valid := Config{AcceptLeaseTTL: time.Millisecond, RunningLeaseTTL: time.Millisecond, IdempotencyTTL: time.Millisecond, IdempotencyTenant: "x", TicketTTL: time.Millisecond, TicketTenant: "x", ChannelPollInterval: time.Millisecond, SettlementRetryInterval: time.Millisecond, SettlementScanPageSize: 1, ChannelPageLimit: 1, ReaperBatchSize: 1, MaxBodyBytes: 1, MaxLogMessages: 1, MaxLogMessageBytes: 1, MaxStoredLogLines: 1, LogRetentionTTL: time.Millisecond, EventShardCount: 1, WritePin: redisstore.Pin{}}
	if err := valid.validate(); err != nil {
		t.Fatalf("valid config %v", err)
	}
	for _, check := range []struct {
		mutate func(*Config)
		want   string
	}{
		{func(c *Config) { c.AcceptLeaseTTL = 0 }, "accept lease TTL"},
		{func(c *Config) { c.RunningLeaseTTL = 0 }, "running lease TTL"},
		{func(c *Config) { c.IdempotencyTTL = 0 }, "idempotency TTL"},
		{func(c *Config) { c.IdempotencyTenant = "" }, "idempotency tenant"},
		{func(c *Config) { c.TicketTTL = 0 }, "ticket TTL"},
		{func(c *Config) { c.TicketTenant = "" }, "ticket tenant"},
		{func(c *Config) { c.ChannelPollInterval = 0 }, "channel poll interval"},
		{func(c *Config) { c.SettlementRetryInterval = 0 }, "settlement retry interval"},
		{func(c *Config) { c.SettlementScanPageSize = 0 }, "settlement scan page size"},
		{func(c *Config) { c.ChannelPageLimit = 0 }, "channel page limit"},
		{func(c *Config) { c.ReaperBatchSize = 0 }, "reaper batch size"},
		{func(c *Config) { c.MaxBodyBytes = 0 }, "max body bytes"},
		{func(c *Config) { c.MaxLogMessages = 0 }, "max log messages"},
		{func(c *Config) { c.MaxLogMessageBytes = 0 }, "max log message bytes"},
		{func(c *Config) { c.MaxStoredLogLines = 0 }, "max stored log lines"},
		{func(c *Config) { c.LogRetentionTTL = 0 }, "log retention TTL"},
	} {
		bad := valid
		check.mutate(&bad)
		if err := bad.validate(); err == nil || !strings.Contains(err.Error(), check.want) {
			t.Fatalf("%s: got %v", check.want, err)
		}
	}
	ordered := valid
	ordered.RunningLeaseTTL = 0
	ordered.IdempotencyTenant = ""
	if err := ordered.validate(); err == nil || !strings.Contains(err.Error(), "running lease TTL") {
		t.Fatalf("ordering: got %v", err)
	}
}

func TestDependencyValidationBranches(t *testing.T) {
	env := newNodeTestEnv(t)
	valid := env.svc.deps
	for _, mutate := range []func(*Dependencies){
		func(d *Dependencies) { d.Entities = nil }, func(d *Dependencies) { d.Store = nil }, func(d *Dependencies) { d.Slots = nil }, func(d *Dependencies) { d.Idempotency = nil }, func(d *Dependencies) { d.Tickets = nil }, func(d *Dependencies) { d.Clock = nil }, func(d *Dependencies) { d.IDs = nil },
	} {
		bad := valid
		mutate(&bad)
		if err := bad.validate(); err == nil {
			t.Fatal("invalid dependencies accepted")
		}
	}
	if _, err := NewService(env.svc.cfg, Dependencies{}); err == nil {
		t.Fatal("empty dependencies accepted")
	}
	if _, err := NewService(env.svc.cfg, valid); err != nil {
		t.Fatal(err)
	}
}

func TestCompletionReconcilesCanonicalEntitiesAndEvent(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID, jobID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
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
		IdempotencyKey: "job-idem",
		State:          domain.JobRunning,
	}
	rawJob, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindJob, rawJob); err != nil {
		t.Fatal(err)
	}
	canonicalAttempt := domain.Attempt{
		Envelope:         domain.Envelope{ID: attemptID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		JobID:            jobID,
		SystemID:         sysID,
		FenceToken:       1,
		LeaseExpiresAtMs: now.Add(time.Minute).UnixMilli(),
		HandoffMode:      domain.HandoffJITEphemeral,
		IsolationClass:   "moby-rootless",
		EstimatedUnits:   1,
		State:            domain.AttemptRunning,
	}
	rawAttempt, err := json.Marshal(canonicalAttempt)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindAttempt, rawAttempt); err != nil {
		t.Fatal(err)
	}

	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	claimRaw := []byte(`{"attempt_id":"` + attemptID + `"}`)
	claimed, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-canonical", claimRaw, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	completeRaw := []byte(`{"exit_code":0,"outcome_class":"missing_evidence","measured_usage":3,"measured_duration_ms":3123,"log_complete":true}`)
	measured := int64(3)
	duration := int64(3123)
	logComplete := true
	completed, _, _, err := env.svc.CompleteAttemptWithOutcomeClass(ctx, sysID, attemptID, claimed.FenceToken, 0, "missing_evidence", "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", &measured, &duration, &logComplete, "complete-canonical", completeRaw)
	if err != nil {
		t.Fatal(err)
	}
	if completed.State != domain.AttemptFailed {
		t.Fatalf("runtime completion state=%s, want failed", completed.State)
	}
	if _, err := env.svc.ReconcileBudgetActions(ctx, env.svc.cfg.SettlementRetryInterval); err != nil {
		t.Fatalf("settle/reconcile completed attempt: %v", err)
	}
	if err := env.svc.reconcileTerminalAttempt(ctx, completed); err != nil {
		t.Fatalf("duplicate reconciliation is not idempotent: %v", err)
	}

	raw, _, err := env.entities.Load(ctx, domain.KindAttempt, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	var gotAttempt domain.Attempt
	if err := json.Unmarshal(raw, &gotAttempt); err != nil {
		t.Fatal(err)
	}
	if gotAttempt.State != domain.AttemptFailed || gotAttempt.OutcomeClass == nil || *gotAttempt.OutcomeClass != domain.OutcomeClassMissingEvidence {
		t.Fatalf("canonical attempt after reconciliation=%#v", gotAttempt)
	}
	if gotAttempt.MeasuredUsage == nil || *gotAttempt.MeasuredUsage != 3 {
		t.Fatalf("canonical measured usage=%v", gotAttempt.MeasuredUsage)
	}
	if gotAttempt.MeasuredDurationMS == nil || *gotAttempt.MeasuredDurationMS != 3123 {
		t.Fatalf("canonical measured duration=%v", gotAttempt.MeasuredDurationMS)
	}
	if gotAttempt.LogComplete == nil || !*gotAttempt.LogComplete {
		t.Fatalf("canonical log completeness=%v", gotAttempt.LogComplete)
	}

	raw, _, err = env.entities.Load(ctx, domain.KindJob, jobID)
	if err != nil {
		t.Fatal(err)
	}
	var gotJob domain.Job
	if err := json.Unmarshal(raw, &gotJob); err != nil {
		t.Fatal(err)
	}
	if gotJob.State != domain.JobFailed {
		t.Fatalf("canonical job state=%s, want failed", gotJob.State)
	}

	eventID := domain.DeterministicEntityID(domain.KindEvent, "node-attempt-completed-v1", attemptID)
	raw, eventRevision, err := env.entities.Load(ctx, domain.KindEvent, eventID)
	if err != nil {
		t.Fatal(err)
	}
	firstEventRaw := string(raw)
	var event domain.Event
	if err := json.Unmarshal(raw, &event); err != nil {
		t.Fatal(err)
	}
	if event.Type != "attempt.completed" || event.Data["outcome_class"] != string(domain.OutcomeClassMissingEvidence) || event.Data["state"] != string(domain.AttemptFailed) || event.Data["executor_digest"] != "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef" || event.Data["measured_duration_ms"] != float64(3123) || event.Data["log_complete"] != true {
		t.Fatalf("completion event=%#v", event)
	}
	if gotAttempt.ExecutorDigest == nil || *gotAttempt.ExecutorDigest != "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef" {
		t.Fatalf("canonical executor digest=%v", gotAttempt.ExecutorDigest)
	}
	pending, err := env.svc.deps.Outbox.Pending(ctx, event.Shard, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	var pendingCompleted *domain.Event
	for i := range pending {
		if pending[i].ID == eventID {
			pendingCompleted = &pending[i]
		}
	}
	if pendingCompleted == nil {
		t.Fatalf("completion event %q missing from outbox shard %d", eventID, event.Shard)
	}
	if !pendingCompleted.CreatedAt.Equal(event.CreatedAt) {
		t.Fatalf("outbox completion event created_at=%s, want canonical %s", pendingCompleted.CreatedAt, event.CreatedAt)
	}

	env.clock.Advance(time.Second)
	if err := env.svc.reconcileTerminalAttempt(ctx, completed); err != nil {
		t.Fatalf("later duplicate reconciliation is not idempotent: %v", err)
	}
	raw, _, err = env.entities.Load(ctx, domain.KindEvent, eventID)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != firstEventRaw {
		t.Fatal("duplicate reconciliation rewrote the canonical completion event")
	}
	pending, err = env.svc.deps.Outbox.Pending(ctx, event.Shard, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	pendingCompleted = nil
	for i := range pending {
		if pending[i].ID == eventID {
			pendingCompleted = &pending[i]
		}
	}
	if pendingCompleted == nil || !pendingCompleted.CreatedAt.Equal(event.CreatedAt) {
		t.Fatalf("duplicate reconciliation rewrote outbox event=%#v, want canonical created_at %s", pendingCompleted, event.CreatedAt)
	}

	conflictingEvent := event
	conflictingEvent.Data["outcome_class"] = string(domain.OutcomeClassPassed)
	conflictingRaw, err := json.Marshal(conflictingEvent)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.Save(ctx, domain.KindEvent, conflictingRaw, eventRevision); err != nil {
		t.Fatal(err)
	}
	if err := env.svc.reconcileTerminalAttempt(ctx, completed); err == nil || !strings.Contains(err.Error(), "conflicting evidence") {
		t.Fatalf("conflicting event err=%v, want completion-event conflict", err)
	}

	passed := domain.OutcomeClassPassed
	conflicting := completed
	conflicting.State = domain.AttemptSucceeded
	conflicting.OutcomeClass = &passed
	if err := env.svc.reconcileTerminalAttempt(ctx, conflicting); err == nil || !strings.Contains(err.Error(), "conflicting terminal evidence") {
		t.Fatalf("conflicting retry err=%v, want terminal-evidence conflict", err)
	}
	failedClass := domain.OutcomeClassFailed
	conflictingClass := completed
	conflictingClass.OutcomeClass = &failedClass
	if err := env.svc.reconcileTerminalAttempt(ctx, conflictingClass); err == nil || !strings.Contains(err.Error(), "conflicting terminal evidence") {
		t.Fatalf("conflicting class err=%v, want terminal-evidence conflict", err)
	}
	otherUsage := int64(4)
	conflictingUsage := completed
	conflictingUsage.MeasuredUsage = &otherUsage
	if err := env.svc.reconcileTerminalAttempt(ctx, conflictingUsage); err == nil || !strings.Contains(err.Error(), "conflicting terminal evidence") {
		t.Fatalf("conflicting usage err=%v, want terminal-evidence conflict", err)
	}
	raw, _, err = env.entities.Load(ctx, domain.KindAttempt, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &gotAttempt); err != nil {
		t.Fatal(err)
	}
	if gotAttempt.State != domain.AttemptFailed || gotAttempt.OutcomeClass == nil || *gotAttempt.OutcomeClass != domain.OutcomeClassMissingEvidence {
		t.Fatalf("conflicting retry overwrote canonical evidence: %#v", gotAttempt)
	}
}

func TestReadAttemptRejectsInconsistentOutcomeEvidence(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID := env.id(t, domain.KindPool)
	attemptID := env.id(t, domain.KindAttempt)
	key, err := redisstore.PoolAttemptKey(poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	env.fake.mu.Lock()
	env.fake.db[key] = map[string]string{
		"job": env.id(t, domain.KindJob), "sys": env.id(t, domain.KindSystem), "state": "failed",
		"outcome_class": "passed", "measured_usage": "1",
	}
	env.fake.mu.Unlock()
	if _, err := env.svc.readAttempt(context.Background(), poolID, attemptID); err == nil || !strings.Contains(err.Error(), "inconsistent") {
		t.Fatalf("read inconsistent outcome err=%v", err)
	}
}

func TestExpiredOfferedAttemptReconcilesTerminalOutcome(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	now := env.clock.Now().UTC()
	pool := domain.Pool{Envelope: domain.Envelope{ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, Name: "offer-reaper", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}}
	rawPool, err := json.Marshal(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindPool, rawPool); err != nil {
		t.Fatal(err)
	}
	attemptID, jobID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
	job := domain.Job{
		Envelope: domain.Envelope{ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, TenantID: "tenant-a", PoolID: poolID,
		SourceID: env.id(t, domain.KindSource), ProfileID: env.id(t, domain.KindExecutionProfile), Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
		EstimatedUnits: 1, IdempotencyKey: "expired-offer-job", State: domain.JobRunning,
	}
	rawJob, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindJob, rawJob); err != nil {
		t.Fatal(err)
	}
	canonicalAttempt := domain.Attempt{
		Envelope: domain.Envelope{ID: attemptID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, JobID: jobID, SystemID: sysID,
		FenceToken: 1, LeaseExpiresAtMs: now.Add(time.Second).UnixMilli(), HandoffMode: domain.HandoffJITEphemeral, IsolationClass: "moby-rootless", EstimatedUnits: 1, State: domain.AttemptOffered,
	}
	rawAttempt, err := json.Marshal(canonicalAttempt)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindAttempt, rawAttempt); err != nil {
		t.Fatal(err)
	}
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	env.clock.Advance(31 * time.Second)
	reaped, err := env.svc.ReapExpiredLeases(ctx)
	if err != nil || reaped != 1 {
		t.Fatalf("reaped=%d err=%v, want 1", reaped, err)
	}
	runtimeAttempt, err := env.svc.readAttempt(ctx, poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if runtimeAttempt.State != domain.AttemptCancelled || runtimeAttempt.OutcomeClass == nil || *runtimeAttempt.OutcomeClass != domain.OutcomeClassCancelled || runtimeAttempt.MeasuredUsage == nil || *runtimeAttempt.MeasuredUsage != 0 {
		t.Fatalf("reaped offered attempt=%#v", runtimeAttempt)
	}
	pending, err := env.store.PendingBudgetActions(ctx, poolID, 10)
	if err != nil || len(pending) != 1 || pending[0] != attemptID {
		t.Fatalf("pending recovery actions=%v err=%v, want [%s]", pending, err, attemptID)
	}
	processed, err := env.svc.ReconcileBudgetActions(ctx, env.svc.cfg.SettlementRetryInterval)
	if err != nil || processed != 1 {
		t.Fatalf("settle/reconcile expired offer processed=%d err=%v, want 1", processed, err)
	}
	raw, _, err := env.entities.Load(ctx, domain.KindAttempt, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	var gotAttempt domain.Attempt
	if err := json.Unmarshal(raw, &gotAttempt); err != nil {
		t.Fatal(err)
	}
	if gotAttempt.State != domain.AttemptCancelled || gotAttempt.OutcomeClass == nil || *gotAttempt.OutcomeClass != domain.OutcomeClassCancelled || gotAttempt.MeasuredUsage == nil || *gotAttempt.MeasuredUsage != 0 {
		t.Fatalf("canonical reaped attempt=%#v", gotAttempt)
	}
	raw, _, err = env.entities.Load(ctx, domain.KindJob, jobID)
	if err != nil {
		t.Fatal(err)
	}
	var gotJob domain.Job
	if err := json.Unmarshal(raw, &gotJob); err != nil {
		t.Fatal(err)
	}
	if gotJob.State != domain.JobCancelled {
		t.Fatalf("canonical job state=%s, want cancelled", gotJob.State)
	}
	eventID := domain.DeterministicEntityID(domain.KindEvent, "node-attempt-completed-v1", attemptID)
	if _, _, err := env.entities.Load(ctx, domain.KindEvent, eventID); err != nil {
		t.Fatalf("expired-offer completion event missing: %v", err)
	}
}

func TestCompletionSettlesBudgetAndReaperExpiresReservation(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID, jobID, budgetID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob), env.id(t, domain.KindBudget)
	now := env.clock.Now().UTC()
	envdoc := func(id string) domain.Envelope {
		return domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}
	}
	job := domain.Job{Envelope: envdoc(jobID), TenantID: "node-test", PoolID: poolID, SourceID: env.id(t, domain.KindSource), ProfileID: env.id(t, domain.KindExecutionProfile), Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "job-settle", BudgetID: &budgetID, State: domain.JobQueued}
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindJob, raw); err != nil {
		t.Fatal(err)
	}
	budget := domain.Budget{Envelope: envdoc(budgetID), Unit: domain.UnitCredits, Window: domain.WindowTotal, Limit: 10}
	raw, err = json.Marshal(budget)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindBudget, raw); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.SyncBudgetLimit(ctx, budgetID, 10, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.entities.ReserveBudget(ctx, budgetID, attemptID, 1, now.Add(10*time.Second).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	env.fake.hash("{pool:" + poolID + "}:att:" + attemptID)["budget_id"] = budgetID
	// Updating the Job after dispatch must not retarget the reservation.
	updatedJob := job
	replacementBudgetID := env.id(t, domain.KindBudget)
	updatedJob.BudgetID = &replacementBudgetID
	updatedJob.Revision++
	updatedRaw, err := json.Marshal(updatedJob)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.Save(ctx, domain.KindJob, updatedRaw, job.Revision); err != nil {
		t.Fatal(err)
	}
	att, status, _, err := env.svc.ClaimLease(ctx, sysID, "settle-claim", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID)
	if err != nil || status != 200 {
		t.Fatalf("claim: %d %v", status, err)
	}
	reservationExpiry := env.fake.zsets["{bud:"+budgetID+"}:resv_active_exp"][attemptID]
	if want := now.Add(env.svc.cfg.RunningLeaseTTL).UnixMilli(); reservationExpiry < want {
		t.Fatalf("claim did not extend reservation expiry to running lease: got %d, want at least %d", reservationExpiry, want)
	}
	done, status, _, err := env.svc.CompleteAttempt(ctx, sysID, attemptID, att.FenceToken, 0, nil, "settle-complete", []byte(`{"exit_code":0}`))
	if err != nil || status != 200 || done.State != domain.AttemptSucceeded {
		t.Fatalf("complete: %d %#v %v", status, done, err)
	}
	if applied, spent, err := env.entities.SettleBudget(ctx, budgetID, attemptID, 1); err != nil || applied || spent != 1 {
		t.Fatalf("settlement replay applied=%v spent=%d err=%v, want idempotent spent 1", applied, spent, err)
	}
	if err := env.svc.releaseAttemptBudget(ctx, done); err != nil {
		t.Fatalf("settled budget release stays idempotent: %v", err)
	}
	if err := env.svc.releaseAttemptBudget(ctx, Attempt{JobID: "missing-job"}); err != nil {
		t.Fatalf("missing job budget release bypass: %v", err)
	}
	if err := env.svc.settleAttemptBudget(ctx, Attempt{EstimatedUnits: 1}); err == nil {
		t.Fatal("settlement without budget ownership unexpectedly succeeded")
	}
	missingReservation := done
	missingReservation.ID = "missing-reservation"
	if err := env.svc.settleAttemptBudget(ctx, missingReservation); err == nil {
		t.Fatal("missing reservation settlement = nil error")
	}
	jobWithoutBudget := job
	jobWithoutBudget.ID = env.id(t, domain.KindJob)
	jobWithoutBudget.BudgetID = nil
	raw, err = json.Marshal(jobWithoutBudget)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindJob, raw); err != nil {
		t.Fatal(err)
	}
	emptyBudget := ""
	if err := env.svc.settleAttemptBudget(ctx, Attempt{ID: "no-budget-attempt", JobID: jobWithoutBudget.ID, budgetID: &emptyBudget, EstimatedUnits: 1}); err != nil {
		t.Fatalf("job without budget settlement bypass: %v", err)
	}
	if err := env.svc.releaseAttemptBudget(ctx, Attempt{ID: "no-budget-attempt", JobID: jobWithoutBudget.ID}); err != nil {
		t.Fatalf("job without budget release bypass: %v", err)
	}
	if err := env.svc.extendAttemptBudget(ctx, Attempt{}, now.UnixMilli()); err != nil {
		t.Fatalf("empty job extension bypass: %v", err)
	}
	if err := env.svc.extendAttemptBudget(ctx, Attempt{JobID: "missing-job"}, now.UnixMilli()); err != nil {
		t.Fatalf("missing job extension bypass: %v", err)
	}
	if err := env.svc.extendAttemptBudget(ctx, Attempt{ID: "no-budget-attempt", JobID: jobWithoutBudget.ID}, now.UnixMilli()); err != nil {
		t.Fatalf("job without budget extension bypass: %v", err)
	}
	cancelled, cancelNow := context.WithCancel(ctx)
	cancelNow()
	if err := env.svc.settleAttemptBudget(cancelled, missingReservation); err == nil {
		t.Fatal("cancelled settlement load = nil error")
	}
	if err := env.svc.extendAttemptBudget(cancelled, Attempt{JobID: jobID}, now.UnixMilli()); err == nil {
		t.Fatal("cancelled extension load = nil error")
	}
	if err := env.svc.releaseAttemptBudget(cancelled, Attempt{JobID: jobID}); err == nil {
		t.Fatal("cancelled release load = nil error")
	}

	pool := domain.Pool{Envelope: envdoc(poolID), Name: "reaper", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}}
	rawPool, err := json.Marshal(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindPool, rawPool); err != nil {
		t.Fatal(err)
	}

	expiredBudgetID := env.id(t, domain.KindBudget)
	budget.ID = expiredBudgetID
	raw, err = json.Marshal(budget)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindBudget, raw); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.SyncBudgetLimit(ctx, expiredBudgetID, 10, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.entities.ReserveBudget(ctx, expiredBudgetID, "expired-attempt", 2, now.Add(time.Minute).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	interruptedID := env.id(t, domain.KindAttempt)
	if _, _, err := env.entities.ReserveBudget(ctx, budgetID, interruptedID, 1, now.Add(10*time.Second).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	offerTestAttempt(t, env.store, poolID, sysID, interruptedID, jobID)
	env.fake.hash("{pool:" + poolID + "}:att:" + interruptedID)["budget_id"] = budgetID
	claimed, status, _, err := env.svc.ClaimLease(ctx, sysID, "interrupted-claim", []byte(`{"attempt_id":"`+interruptedID+`"}`), interruptedID)
	if err != nil || status != 200 || claimed.FenceToken < 1 {
		t.Fatalf("interrupted claim: %d %#v %v", status, claimed, err)
	}
	env.clock.Advance(2 * time.Minute)
	reaped, err := env.svc.ReapExpiredLeases(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if reaped != 2 {
		t.Fatalf("reaped=%d, want one interrupted lease and one expired budget reservation", reaped)
	}
	after, err := env.svc.readAttempt(ctx, poolID, interruptedID)
	if err != nil || after.State != domain.AttemptReconciling || after.FenceToken == claimed.FenceToken {
		t.Fatalf("interrupted attempt did not reconcile with a fresh fence: %+v err=%v", after, err)
	}
	if exists := env.fake.db["{bud:"+budgetID+"}:resv"][interruptedID]; exists != "" {
		t.Fatalf("interrupted reservation %q was not released", interruptedID)
	}
}

type failingSettlementPin struct {
	redisstore.DurabilityPin
	errSettlement error
}

func (p failingSettlementPin) Run(ctx context.Context, script *redisstore.Script, keys []string, args []any, pin redisstore.Pin) (any, error) {
	if script == redisstore.BudgetSettle {
		return nil, p.errSettlement
	}
	return p.DurabilityPin.Run(ctx, script, keys, args, pin)
}

func TestLegacyBudgetedAttemptExtendsAndSettlesFallbackReservation(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID, jobID, budgetID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob), env.id(t, domain.KindBudget)
	now := env.clock.Now().UTC()
	pool := domain.Pool{
		Envelope: domain.Envelope{ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Name:     "legacy settlement",
		Tiers:    []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	}
	poolRaw, err := json.Marshal(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindPool, poolRaw); err != nil {
		t.Fatal(err)
	}
	job := domain.Job{
		Envelope: domain.Envelope{ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TenantID: "node-test", PoolID: poolID, SourceID: env.id(t, domain.KindSource), ProfileID: env.id(t, domain.KindExecutionProfile),
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
		IdempotencyKey: "legacy-budget-job", BudgetID: &budgetID, State: domain.JobQueued,
	}
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindJob, raw); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.SyncBudgetLimit(ctx, budgetID, 10, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.entities.ReserveBudget(ctx, budgetID, attemptID, 1, now.Add(10*time.Second).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	delete(env.fake.hash("{pool:"+poolID+"}:att:"+attemptID), "budget_id")

	claimed, status, _, err := env.svc.ClaimLease(ctx, sysID, "legacy-claim", []byte("{}"), attemptID)
	if err != nil || status != 200 {
		t.Fatalf("legacy claim status=%d err=%v", status, err)
	}
	if got := env.fake.zsets["{bud:"+budgetID+"}:resv_active_exp"][attemptID]; got != claimed.LeaseExpiresAtMs {
		t.Fatalf("legacy reservation expiry=%d, want lease deadline %d", got, claimed.LeaseExpiresAtMs)
	}

	errSettlementUnavailable := errors.New("injected settlement failure")
	deps := env.svc.deps
	deps.Store, err = redisstore.NewStore(failingSettlementPin{
		DurabilityPin: env.svc.deps.Slots,
		errSettlement: errSettlementUnavailable,
	}, env.clock)
	if err != nil {
		t.Fatal(err)
	}
	failingService, err := NewService(env.svc.cfg, deps)
	if err != nil {
		t.Fatal(err)
	}
	if _, status, _, err := failingService.CompleteAttempt(ctx, sysID, attemptID, claimed.FenceToken, 0, nil, "legacy-complete", []byte("{}")); err != nil || status != 200 {
		t.Fatalf("legacy completion status=%d err=%v, want deferred settlement success", status, err)
	}
	if pending, err := env.store.PendingBudgetActions(ctx, poolID, 10); err != nil || len(pending) != 1 || pending[0] != attemptID {
		t.Fatalf("pending legacy settlements = %v, err = %v, want %s", pending, err, attemptID)
	}

	// A fresh service recovers from Valkey before any completion retry. A
	// later Job change must not redirect the queued settlement.
	job.BudgetID = nil
	job.Revision++
	raw, err = json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.Save(ctx, domain.KindJob, raw, 1); err != nil {
		t.Fatal(err)
	}
	restarted, err := NewService(env.svc.cfg, env.svc.deps)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restarted.ReconcileBudgetActions(ctx, time.Second); err != nil {
		t.Fatal(err)
	}
	if pending, err := env.store.PendingBudgetActions(ctx, poolID, 10); err != nil || len(pending) != 0 {
		t.Fatalf("pending settlements after recovery = %v, err = %v, want none", pending, err)
	}
	if budget := env.fake.db["{bud:"+budgetID+"}"]; budget["reserved"] != "0" || budget["spent"] != "1" {
		t.Fatalf("budget after reconciliation = %v, want one spent and none reserved before HTTP replay", budget)
	}
	if _, status, _, err := restarted.CompleteAttempt(ctx, sysID, attemptID, claimed.FenceToken, 0, nil, "legacy-complete", []byte("{}")); err != nil || status != 200 {
		t.Fatalf("legacy completion status=%d err=%v", status, err)
	}
	if applied, spent, err := env.entities.SettleBudget(ctx, budgetID, attemptID, 1); err != nil || applied || spent != 1 {
		t.Fatalf("legacy settlement replay applied=%v spent=%d err=%v, want idempotent spent 1", applied, spent, err)
	}
}

func TestReapedOfferReservationClaimDoesNotMutatePool(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	budgetID, jobID, attemptID := env.id(t, domain.KindBudget), env.id(t, domain.KindJob), env.id(t, domain.KindAttempt)
	if err := env.entities.SyncBudgetLimit(ctx, budgetID, 10, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.entities.ReserveBudget(ctx, budgetID, attemptID, 1, env.clock.Now().Add(time.Second).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	offer, err := env.store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
		PoolID: poolID, SystemID: sysID, AttemptID: attemptID, JobID: jobID, BudgetID: budgetID,
		HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
		Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100}, AcceptTTL: 30 * time.Second,
	}, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	env.clock.Advance(2 * time.Second)
	reaped, err := env.store.ReapExpiredReservations(ctx, budgetID, 10, redisstore.Pin{})
	if err != nil || reaped != 1 {
		t.Fatalf("reaped=%d err=%v, want the expired offer reservation", reaped, err)
	}
	if _, _, _, err := env.svc.ClaimLease(ctx, sysID, "reaped-reservation-claim", []byte("{}"), attemptID); !errors.Is(err, ErrConflict) {
		t.Fatalf("claim without owned reservation error=%v, want conflict", err)
	}
	att, err := env.svc.readAttempt(ctx, poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if att.State != domain.AttemptOffered || att.FenceToken != offer.FenceToken || att.LeaseExpiresAtMs != offer.LeaseExpiresAtMs {
		t.Fatalf("claim mutated pool attempt without budget ownership: %+v, offer %+v", att, offer)
	}
	ctr, err := redisstore.PoolCtrKey(poolID)
	if err != nil {
		t.Fatal(err)
	}
	if inflight := env.fake.hash(ctr)["inflight"]; inflight != "" && inflight != "0" {
		t.Fatalf("inflight=%q after rejected claim", inflight)
	}
}

func TestLeaseBudgetFailuresPreserveFencingAndOwnedReservations(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	budgetID, jobID := env.id(t, domain.KindBudget), env.id(t, domain.KindJob)
	if err := env.entities.SyncBudgetLimit(ctx, budgetID, 10, 1); err != nil {
		t.Fatal(err)
	}
	offer := func() string {
		t.Helper()
		id := env.id(t, domain.KindAttempt)
		_, err := env.store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
			PoolID: poolID, SystemID: sysID, AttemptID: id, JobID: jobID, BudgetID: budgetID,
			HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
			Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100}, AcceptTTL: 30 * time.Second,
		}, redisstore.Pin{})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}

	expired := offer()
	expiresAt := env.clock.Now().Add(time.Second)
	if _, _, err := env.entities.ReserveBudget(ctx, budgetID, expired, 1, expiresAt.UnixMilli()); err != nil {
		t.Fatal(err)
	}
	env.clock.Advance(time.Second)
	expiryKey := "{bud:" + budgetID + "}:resv_exp"
	activeExpiryKey := "{bud:" + budgetID + "}:resv_active_exp"
	if _, status, _, err := env.svc.ClaimLease(ctx, sysID, "expired-budget-claim", []byte("{}"), expired); !errors.Is(err, ErrConflict) {
		t.Fatalf("expired pending reservation claim status=%d err=%v, want conflict", status, err)
	}
	expiredAttempt, err := env.svc.readAttempt(ctx, poolID, expired)
	if err != nil {
		t.Fatal(err)
	}
	if expiredAttempt.State != domain.AttemptOffered {
		t.Fatalf("expired pending claim mutated attempt to %+v", expiredAttempt)
	}
	if got := env.fake.zsets[expiryKey][expired]; got != expiresAt.UnixMilli() {
		t.Fatalf("expired pending reservation expiry=%d, want unchanged %d", got, expiresAt.UnixMilli())
	}

	recoverable := offer()
	// Budget ownership is installed before the pool mutation. A missing
	// reservation therefore fails closed without creating a half-claimed attempt.
	if _, _, _, err := env.svc.ClaimLease(ctx, sysID, "retryable-claim", []byte("{}"), recoverable); !errors.Is(err, ErrConflict) {
		t.Fatalf("initial claim without reservation error=%v", err)
	}
	beforeRecovery, err := env.svc.readAttempt(ctx, poolID, recoverable)
	if err != nil {
		t.Fatal(err)
	}
	if beforeRecovery.State != domain.AttemptOffered {
		t.Fatalf("missing budget mutated attempt to %+v", beforeRecovery)
	}
	if _, _, err := env.entities.ReserveBudget(ctx, budgetID, recoverable, 1, env.clock.Now().Add(time.Second).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	afterRecovery, _, _, err := env.svc.ClaimLease(ctx, sysID, "retryable-claim", []byte("{}"), recoverable)
	if err != nil || afterRecovery.FenceToken != beforeRecovery.FenceToken || afterRecovery.Revision != beforeRecovery.Revision+1 {
		t.Fatalf("claim after budget recovery=%+v before=%+v error=%v", afterRecovery, beforeRecovery, err)
	}
	if got := env.fake.zsets[activeExpiryKey][recoverable]; got != afterRecovery.LeaseExpiresAtMs {
		t.Fatalf("recovered reservation expires at %d, want %d", got, afterRecovery.LeaseExpiresAtMs)
	}
	if _, _, _, err := env.svc.CompleteAttempt(ctx, sysID, recoverable, afterRecovery.FenceToken, 0, nil, "settle-recovered", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	live := offer()
	if _, _, err := env.entities.ReserveBudget(ctx, budgetID, live, 1, env.clock.Now().Add(time.Second).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	claimed, _, _, err := env.svc.ClaimLease(ctx, sysID, "live-budget-claim", []byte("{}"), live)
	if err != nil {
		t.Fatal(err)
	}
	reservedUntil := env.fake.zsets[activeExpiryKey][live]
	env.clock.Advance(time.Second)
	if _, _, _, err := env.svc.RenewLease(ctx, sysID, live, claimed.FenceToken+1, "bad-fence-renew", []byte("{}")); !errors.Is(err, ErrConflict) || !strings.Contains(err.Error(), "ERR_FENCE_MISMATCH") {
		t.Fatalf("wrong-fence renew error=%v", err)
	}
	if got := env.fake.zsets[activeExpiryKey][live]; got != reservedUntil {
		t.Fatalf("rejected renewal changed reservation to %d, want %d", got, reservedUntil)
	}
	env.fake.zsets[activeExpiryKey][live] = env.clock.Now().Add(-time.Millisecond).UnixMilli()
	renewed, _, _, err := env.svc.RenewLease(ctx, sysID, live, claimed.FenceToken, "expired-active-renew", []byte("{}"))
	if err != nil {
		t.Fatalf("renew with expired active reservation deadline: %v", err)
	}
	if got := env.fake.zsets[activeExpiryKey][live]; got != renewed.LeaseExpiresAtMs {
		t.Fatalf("active reservation expiry=%d, want renewed lease deadline %d", got, renewed.LeaseExpiresAtMs)
	}
	if _, err := env.store.BudgetRelease(ctx, budgetID, live, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := env.svc.RenewLease(ctx, sysID, live, claimed.FenceToken, "missing-budget-renew", []byte("{}")); !errors.Is(err, ErrConflict) {
		t.Fatalf("missing budget renew error=%v, want conflict", err)
	}
	if _, status, _, err := env.svc.CompleteAttempt(ctx, sysID, live, claimed.FenceToken, 0, nil, "missing-budget-complete", []byte("{}")); err != nil || status != 200 {
		t.Fatalf("missing budget completion status=%d err=%v, want terminal fact accepted", status, err)
	}
}

func TestValidateLogBatchBoundaries(t *testing.T) {
	env := newNodeTestEnv(t)
	if err := env.svc.validateLogBatch(-1, []string{"x"}); err == nil {
		t.Fatal("negative log offset accepted")
	}
	if err := env.svc.validateLogBatch(0, nil); err == nil {
		t.Fatal("empty log batch accepted")
	}
	if err := env.svc.validateLogBatch(0, make([]string, env.svc.cfg.MaxLogMessages+1)); err == nil {
		t.Fatal("oversized log message count accepted")
	}
	if err := env.svc.validateLogBatch(0, []string{strings.Repeat("x", int(env.svc.cfg.MaxLogMessageBytes)+1)}); err == nil {
		t.Fatal("oversized log message accepted")
	}
	if err := env.svc.validateLogBatch(9223372036854775807, []string{"x"}); err == nil {
		t.Fatal("overflowing log offset accepted")
	}
	if err := env.svc.validateLogBatch(0, []string{"x"}); err != nil {
		t.Fatalf("valid log batch rejected: %v", err)
	}
}

func TestLeaseMutationPreflightFailuresDoNotProtectBudget(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	budgetID, jobID := env.id(t, domain.KindBudget), env.id(t, domain.KindJob)
	if err := env.entities.SyncBudgetLimit(ctx, budgetID, 10, 1); err != nil {
		t.Fatal(err)
	}
	offer := func() string {
		t.Helper()
		id := env.id(t, domain.KindAttempt)
		if _, _, err := env.entities.ReserveBudget(ctx, budgetID, id, 1, env.clock.Now().Add(time.Minute).UnixMilli()); err != nil {
			t.Fatal(err)
		}
		if _, err := env.store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
			PoolID: poolID, SystemID: sysID, AttemptID: id, JobID: jobID, BudgetID: budgetID,
			HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
			Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100}, AcceptTTL: time.Second,
		}, redisstore.Pin{}); err != nil {
			t.Fatal(err)
		}
		return id
	}
	pendingKey := "{bud:" + budgetID + "}:resv_exp"

	expiredOffer := offer()
	expiredPending := env.fake.zsets[pendingKey][expiredOffer]
	env.clock.Advance(2 * time.Second)
	if _, _, _, err := env.svc.ClaimLease(ctx, sysID, "expired-offer-claim", []byte("{}"), expiredOffer); !errors.Is(err, ErrConflict) {
		t.Fatalf("expired offer claim err=%v", err)
	}
	if got := env.fake.zsets[pendingKey][expiredOffer]; got != expiredPending {
		t.Fatalf("expired offer protection changed pending expiry to %d, want %d", got, expiredPending)
	}

	offered := offer()
	offeredPending := env.fake.zsets[pendingKey][offered]
	offeredAtt, err := env.svc.readAttempt(ctx, poolID, offered)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := env.svc.RenewLease(ctx, sysID, offered, offeredAtt.FenceToken, "offered-renew", []byte("{}")); !errors.Is(err, ErrConflict) {
		t.Fatalf("offered renew err=%v", err)
	}
	if got := env.fake.zsets[pendingKey][offered]; got != offeredPending {
		t.Fatalf("rejected renew protection changed pending expiry to %d, want %d", got, offeredPending)
	}
}

func TestRenewPreflightAndProtectionFailures(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	budgetID, jobID, attemptID := env.id(t, domain.KindBudget), env.id(t, domain.KindJob), env.id(t, domain.KindAttempt)
	if err := env.entities.SyncBudgetLimit(ctx, budgetID, 10, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.entities.ReserveBudget(ctx, budgetID, attemptID, 1, env.clock.Now().Add(time.Minute).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	if _, err := env.store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
		PoolID: poolID, SystemID: sysID, AttemptID: attemptID, JobID: jobID, BudgetID: budgetID,
		HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
		Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100}, AcceptTTL: time.Second,
	}, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	claimed, _, _, err := env.svc.ClaimLease(ctx, sysID, "preflight-claim", []byte("{}"), attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := env.svc.RenewLease(ctx, sysID, attemptID, claimed.FenceToken+1, "wrong-fence", []byte("{}")); !errors.Is(err, ErrConflict) {
		t.Fatalf("wrong fence err=%v", err)
	}
	if _, err := env.store.BudgetRelease(ctx, budgetID, attemptID, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := env.svc.RenewLease(ctx, sysID, attemptID, claimed.FenceToken, "missing-budget-renew", []byte("{}")); !errors.Is(err, ErrConflict) {
		t.Fatalf("missing budget renew err=%v", err)
	}
	env.clock.Advance(time.Minute)
	if _, _, _, err := env.svc.RenewLease(ctx, sysID, attemptID, claimed.FenceToken, "expired-renew", []byte("{}")); !errors.Is(err, ErrConflict) {
		t.Fatalf("expired renew err=%v", err)
	}
	att, err := env.svc.readAttempt(ctx, poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if att.LeaseExpiresAtMs != claimed.LeaseExpiresAtMs {
		t.Fatalf("renew without budget mutated lease: got %+v want expiry %d", att, claimed.LeaseExpiresAtMs)
	}
}

func TestConsumeTicketRejectsWrongSubject(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	ticket, err := env.svc.deps.Tickets.Issue(ctx, "sys-owner", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.svc.ConsumeTicket(ctx, "sys-other", ticket.Token); !errors.Is(err, ErrForbidden) {
		t.Fatalf("wrong subject err=%v", err)
	}
	valid, err := env.svc.deps.Tickets.Issue(ctx, "sys-owner", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.svc.ConsumeTicket(ctx, "sys-owner", valid.Token); err != nil {
		t.Fatalf("valid ticket err=%v", err)
	}
}

func TestLeaseRenewalReplayValidatesCurrentFence(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	now := env.clock.Now().UTC()
	pool := domain.Pool{Envelope: domain.Envelope{ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, Name: "renew-replay-reaper", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}}
	rawPool, err := json.Marshal(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindPool, rawPool); err != nil {
		t.Fatal(err)
	}
	attemptID := env.id(t, domain.KindAttempt)
	jobID := env.id(t, domain.KindJob)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	claimRaw := []byte(`{"attempt_id":"` + attemptID + `"}`)
	claimed, status, _, err := env.svc.ClaimLease(ctx, sysID, "claim-renew-replay", claimRaw, attemptID)
	if err != nil || status != 200 {
		t.Fatalf("claim status=%d err=%v", status, err)
	}
	renewRaw := []byte(`{}`)
	if _, status, _, err := env.svc.RenewLease(ctx, sysID, attemptID, claimed.FenceToken, "renew-before-reap", renewRaw); err != nil || status != 200 {
		t.Fatalf("initial renew status=%d err=%v", status, err)
	}
	if _, _, _, err := env.svc.RenewLease(ctx, sysID, attemptID, claimed.FenceToken+1, "renew-before-reap", renewRaw); !errors.Is(err, ErrConflict) {
		t.Fatalf("wrong-fence renewal replay err=%v, want conflict", err)
	}
	if _, status, _, err := env.svc.RenewLease(ctx, sysID, attemptID, claimed.FenceToken, "renew-before-reap", renewRaw); err != nil || status != 200 {
		t.Fatalf("exact live renewal replay status=%d err=%v", status, err)
	}
	env.clock.Advance(env.svc.cfg.RunningLeaseTTL + time.Millisecond)
	if reaped, err := env.svc.ReapExpiredLeases(ctx); err != nil || reaped != 1 {
		t.Fatalf("reaped=%d err=%v, want one expired lease", reaped, err)
	}
	if _, _, _, err := env.svc.RenewLease(ctx, sysID, attemptID, claimed.FenceToken, "renew-before-reap", renewRaw); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale renewal replay err=%v, want conflict after reaper fenced the attempt", err)
	}
}
