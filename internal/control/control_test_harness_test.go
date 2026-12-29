package control

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func (m *memStore) SyncPoolSystem(_ context.Context, sys domain.System, entityRev int64) error {
	if sys.Status == "" || entityRev < 1 || sys.MaxConcurrency < 1 || sys.Resources.CPUMillis < 1 || sys.Resources.MemoryBytes < 1 {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := sys.PoolID + ":" + sys.ID
	if m.poolSysRev[key] > entityRev {
		return nil
	}
	m.poolSys[key] = string(sys.Status)
	m.poolSysRev[key] = entityRev
	m.poolSysEntity[key] = sys
	m.writes++
	return nil
}

func (m *memStore) PoolSystemReservedSlots(_ context.Context, poolID, sysID string) (int64, error) {
	if poolID == "" || sysID == "" {
		return 0, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.poolReserved[poolID+":"+sysID], nil
}

func (m *memStore) budgetAccountLocked(budgetID string) *memBudgetAccount {
	account, ok := m.budAccounts[budgetID]
	if !ok {
		account = &memBudgetAccount{reservations: map[string]memBudgetReservation{}, settled: map[string]int64{}}
		m.budAccounts[budgetID] = account
	}
	return account
}

func (m *memStore) SyncBudgetLimit(_ context.Context, budgetID string, limit, entityRev int64) error {
	if limit < 1 || entityRev < 1 {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.budLimitRev[budgetID] > entityRev {
		return nil
	}
	m.budLimits[budgetID] = limit
	m.budLimitRev[budgetID] = entityRev
	m.budgetAccountLocked(budgetID).limit = limit
	m.writes++
	return nil
}

func (m *memStore) ReserveBudget(_ context.Context, budgetID, reservationID string, estimatedUnits, expiresAtMs int64) (int64, int64, error) {
	if estimatedUnits < 1 || reservationID == "" || expiresAtMs < 1 {
		return 0, 0, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	account := m.budgetAccountLocked(budgetID)
	if _, exists := account.reservations[reservationID]; exists {
		return 0, 0, redisstore.ErrDupReservation
	}
	if _, exists := account.settled[reservationID]; exists {
		return 0, 0, redisstore.ErrDupReservation
	}
	if estimatedUnits > account.limit-account.spent-account.reserved {
		return 0, 0, redisstore.ErrBudgetExceeded
	}
	account.reserved += estimatedUnits
	account.reservations[reservationID] = memBudgetReservation{est: estimatedUnits, expiresAtMs: expiresAtMs}
	m.writes++
	return account.reserved, account.limit - account.spent - account.reserved, nil
}

func (m *memStore) ReleaseBudget(_ context.Context, budgetID, reservationID string) (bool, error) {
	if reservationID == "" {
		return false, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	account := m.budgetAccountLocked(budgetID)
	reservation, exists := account.reservations[reservationID]
	if !exists {
		return false, nil
	}
	account.reserved -= reservation.est
	if account.reserved < 0 {
		account.reserved = 0
	}
	delete(account.reservations, reservationID)
	m.writes++
	return true, nil
}

func (m *memStore) EnqueueBudgetAction(_ context.Context, poolID, attemptID string, dueAtMs int64, _ redisstore.Pin) error {
	if poolID == "" || attemptID == "" || dueAtMs < 0 {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.poolActions[poolID+":"+attemptID] = dueAtMs
	m.writes++
	return nil
}

func (m *memStore) RequestAttemptCancellation(_ context.Context, poolID, attemptID, jobID string, _ redisstore.Pin) (string, error) {
	if poolID == "" || attemptID == "" || jobID == "" {
		return "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := poolID + ":" + attemptID
	if !m.poolCancelActive[key] {
		m.poolCancelPending[key] = true
	}
	m.writes++
	return "missing", nil
}

func (m *memStore) ActivateAttemptCancellation(_ context.Context, poolID, attemptID, jobID string, _ redisstore.Pin) (string, error) {
	if poolID == "" || attemptID == "" || jobID == "" {
		return "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := poolID + ":" + attemptID
	m.poolCancelActive[key] = true
	delete(m.poolCancelPending, key)
	m.writes++
	return "missing", nil
}

func (m *memStore) HasPoolRuntimeState(_ context.Context, poolID string) (bool, error) {
	if poolID == "" {
		return false, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	prefix := poolID + ":"
	for key := range m.poolOffers {
		if len(key) >= len(prefix) && key[:len(prefix)] == prefix {
			return true, nil
		}
	}
	return false, nil
}

func (m *memStore) OfferAttempt(_ context.Context, in redisstore.OfferAttemptInput, pin redisstore.Pin) (redisstore.OfferedAttempt, error) {
	var zero redisstore.OfferedAttempt
	if in.PoolID == "" || in.SystemID == "" || in.AttemptID == "" || in.JobID == "" || in.Isolation == "" || in.EstimatedUnits < 1 || in.AcceptTTL < time.Millisecond || in.Resources.CPUMillis < 1 || in.Resources.MemoryBytes < 1 || in.AcceptDeadlineMs < 0 {
		return zero, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.beforeOfferAttempt != nil {
		m.beforeOfferAttempt(in)
	}
	offerKey := in.PoolID + ":" + in.AttemptID
	if existing, ok := m.poolOffers[offerKey]; ok {
		if existing.jobID != in.JobID {
			return zero, redisstore.ErrAttemptConflict
		}
		expiresAt := existing.acceptLeaseExpiresAtMs
		if expiresAt == 0 {
			expiresAt = existing.leaseExpiresAtMs
		}
		if existing.systemID == "" || existing.fenceToken < 1 || expiresAt == 0 {
			return zero, redisstore.ErrAttemptConflict
		}
		return redisstore.OfferedAttempt{SystemID: existing.systemID, FenceToken: existing.fenceToken, LeaseExpiresAtMs: expiresAt}, nil
	}
	key := in.PoolID + ":" + in.SystemID
	leaseExpiresAt := in.AcceptDeadlineMs
	if leaseExpiresAt == 0 {
		leaseExpiresAt = m.clock.Now().Add(in.AcceptTTL).UnixMilli()
	}
	if leaseExpiresAt <= m.clock.Now().UnixMilli() {
		return zero, redisstore.ErrBadInput
	}
	if status, ok := m.poolSys[key]; ok && status != string(domain.SystemOnline) {
		return zero, redisstore.ErrSystemNotOnline
	}
	sys, ok := m.poolSysEntity[key]
	if ok {
		if sys.MaxConcurrency < 1 || m.poolReserved[key] >= sys.MaxConcurrency {
			return zero, redisstore.ErrSystemAtCapacity
		}
		foundIsolation := false
		for _, iso := range sys.SupportedIsolation {
			if iso == in.Isolation {
				foundIsolation = true
				break
			}
		}
		foundMode := false
		for _, mode := range sys.HandoffModes {
			if mode == in.HandoffMode {
				foundMode = true
				break
			}
		}
		if !foundIsolation || !foundMode || sys.Resources.CPUMillis < in.Resources.CPUMillis || sys.Resources.MemoryBytes < in.Resources.MemoryBytes {
			return zero, redisstore.ErrSystemNotEligible
		}
	}
	m.poolReserved[key]++
	m.poolSeq[in.PoolID]++
	fence := m.poolSeq[in.PoolID]
	m.poolOffers[offerKey] = memPoolOffer{jobID: in.JobID, systemID: in.SystemID, fenceToken: fence, leaseExpiresAtMs: leaseExpiresAt, acceptLeaseExpiresAtMs: leaseExpiresAt}
	m.writes++
	return redisstore.OfferedAttempt{SystemID: in.SystemID, FenceToken: fence, LeaseExpiresAtMs: leaseExpiresAt}, nil
}

func (m *memStore) MarkPoolJobMeta(_ context.Context, poolID, jobID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.poolJobMeta[poolID+":"+jobID] = true
	m.writes++
	return nil
}

func (m *memStore) HasPoolJobMeta(_ context.Context, poolID, jobID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.poolJobMeta[poolID+":"+jobID], nil
}

func (m *memStore) Acquire(_ context.Context, key, holderID string, fenceToken int64, expiresAt time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.clock.Now()
	cur := m.leases[key]
	if cur.state == "held" && cur.exp.After(now) {
		if cur.holder == holderID && cur.fence == fenceToken {
			cur.exp = expiresAt
			m.leases[key] = cur
			m.writes++
			return false, nil
		}
		if fenceToken <= cur.lastFence {
			return false, redisstore.ErrFenceMismatch
		}
		return false, redisstore.ErrLeaseHeld
	}
	if fenceToken <= cur.lastFence {
		return false, redisstore.ErrFenceMismatch
	}
	m.leases[key] = memLeaseEntry{holder: holderID, fence: fenceToken, lastFence: fenceToken, exp: expiresAt, state: "held"}
	m.writes++
	return true, nil
}

func (m *memStore) AcquireNext(_ context.Context, key, holderID string, expiresAt time.Time) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.clock.Now()
	cur := m.leases[key]
	if cur.state == "held" && cur.exp.After(now) {
		return 0, redisstore.ErrLeaseHeld
	}
	fence := cur.lastFence + 1
	m.leases[key] = memLeaseEntry{holder: holderID, fence: fence, lastFence: fence, exp: expiresAt, state: "held"}
	m.writes++
	return fence, nil
}

func (m *memStore) Renew(_ context.Context, key, holderID string, fenceToken int64, expiresAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur := m.leases[key]
	if cur.state != "held" {
		return redisstore.ErrNoLease
	}
	if cur.fence != fenceToken {
		return redisstore.ErrFenceMismatch
	}
	if cur.holder != holderID {
		return redisstore.ErrNotHolder
	}
	if !m.clock.Now().Before(cur.exp) {
		return domain.ErrLeaseExpired
	}
	cur.exp = expiresAt
	m.leases[key] = cur
	m.writes++
	return nil
}

func (m *memStore) Release(_ context.Context, key, holderID string, fenceToken int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur := m.leases[key]
	if cur.state != "held" {
		return redisstore.ErrNoLease
	}
	if cur.fence != fenceToken {
		return redisstore.ErrFenceMismatch
	}
	if cur.holder != holderID {
		return redisstore.ErrNotHolder
	}
	if !m.clock.Now().Before(cur.exp) {
		return domain.ErrLeaseExpired
	}
	cur.state = "released"
	m.leases[key] = cur
	m.writes++
	return nil
}

func (m *memStore) ReapExpired(_ context.Context, now time.Time, _ int64) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var n int64
	for k, v := range m.leases {
		if v.state == "held" && !now.Before(v.exp) {
			v.state = "expired"
			m.leases[k] = v
			n++
			m.writes++
		}
	}
	return n, nil
}

func (m *memStore) Append(_ context.Context, event domain.Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := range m.outbox {
		if m.outbox[i].ID == event.ID {
			m.outbox[i] = event
			m.writes++
			return nil
		}
	}
	m.outbox = append(m.outbox, event)
	m.writes++
	return nil
}

func (m *memStore) Pending(_ context.Context, shard int64, afterID string, limit int) ([]domain.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []domain.Event
	for _, ev := range m.outbox {
		if ev.Shard == shard && (afterID == "" || ev.ID > afterID) {
			out = append(out, ev)
			if len(out) == limit {
				break
			}
		}
	}
	return out, nil
}

func (m *memStore) outboxEvents(eventType string) []domain.Event {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []domain.Event
	for _, ev := range m.outbox {
		if ev.Type == eventType {
			out = append(out, ev)
		}
	}
	return out
}

func (m *memStore) Ack(_ context.Context, ids []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	drop := make(map[string]bool, len(ids))
	for _, id := range ids {
		drop[id] = true
	}
	kept := m.outbox[:0]
	for _, ev := range m.outbox {
		if !drop[ev.ID] {
			kept = append(kept, ev)
		}
	}
	m.outbox = kept
	m.writes++
	return nil
}

func (m *memStore) Begin(_ context.Context, tenantID, scopedKey, reqHash, resourceID, poolID string, ttl time.Duration) (redisstore.IdempotencyRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.clock.Now()
	k := tenantID + ":" + scopedKey
	cur, ok := m.idem[k]
	if ok && cur.state == "DONE" && cur.exp.After(now) {
		if cur.reqHash != reqHash {
			return redisstore.IdempotencyRecord{}, redisstore.ErrIdempotencyMismatch
		}
		return redisstore.IdempotencyRecord{
			Outcome:    redisstore.IdemReplay,
			StatusCode: cur.status,
			ETag:       cur.etag,
			Body:       cur.body,
		}, nil
	}
	if ok && cur.state == "IN_PROGRESS" && cur.exp.After(now) {
		if cur.reqHash != reqHash {
			return redisstore.IdempotencyRecord{}, redisstore.ErrIdempotencyMismatch
		}
		return redisstore.IdempotencyRecord{}, redisstore.ErrIdempotencyInflight
	}
	if ok && cur.state == "IN_PROGRESS" && !cur.exp.After(now) && cur.reqHash == reqHash && cur.resourceID != "" {
		cur.exp = now.Add(ttl)
		m.idem[k] = cur
		m.writes++
		return redisstore.IdempotencyRecord{
			Outcome:    redisstore.IdemRecover,
			ResourceID: cur.resourceID,
			PoolID:     cur.poolID,
		}, nil
	}
	m.idem[k] = memIdemEntry{
		state:      "IN_PROGRESS",
		reqHash:    reqHash,
		resourceID: resourceID,
		poolID:     poolID,
		exp:        now.Add(ttl),
	}
	m.writes++
	return redisstore.IdempotencyRecord{
		Outcome:    redisstore.IdemStarted,
		ResourceID: resourceID,
		PoolID:     poolID,
	}, nil
}

func (m *memStore) Commit(_ context.Context, tenantID, scopedKey, reqHash string, status int, etag string, body []byte, ttl time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := tenantID + ":" + scopedKey
	m.idem[k] = memIdemEntry{
		state:   "DONE",
		reqHash: reqHash,
		status:  status,
		etag:    etag,
		body:    append([]byte(nil), body...),
		exp:     m.clock.Now().Add(ttl),
	}
	m.writes++
	return nil
}

func (m *memStore) Abort(_ context.Context, tenantID, scopedKey, reqHash string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := tenantID + ":" + scopedKey
	if cur, ok := m.idem[k]; ok && cur.state == "IN_PROGRESS" && cur.reqHash == reqHash {
		delete(m.idem, k)
	}
	return nil
}

func (m *memStore) AcquirePullRequestAdmissionBarrier(_ context.Context, repositoryID, pullNumber int64, holderID string, ttl time.Duration) (int64, error) {
	key, err := redisstore.PullRequestAdmissionBarrierKey(repositoryID, pullNumber)
	if err != nil || holderID == "" || ttl < time.Millisecond {
		return 0, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.clock.Now()
	expiresAt := now.Add(ttl)
	if cur, ok := m.prBarriers[key]; ok && cur.expiresAt.After(now) && cur.holder != holderID {
		return 0, redisstore.ErrAdmissionBarrierHeld
	}
	m.prBarriers[key] = memPullRequestAdmissionBarrier{holder: holderID, expiresAt: expiresAt}
	m.writes++
	return expiresAt.UnixMilli(), nil
}

func (m *memStore) PullRequestAdmissionBarrierActive(_ context.Context, repositoryID, pullNumber int64) (bool, error) {
	key, err := redisstore.PullRequestAdmissionBarrierKey(repositoryID, pullNumber)
	if err != nil {
		return false, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.prBarriers[key]
	return ok && cur.expiresAt.After(m.clock.Now()), nil
}

func (m *memStore) ReleasePullRequestAdmissionBarrier(ctx context.Context, repositoryID, pullNumber int64, holderID string) (bool, error) {
	return m.ReleasePullRequestAdmissionBarrierWithReport(ctx, repositoryID, pullNumber, holderID, nil, 0)
}

func (m *memStore) ReleasePullRequestAdmissionBarrierWithReport(_ context.Context, repositoryID, pullNumber int64, holderID string, report json.RawMessage, reportTTL time.Duration) (bool, error) {
	key, err := redisstore.PullRequestAdmissionBarrierKey(repositoryID, pullNumber)
	if err != nil || holderID == "" || (len(report) > 0 && reportTTL < time.Millisecond) {
		return false, redisstore.ErrBadInput
	}
	reportKey, err := redisstore.PullRequestCancellationReportKey(repositoryID, pullNumber, holderID)
	if err != nil {
		return false, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.clock.Now()
	cur, ok := m.prBarriers[key]
	if !ok || !cur.expiresAt.After(now) {
		delete(m.prBarriers, key)
		return false, nil
	}
	if cur.holder != holderID {
		return false, redisstore.ErrAdmissionBarrierHeld
	}
	if len(report) > 0 {
		m.prReports[reportKey] = memPullRequestCancellationReport{payload: append(json.RawMessage(nil), report...), expiresAt: now.Add(reportTTL)}
	}
	delete(m.prBarriers, key)
	m.writes++
	return true, nil
}

func (m *memStore) LoadPullRequestCancellationReport(_ context.Context, repositoryID, pullNumber int64, holderID string) (json.RawMessage, bool, error) {
	reportKey, err := redisstore.PullRequestCancellationReportKey(repositoryID, pullNumber, holderID)
	if err != nil {
		return nil, false, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.prReports[reportKey]
	if !ok {
		return nil, false, nil
	}
	if !cur.expiresAt.After(m.clock.Now()) {
		delete(m.prReports, reportKey)
		return nil, false, nil
	}
	return append(json.RawMessage(nil), cur.payload...), true, nil
}

type stubPricingSource struct {
	prop domain.SyncProposal
	err  error
}

func (s stubPricingSource) Propose(_ context.Context, _ *domain.PlatformPolicy, now time.Time) (domain.SyncProposal, error) {
	if s.err != nil {
		return domain.SyncProposal{}, s.err
	}
	p := s.prop
	if p.ObservedAt.IsZero() {
		p.ObservedAt = now
	}
	return p, nil
}

type stubProber struct{ err error }

func (p stubProber) Probe(_ context.Context, _ domain.System) error { return p.err }

func defaultTestConfig() Config {
	return Config{
		Planes:                     []string{domain.Control},
		SchemaCount:                21,
		IdemInflightTTL:            30 * time.Second,
		IdemDoneTTL:                24 * time.Hour,
		MutationJournalTTL:         48 * time.Hour,
		DefaultPageLimit:           20,
		MaxPageLimit:               100,
		EventShardCount:            16,
		DefaultDispatchMode:        domain.DispatchShadow,
		DefaultDedupePolicy:        domain.DedupeNone,
		JobCancellationMaxAttempts: 3,
		ApprovalPolicy:             ApprovalPolicy{ReviewerScopes: []string{"control:approve"}},
		ILBPolicy: ilb.PolicyConfig{
			EWMADecay:         0.85,
			PeakDecay:         0.95,
			UCB1Mu:            0.5,
			DiscountGamma:     0.95,
			Weights:           ilb.Weights{Fit: 1, Load: 1, Pressure: 1, Latency: 1, Health: 1, Cost: 1},
			MaxErrorStreak:    3,
			FitSaturation:     2,
			MinEstimatedUnits: 1,
		},
	}
}

type testControlHarness struct {
	svc   *Service
	store *memStore
	clock *testClock
	ids   *domain.ULIDGenerator
	cfg   Config
}

func newTestControlHarness(t testing.TB, opts ...func(*Config, *Dependencies)) *testControlHarness {
	t.Helper()
	clock := newTestClock()
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	st := newMemStore(clock)
	cfg := defaultTestConfig()
	deps := Dependencies{
		Entities:    st,
		Aux:         st,
		Leases:      st,
		Outbox:      st,
		Idempotency: st,
		Validator:   newTestSchemaValidator(t),
		Clock:       clock,
		IDs:         ids,
		Attempts:    st,
	}
	for _, fn := range opts {
		fn(&cfg, &deps)
	}
	svc, err := NewService(cfg, deps)
	if err != nil {
		t.Fatal(err)
	}
	return &testControlHarness{svc: svc, store: st, clock: clock, ids: ids, cfg: cfg}
}

func persistJobFixture(t *testing.T, h *testControlHarness, poolID, sourceID, profileID, key string) domain.Job {
	t.Helper()
	return persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, key, "t1", domain.JobQueued)
}

func persistJobFixtureForTenant(t *testing.T, h *testControlHarness, poolID, sourceID, profileID, key, tenantID string, state domain.JobState) domain.Job {
	t.Helper()
	id, err := h.ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	now := h.clock.Now().UTC()
	job := domain.Job{
		Envelope: domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TenantID: tenantID, PoolID: poolID, SourceID: sourceID, ProfileID: profileID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
		EstimatedUnits: 1, IdempotencyKey: key, State: state,
	}
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.store.CreateJobAdmission(context.Background(), raw, tenantID, jobAdmissionClass(state), 0, 0, nil); err != nil {
		t.Fatal(err)
	}
	return job
}

func seedPolicy(t testing.TB, h *testControlHarness, dispatch domain.DispatchMode, dedupe domain.DedupePolicy) domain.PlatformPolicy {
	t.Helper()
	id, err := h.ids.NewEntityID(domain.KindPlatformPolicy)
	if err != nil {
		t.Fatal(err)
	}
	now := h.clock.Now().UTC()
	pol := domain.PlatformPolicy{
		Envelope: domain.Envelope{
			ID:            id,
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		HeartbeatIntervalMs:   5000,
		AcceptTTLMs:           20000,
		RunningLeaseTTLMs:     45000,
		ReaperIntervalMs:      5000,
		FailoverBudgetMs:      15000,
		SelfFenceMarginMs:     5000,
		OfflineLogBufferBytes: 1048576,
		NodeJWTMaxTTLSec:      600,
		RunnerImageMaxAgeDays: 63,
		Limits: []domain.Limit{
			{Name: "burst_body", Value: 104857600, Unit: "bytes"},
		},
		ControlEndpoints: []string{"https://exec-control.chefgroep.online"},
		DispatchMode:     dispatch,
		DedupePolicy:     dedupe,
	}
	raw, err := json.Marshal(pol)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.store.Create(context.Background(), domain.KindPlatformPolicy, raw); err != nil {
		t.Fatal(err)
	}
	return pol
}

func ptrStr(s string) *string { return &s }

func approvalDecisionOptions(rev string) MutateOptions {
	return MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(rev)},
		Reviewer:     "reviewer-1",
		Scopes:       []string{"control:approve"},
	}
}

var _ = errors.Is
