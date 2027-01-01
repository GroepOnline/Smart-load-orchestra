package control

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func newTestClock() *testClock {
	return &testClock{now: time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)}
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type schemaValidator struct {
	byKind map[domain.EntityKind]*jsonschema.Schema
}

func newTestSchemaValidator(t testing.TB) *schemaValidator {
	t.Helper()
	paths, err := filepath.Glob("../../schemas/*.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) != len(domain.EntityKinds()) {
		t.Fatalf("expected %d schemas, found %d", len(domain.EntityKinds()), len(paths))
	}
	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft2020)
	compiler.AssertFormat()
	v := &schemaValidator{byKind: make(map[domain.EntityKind]*jsonschema.Schema, len(paths))}
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		var meta struct {
			ID string `json:"$id"`
		}
		if err := json.Unmarshal(raw, &meta); err != nil {
			t.Fatal(err)
		}
		doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		if err := compiler.AddResource(meta.ID, doc); err != nil {
			t.Fatal(err)
		}
		stem := strings.TrimSuffix(filepath.Base(p), ".schema.json")
		compiled, err := compiler.Compile(meta.ID)
		if err != nil {
			t.Fatal(err)
		}
		v.byKind[domain.EntityKind(stem)] = compiled
	}
	return v
}

func (v *schemaValidator) Validate(_ context.Context, kind domain.EntityKind, payload json.RawMessage) error {
	s, ok := v.byKind[kind]
	if !ok {
		return fmt.Errorf("%w: %q", domain.ErrUnknownEntityKind, kind)
	}
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(payload))
	if err != nil {
		return err
	}
	return s.Validate(doc)
}

type memEntry struct {
	rev       int64
	payload   json.RawMessage
	lifecycle string
}

type memIdemEntry struct {
	state      string
	reqHash    string
	resourceID string
	poolID     string
	status     int
	etag       string
	body       []byte
	exp        time.Time
}

type memLeaseEntry struct {
	holder    string
	fence     int64
	lastFence int64
	exp       time.Time
	state     string
}

type memPullRequestAdmissionBarrier struct {
	holder    string
	expiresAt time.Time
}

type memPullRequestCancellationReport struct {
	payload   json.RawMessage
	expiresAt time.Time
}

type memPoolOffer struct {
	jobID                  string
	systemID               string
	fenceToken             int64
	leaseExpiresAtMs       int64
	acceptLeaseExpiresAtMs int64
}

type memBudgetReservation struct {
	est         int64
	expiresAtMs int64
}

type memBudgetAccount struct {
	limit        int64
	spent        int64
	reserved     int64
	reservations map[string]memBudgetReservation
	settled      map[string]int64
}

type memStore struct {
	mu           sync.Mutex
	clock        domain.Clock
	writes       int
	entities     map[domain.EntityKind]map[string]memEntry
	ruleOrder    *memEntry
	ruleVersions map[string]map[int64]json.RawMessage
	schemas      map[domain.EntityKind]memEntry
	proposals    map[string]struct {
		prop domain.SyncProposal
		rev  int64
	}
	configRev                    int64
	configRevToken               string
	poolSys                      map[string]string
	poolSysRev                   map[string]int64
	sysDrainingIdx               map[string]int64
	scheduleDueIdx               map[string]int64
	scheduleWaitJobBySched       map[string]string
	scheduleWaitByJob            map[string]map[string]struct{}
	poolSysEntity                map[string]domain.System
	poolReserved                 map[string]int64
	poolTelemetry                map[string]redisstore.PoolSystemTelemetry
	poolBurstStarts              map[string]map[string]int64
	poolLastAssign               map[string]string
	beforeOfferAttempt           func(in redisstore.OfferAttemptInput)
	poolSeq                      map[string]int64
	poolOffers                   map[string]memPoolOffer
	poolActions                  map[string]int64
	poolCancelPending            map[string]bool
	poolCancelActive             map[string]bool
	poolJobMeta                  map[string]bool
	jobDepsWaiting               map[string]struct{}
	jobDepsDownstream            map[string]map[string]struct{}
	jobDepsLineage               map[string]map[string]struct{}
	jobDepsDirty                 map[string]struct{}
	jobRetryIdx                  map[string]int64
	jobMatrixGroups              map[string]redisstore.JobMatrixGroupState
	jobMatrixActive              map[string]struct{}
	beforeBatchAdmission         func(tenantID string, entries []redisstore.JobBatchAdmissionEntry) error
	budLimits                    map[string]int64
	budLimitRev                  map[string]int64
	budAccounts                  map[string]*memBudgetAccount
	leases                       map[string]memLeaseEntry
	outbox                       []domain.Event
	idem                         map[string]memIdemEntry
	jobAdm                       map[string]map[string]int64
	pruneDedupeErr               error
	jobConcurrency               map[string]redisstore.JobConcurrencyState
	jobConcQueued                map[string]struct{}
	jobPRIdx                     map[string]map[string]struct{}
	jobDedupeIdx                 map[string]map[string]struct{}
	jobFilterIdx                 map[string]map[string]struct{}
	regStatusIdx                 map[domain.RegistrationStatus]map[string]struct{}
	regStatusBackfilled          bool
	regStatusBackfillCursor      string
	approvalActiveIdx            map[string]map[string]struct{}
	approvalConsumedIdx          map[string]string
	approvalBackfilled           bool
	approvalStatusIdx            map[domain.ApprovalStatus]map[string]struct{}
	approvalStatusBackfilled     bool
	approvalStatusBackfillCursor string
	sysPoolIdx                   map[string]map[string]struct{}
	rulePoolIdx                  map[string]map[string]struct{}
	quotaTenantIdx               map[string]map[string]struct{}
	eventTriggerEnabledIdx       map[string]map[string]struct{}
	eventTriggerIndexBackfilled  bool
	prBarriers                   map[string]memPullRequestAdmissionBarrier
	prReports                    map[string]memPullRequestCancellationReport
	// jobConcurrencyActivated mirrors the durable cutover marker; the
	// constructor enables it so existing dispatch tests keep exercising the
	// activated path, and the cutover tests turn it off explicitly.
	jobConcurrencyActivated bool
	lifecycles              map[string]int64
	journals                map[domain.EntityKind]map[string]json.RawMessage
	journalPend             map[domain.EntityKind]map[string]bool
	journalExpiry           map[domain.EntityKind]map[string]time.Time
	ilbState                *memEntry
	ilbCounters             map[string]map[string]int64
	ilbPubSubSubs           map[int]chan string
	ilbPubSubNextID         int
	ilbPubSubDisabled       bool
	ilbPubSubDropped        int
	ilbLoadStateErr         error
	ilbLoadCountersErr      error
}

func newMemStore(clock domain.Clock) *memStore {
	return &memStore{
		clock:        clock,
		entities:     make(map[domain.EntityKind]map[string]memEntry),
		ruleVersions: make(map[string]map[int64]json.RawMessage),
		schemas:      make(map[domain.EntityKind]memEntry),
		proposals: make(map[string]struct {
			prop domain.SyncProposal
			rev  int64
		}),
		poolSys:                     make(map[string]string),
		poolSysRev:                  make(map[string]int64),
		poolSysEntity:               make(map[string]domain.System),
		poolReserved:                make(map[string]int64),
		poolSeq:                     make(map[string]int64),
		poolOffers:                  make(map[string]memPoolOffer),
		poolActions:                 make(map[string]int64),
		poolCancelPending:           make(map[string]bool),
		poolCancelActive:            make(map[string]bool),
		poolJobMeta:                 make(map[string]bool),
		budLimits:                   make(map[string]int64),
		budLimitRev:                 make(map[string]int64),
		budAccounts:                 make(map[string]*memBudgetAccount),
		leases:                      make(map[string]memLeaseEntry),
		idem:                        make(map[string]memIdemEntry),
		jobAdm:                      make(map[string]map[string]int64),
		jobConcurrency:              make(map[string]redisstore.JobConcurrencyState),
		jobConcQueued:               make(map[string]struct{}),
		jobPRIdx:                    make(map[string]map[string]struct{}),
		jobDedupeIdx:                make(map[string]map[string]struct{}),
		jobFilterIdx:                make(map[string]map[string]struct{}),
		regStatusIdx:                make(map[domain.RegistrationStatus]map[string]struct{}),
		approvalActiveIdx:           make(map[string]map[string]struct{}),
		approvalConsumedIdx:         make(map[string]string),
		approvalStatusIdx:           make(map[domain.ApprovalStatus]map[string]struct{}),
		sysPoolIdx:                  make(map[string]map[string]struct{}),
		rulePoolIdx:                 make(map[string]map[string]struct{}),
		quotaTenantIdx:              make(map[string]map[string]struct{}),
		eventTriggerEnabledIdx:      make(map[string]map[string]struct{}),
		eventTriggerIndexBackfilled: true,
		prBarriers:                  make(map[string]memPullRequestAdmissionBarrier),
		prReports:                   make(map[string]memPullRequestCancellationReport),
		jobConcurrencyActivated:     true,
		lifecycles:                  make(map[string]int64),
		journals:                    make(map[domain.EntityKind]map[string]json.RawMessage),
		journalPend:                 make(map[domain.EntityKind]map[string]bool),
		journalExpiry:               make(map[domain.EntityKind]map[string]time.Time),
	}
}

func (m *memStore) Load(_ context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	if id == "" {
		return nil, 0, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	ent, ok := m.entities[kind][id]
	if !ok {
		return nil, 0, redisstore.ErrNotFound
	}
	return ent.payload, ent.rev, nil
}

func memLifecycleKey(kind domain.EntityKind, id string) string {
	return string(kind) + ":" + id
}

func (m *memStore) LoadWithLifecycle(_ context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, string, error) {
	if id == "" {
		return nil, 0, "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	ent, ok := m.entities[kind][id]
	if !ok {
		return nil, 0, "", redisstore.ErrNotFound
	}
	return ent.payload, ent.rev, ent.lifecycle, nil
}

func (m *memStore) LoadLifecycle(_ context.Context, kind domain.EntityKind, id string) (string, error) {
	if id == "" {
		return "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	generation := m.lifecycles[memLifecycleKey(kind, id)]
	if generation == 0 {
		return "", redisstore.ErrNotFound
	}
	return strconv.FormatInt(generation, 10), nil
}

func (m *memStore) nextLifecycleLocked(kind domain.EntityKind, id string) string {
	key := memLifecycleKey(kind, id)
	m.lifecycles[key]++
	return strconv.FormatInt(m.lifecycles[key], 10)
}

func (m *memStore) Create(_ context.Context, kind domain.EntityKind, payload json.RawMessage) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var env struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(payload, &env); err != nil || env.ID == "" {
		return redisstore.ErrBadInput
	}
	if m.entities[kind] == nil {
		m.entities[kind] = make(map[string]memEntry)
	}
	if _, exists := m.entities[kind][env.ID]; exists {
		return redisstore.ErrAlreadyExists
	}
	m.entities[kind][env.ID] = memEntry{rev: 1, payload: append(json.RawMessage(nil), payload...), lifecycle: m.nextLifecycleLocked(kind, env.ID)}
	switch kind {
	case domain.KindApproval:
		m.syncApprovalIndexesLocked(env.ID, nil, payload)
	case domain.KindEventTrigger:
		m.syncEventTriggerIndexesLocked(env.ID, nil, payload)
	}
	m.writes++
	return nil
}

func (m *memStore) Save(_ context.Context, kind domain.EntityKind, payload json.RawMessage, ifMatch int64) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ifMatch < 1 {
		return 0, redisstore.ErrPreconditionRequired
	}
	var env struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(payload, &env); err != nil || env.ID == "" {
		return 0, redisstore.ErrBadInput
	}
	ent, ok := m.entities[kind][env.ID]
	if !ok {
		return 0, redisstore.ErrNotFound
	}
	if ent.rev != ifMatch {
		return 0, redisstore.ErrRevisionMismatch
	}
	next := ifMatch + 1
	m.entities[kind][env.ID] = memEntry{rev: next, payload: append(json.RawMessage(nil), payload...), lifecycle: ent.lifecycle}
	switch kind {
	case domain.KindApproval:
		m.syncApprovalIndexesLocked(env.ID, ent.payload, payload)
	case domain.KindEventTrigger:
		m.syncEventTriggerIndexesLocked(env.ID, ent.payload, payload)
	}
	m.writes++
	return next, nil
}

func (m *memStore) Remove(_ context.Context, kind domain.EntityKind, id string, ifMatch int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ifMatch < 1 {
		return redisstore.ErrPreconditionRequired
	}
	ent, ok := m.entities[kind][id]
	if !ok {
		return redisstore.ErrNotFound
	}
	if ent.rev != ifMatch {
		return redisstore.ErrRevisionMismatch
	}
	delete(m.entities[kind], id)
	switch kind {
	case domain.KindApproval:
		m.syncApprovalIndexesLocked(id, ent.payload, nil)
	case domain.KindEventTrigger:
		m.syncEventTriggerIndexesLocked(id, ent.payload, nil)
	}
	m.writes++
	return nil
}

func (m *memStore) journalExpiryLocked(kind domain.EntityKind) map[string]time.Time {
	if m.journalExpiry[kind] == nil {
		m.journalExpiry[kind] = make(map[string]time.Time)
	}
	return m.journalExpiry[kind]
}

func (m *memStore) journalBucketLocked(kind domain.EntityKind) map[string]json.RawMessage {
	bucket := m.journals[kind]
	if bucket == nil {
		bucket = make(map[string]json.RawMessage)
		m.journals[kind] = bucket
	}
	pending := m.journalPend[kind]
	if pending == nil {
		pending = make(map[string]bool)
		m.journalPend[kind] = pending
	}
	return bucket
}

func (m *memStore) SaveWithJournal(_ context.Context, kind domain.EntityKind, payload json.RawMessage, ifMatch int64, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ifMatch < 1 {
		return 0, redisstore.ErrPreconditionRequired
	}
	if mutationID == "" || len(journal) == 0 || journalTTL < time.Millisecond {
		return 0, redisstore.ErrBadInput
	}
	var env struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(payload, &env); err != nil || env.ID == "" {
		return 0, redisstore.ErrBadInput
	}
	ent, ok := m.entities[kind][env.ID]
	if !ok {
		return 0, redisstore.ErrNotFound
	}
	if ent.rev != ifMatch {
		return 0, redisstore.ErrRevisionMismatch
	}
	if lifecycle != "" && ent.lifecycle != lifecycle {
		return 0, redisstore.ErrRevisionMismatch
	}
	next := ifMatch + 1
	m.entities[kind][env.ID] = memEntry{rev: next, payload: append(json.RawMessage(nil), payload...), lifecycle: ent.lifecycle}
	switch kind {
	case domain.KindApproval:
		m.syncApprovalIndexesLocked(env.ID, ent.payload, payload)
	case domain.KindEventTrigger:
		m.syncEventTriggerIndexesLocked(env.ID, ent.payload, payload)
	}
	m.journalBucketLocked(kind)[mutationID] = append(json.RawMessage(nil), journal...)
	m.journalPend[kind][mutationID] = true
	m.journalExpiryLocked(kind)[mutationID] = m.clock.Now().Add(journalTTL)
	m.writes++
	return next, nil
}

func (m *memStore) RemoveWithJournal(_ context.Context, kind domain.EntityKind, id string, ifMatch int64, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ifMatch < 1 {
		return redisstore.ErrPreconditionRequired
	}
	if mutationID == "" || len(journal) == 0 || journalTTL < time.Millisecond {
		return redisstore.ErrBadInput
	}
	ent, ok := m.entities[kind][id]
	if !ok {
		return redisstore.ErrNotFound
	}
	if ent.rev != ifMatch {
		return redisstore.ErrRevisionMismatch
	}
	if lifecycle != "" && ent.lifecycle != lifecycle {
		return redisstore.ErrRevisionMismatch
	}
	delete(m.entities[kind], id)
	switch kind {
	case domain.KindApproval:
		m.syncApprovalIndexesLocked(id, ent.payload, nil)
	case domain.KindEventTrigger:
		m.syncEventTriggerIndexesLocked(id, ent.payload, nil)
	}
	m.journalBucketLocked(kind)[mutationID] = append(json.RawMessage(nil), journal...)
	m.journalPend[kind][mutationID] = true
	m.journalExpiryLocked(kind)[mutationID] = m.clock.Now().Add(journalTTL)
	m.writes++
	return nil
}

func (m *memStore) LoadEntityJournal(_ context.Context, kind domain.EntityKind, mutationID string) (json.RawMessage, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	raw, ok := m.journals[kind][mutationID]
	if !ok {
		return nil, redisstore.ErrNotFound
	}
	return append(json.RawMessage(nil), raw...), nil
}

func (m *memStore) EntityJournalPending(_ context.Context, kind domain.EntityKind, mutationID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if mutationID == "" {
		return false, redisstore.ErrBadInput
	}
	return m.journalPend[kind][mutationID], nil
}

func (m *memStore) PendingEntityJournals(_ context.Context, kind domain.EntityKind, limit int) ([]redisstore.EntityJournalEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if limit < 1 {
		return nil, redisstore.ErrBadInput
	}
	ids := make([]string, 0, len(m.journalPend[kind]))
	for id, pending := range m.journalPend[kind] {
		if pending {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	out := make([]redisstore.EntityJournalEntry, 0, min(limit, len(ids)))
	for i, id := range ids {
		if i == limit {
			break
		}
		out = append(out, redisstore.EntityJournalEntry{MutationID: id, Payload: append(json.RawMessage(nil), m.journals[kind][id]...)})
	}
	return out, nil
}

func (m *memStore) QuarantineEntityJournal(_ context.Context, kind domain.EntityKind, mutationID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if mutationID == "" {
		return redisstore.ErrBadInput
	}
	if _, ok := m.journals[kind][mutationID]; !ok {
		return nil
	}
	m.journalPend[kind][mutationID] = false
	m.writes++
	return nil
}

func (m *memStore) CompleteEntityJournal(_ context.Context, kind domain.EntityKind, mutationID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if mutationID == "" {
		return redisstore.ErrBadInput
	}
	if _, ok := m.journals[kind][mutationID]; !ok {
		return nil
	}
	m.journalPend[kind][mutationID] = false
	m.writes++
	return nil
}

// ReapEntityJournals mirrors entity_journal_reap.lua: completed journals are
// removed once their TTL has elapsed, pending ones are kept, so a test that
// depends on either rule cannot pass against a no-op fake.
func (m *memStore) ReapEntityJournals(_ context.Context, kind domain.EntityKind, limit int) (int64, error) {
	if limit < 1 {
		return 0, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.clock.Now()
	var reaped int64
	for id, expiry := range m.journalExpiry[kind] {
		if reaped >= int64(limit) {
			break
		}
		if expiry.After(now) || m.journalPend[kind][id] {
			continue
		}
		delete(m.journals[kind], id)
		delete(m.journalPend[kind], id)
		delete(m.journalExpiry[kind], id)
		reaped++
	}
	return reaped, nil
}

func (m *memStore) jobAdmissionCounts(tenantID string) map[string]int64 {
	counts := m.jobAdm[tenantID]
	if counts == nil {
		counts = make(map[string]int64)
		m.jobAdm[tenantID] = counts
	}
	return counts
}

func (m *memStore) moveJobAdmissionLocked(tenantID, oldClass, newClass string) {
	counts := m.jobAdmissionCounts(tenantID)
	if oldClass != "none" && oldClass != newClass && counts[oldClass] > 0 {
		counts[oldClass]--
	}
	if newClass != "none" && oldClass != newClass {
		counts[newClass]++
	}
}

func memJobConcurrencyKey(job domain.Job) (string, bool) {
	if job.Impact == nil || job.Impact.SourceEvent == nil || job.Impact.SourceEvent.Concurrency == nil {
		return "", false
	}
	return strconv.FormatInt(job.Impact.RepositoryID, 10) + "\x00" + strings.ToLower(job.Impact.SourceEvent.Concurrency.Group), true
}

func decodeMemJobPayload(raw json.RawMessage) (domain.Job, error) {
	var job domain.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		return domain.Job{}, err
	}
	return job, nil
}

func copyJobConcurrencyState(state redisstore.JobConcurrencyState) redisstore.JobConcurrencyState {
	state.Pending = append([]redisstore.JobConcurrencyPendingEntry{}, state.Pending...)
	return state
}

func removeMemPendingJob(pending []redisstore.JobConcurrencyPendingEntry, id string) []redisstore.JobConcurrencyPendingEntry {
	for i, entry := range pending {
		if entry.ID == id {
			return append(pending[:i], pending[i+1:]...)
		}
	}
	return pending
}

func insertMemPendingJob(pending []redisstore.JobConcurrencyPendingEntry, entry redisstore.JobConcurrencyPendingEntry) []redisstore.JobConcurrencyPendingEntry {
	return append(pending, entry)
}

func memPendingHas(pending []redisstore.JobConcurrencyPendingEntry, id string) bool {
	for _, entry := range pending {
		if entry.ID == id {
			return true
		}
	}
	return false
}

func memJobPRIndexKey(job domain.Job) (string, bool) {
	if job.Impact == nil || job.Impact.SourceEvent == nil || job.Impact.SourceEvent.EventType != "pull_request" {
		return "", false
	}
	if job.Impact.RepositoryID < 1 || job.Impact.SourceEvent.PullNumber < 1 {
		return "", false
	}
	key, err := redisstore.JobPullRequestIndexKey(job.Impact.RepositoryID, int64(job.Impact.SourceEvent.PullNumber))
	if err != nil {
		return "", false
	}
	return key, true
}

func memJobDedupeIndexKey(job domain.Job) (string, bool) {
	if job.TenantID == "" {
		return "", false
	}
	if job.Impact != nil {
		digest := job.ImpactIdentitySHA256()
		if digest == "" {
			return "", false
		}
		key, err := redisstore.JobDedupeImpactIndexKey(job.TenantID, digest)
		if err != nil {
			return "", false
		}
		return key, true
	}
	key, err := redisstore.JobDedupeIdempotencyIndexKey(job.TenantID, job.IdempotencyKey)
	if err != nil {
		return "", false
	}
	return key, true
}

func memJobConcQueuedMember(job domain.Job) (string, bool) {
	if job.Impact == nil || job.Impact.RepositoryID < 1 || job.Impact.SourceEvent == nil || job.Impact.SourceEvent.Concurrency == nil {
		return "", false
	}
	member, err := redisstore.JobConcurrencyQueuedMember(job.Impact.RepositoryID, job.Impact.SourceEvent.Concurrency.Group)
	if err != nil {
		return "", false
	}
	return member, true
}
