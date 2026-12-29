package control

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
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
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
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
	jobDepsDirty                 map[string]struct{}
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
		poolSys:                 make(map[string]string),
		poolSysRev:              make(map[string]int64),
		poolSysEntity:           make(map[string]domain.System),
		poolReserved:            make(map[string]int64),
		poolSeq:                 make(map[string]int64),
		poolOffers:              make(map[string]memPoolOffer),
		poolActions:             make(map[string]int64),
		poolCancelPending:       make(map[string]bool),
		poolCancelActive:        make(map[string]bool),
		poolJobMeta:             make(map[string]bool),
		budLimits:               make(map[string]int64),
		budLimitRev:             make(map[string]int64),
		budAccounts:             make(map[string]*memBudgetAccount),
		leases:                  make(map[string]memLeaseEntry),
		idem:                    make(map[string]memIdemEntry),
		jobAdm:                  make(map[string]map[string]int64),
		jobConcurrency:          make(map[string]redisstore.JobConcurrencyState),
		jobConcQueued:           make(map[string]struct{}),
		jobPRIdx:                make(map[string]map[string]struct{}),
		jobDedupeIdx:            make(map[string]map[string]struct{}),
		jobFilterIdx:            make(map[string]map[string]struct{}),
		regStatusIdx:            make(map[domain.RegistrationStatus]map[string]struct{}),
		approvalActiveIdx:       make(map[string]map[string]struct{}),
		approvalConsumedIdx:     make(map[string]string),
		approvalStatusIdx:       make(map[domain.ApprovalStatus]map[string]struct{}),
		sysPoolIdx:              make(map[string]map[string]struct{}),
		rulePoolIdx:             make(map[string]map[string]struct{}),
		quotaTenantIdx:          make(map[string]map[string]struct{}),
		prBarriers:              make(map[string]memPullRequestAdmissionBarrier),
		prReports:               make(map[string]memPullRequestCancellationReport),
		jobConcurrencyActivated: true,
		lifecycles:              make(map[string]int64),
		journals:                make(map[domain.EntityKind]map[string]json.RawMessage),
		journalPend:             make(map[domain.EntityKind]map[string]bool),
		journalExpiry:           make(map[domain.EntityKind]map[string]time.Time),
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
	if kind == domain.KindApproval {
		m.syncApprovalIndexesLocked(env.ID, nil, payload)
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
	if kind == domain.KindApproval {
		m.syncApprovalIndexesLocked(env.ID, ent.payload, payload)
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
	if kind == domain.KindApproval {
		m.syncApprovalIndexesLocked(id, ent.payload, nil)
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
	if kind == domain.KindApproval {
		m.syncApprovalIndexesLocked(env.ID, ent.payload, payload)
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
	if kind == domain.KindApproval {
		m.syncApprovalIndexesLocked(id, ent.payload, nil)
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

func (m *memStore) addSetMemberLocked(buckets map[string]map[string]struct{}, key, id string) {
	if key == "" || id == "" {
		return
	}
	bucket := buckets[key]
	if bucket == nil {
		bucket = make(map[string]struct{})
		buckets[key] = bucket
	}
	bucket[id] = struct{}{}
}

func (m *memStore) removeSetMemberLocked(buckets map[string]map[string]struct{}, key, id string) {
	if key == "" || id == "" {
		return
	}
	bucket := buckets[key]
	if bucket == nil {
		return
	}
	delete(bucket, id)
	if len(bucket) == 0 {
		delete(buckets, key)
	}
}

func (m *memStore) removeJobSecondaryIndexesLocked(job domain.Job) {
	if prKey, ok := memJobPRIndexKey(job); ok {
		m.removeSetMemberLocked(m.jobPRIdx, prKey, job.ID)
	}
	if dedupeKey, ok := memJobDedupeIndexKey(job); ok {
		m.removeSetMemberLocked(m.jobDedupeIdx, dedupeKey, job.ID)
	}
}

func memJobFilterKeys(job domain.Job) []string {
	keys := make([]string, 0, 4)
	if job.State != "" {
		if k, err := redisstore.JobStateIndexKey(job.State); err == nil {
			keys = append(keys, k)
		}
	}
	if job.TenantID != "" {
		if k, err := redisstore.JobTenantIndexKey(job.TenantID); err == nil {
			keys = append(keys, k)
		}
	}
	if job.Impact != nil && job.Impact.RepositoryID >= 1 {
		if k, err := redisstore.JobRepositoryIndexKey(job.Impact.RepositoryID); err == nil {
			keys = append(keys, k)
		}
	}
	if job.PoolID != "" {
		if k, err := redisstore.JobPoolIndexKey(job.PoolID); err == nil {
			keys = append(keys, k)
		}
	}
	return keys
}

func (m *memStore) addJobFilterIndexesLocked(job domain.Job) {
	for _, key := range memJobFilterKeys(job) {
		m.addSetMemberLocked(m.jobFilterIdx, key, job.ID)
	}
}

func (m *memStore) removeJobFilterIndexesLocked(job domain.Job) {
	for _, key := range memJobFilterKeys(job) {
		m.removeSetMemberLocked(m.jobFilterIdx, key, job.ID)
	}
}

func memJobFilterIndexKey(idx redisstore.JobFilterIndex) (string, error) {
	switch idx.Kind {
	case redisstore.JobFilterState:
		return redisstore.JobStateIndexKey(idx.State)
	case redisstore.JobFilterTenant:
		return redisstore.JobTenantIndexKey(idx.TenantID)
	case redisstore.JobFilterRepository:
		return redisstore.JobRepositoryIndexKey(idx.RepositoryID)
	case redisstore.JobFilterPool:
		return redisstore.JobPoolIndexKey(idx.PoolID)
	default:
		return "", redisstore.ErrBadInput
	}
}

func (m *memStore) syncJobConcQueuedAfterReleaseLocked(job domain.Job) {
	member, ok := memJobConcQueuedMember(job)
	if !ok {
		return
	}
	key, ok := memJobConcurrencyKey(job)
	if !ok {
		return
	}
	state := m.jobConcurrency[key]
	if state.Holder == "" && len(state.Pending) == 0 {
		delete(m.jobConcQueued, member)
		return
	}
	m.jobConcQueued[member] = struct{}{}
}

func (m *memStore) releaseJobConcurrencyKeyLocked(key, id string) {
	state := copyJobConcurrencyState(m.jobConcurrency[key])
	state.Pending = removeMemPendingJob(state.Pending, id)
	if state.Holder == id {
		if len(state.Pending) > 0 {
			state.Holder = state.Pending[0].ID
			state.Pending = state.Pending[1:]
		} else {
			state.Holder = ""
		}
	}
	m.jobConcurrency[key] = state
}

func (m *memStore) releaseJobConcurrencyJobLocked(job domain.Job) {
	if key, ok := memJobConcurrencyKey(job); ok {
		m.releaseJobConcurrencyKeyLocked(key, job.ID)
		m.syncJobConcQueuedAfterReleaseLocked(job)
		return
	}
	for key := range m.jobConcurrency {
		m.releaseJobConcurrencyKeyLocked(key, job.ID)
	}
}

func (m *memStore) LoadJobConcurrencyState(_ context.Context, repositoryID int64, group string) (redisstore.JobConcurrencyState, error) {
	if repositoryID < 1 || repositoryID > 9007199254740991 {
		return redisstore.JobConcurrencyState{}, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return copyJobConcurrencyState(m.jobConcurrency[strconv.FormatInt(repositoryID, 10)+"\x00"+strings.ToLower(group)]), nil
}

func (m *memStore) PromoteJobConcurrency(_ context.Context, repositoryID int64, group string) (string, error) {
	if repositoryID < 1 || repositoryID > 9007199254740991 {
		return "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := strconv.FormatInt(repositoryID, 10) + "\x00" + strings.ToLower(group)
	state := copyJobConcurrencyState(m.jobConcurrency[key])
	member, _ := redisstore.JobConcurrencyQueuedMember(repositoryID, group)
	if state.Holder != "" || len(state.Pending) == 0 {
		if state.Holder == "" && len(state.Pending) == 0 && member != "" {
			delete(m.jobConcQueued, member)
		}
		return "", nil
	}
	promoted := state.Pending[0].ID
	state.Holder = promoted
	state.Pending = state.Pending[1:]
	m.jobConcurrency[key] = state
	if member != "" {
		m.jobConcQueued[member] = struct{}{}
	}
	return promoted, nil
}

func (m *memStore) ReleaseStaleJobConcurrencyHolder(_ context.Context, repositoryID int64, group, expectedHolderID string) (string, error) {
	if repositoryID < 1 || repositoryID > 9007199254740991 || expectedHolderID == "" {
		return "", redisstore.ErrBadInput
	}
	member, err := redisstore.JobConcurrencyQueuedMember(repositoryID, group)
	if err != nil {
		return "", err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := strconv.FormatInt(repositoryID, 10) + "\x00" + strings.ToLower(group)
	state := copyJobConcurrencyState(m.jobConcurrency[key])
	if state.Holder != "" && state.Holder != expectedHolderID {
		return "", nil
	}
	if len(state.Pending) == 0 {
		delete(m.jobConcurrency, key)
		delete(m.jobConcQueued, member)
		return "", nil
	}
	promoted := state.Pending[0].ID
	state.Holder = promoted
	state.Pending = state.Pending[1:]
	m.jobConcurrency[key] = state
	m.jobConcQueued[member] = struct{}{}
	return promoted, nil
}

func scanMemStringSet(set map[string]struct{}, cursor string, limit int) ([]string, string, error) {
	if limit < 1 {
		return nil, "", redisstore.ErrBadInput
	}
	if strings.ContainsAny(cursor, "{}") {
		return nil, "", redisstore.ErrBadInput
	}
	members := make([]string, 0, len(set))
	for item := range set {
		if cursor == "" || item > cursor {
			members = append(members, item)
		}
	}
	slices.Sort(members)
	out := make([]string, 0, min(limit, len(members)))
	var next string
	for i, item := range members {
		if i == limit {
			next = members[i-1]
			break
		}
		out = append(out, item)
	}
	return out, next, nil
}

func (m *memStore) ScanQueuedJobConcurrencyGroups(_ context.Context, cursor string, limit int) ([]redisstore.JobConcurrencyGroupRef, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	members, next, err := scanMemStringSet(m.jobConcQueued, cursor, limit)
	if err != nil {
		return nil, "", err
	}
	refs := make([]redisstore.JobConcurrencyGroupRef, 0, len(members))
	for _, member := range members {
		repoID, group, err := redisstore.ParseJobConcurrencyQueuedMember(member)
		if err != nil {
			continue
		}
		refs = append(refs, redisstore.JobConcurrencyGroupRef{RepositoryID: repoID, Group: group})
	}
	return refs, next, nil
}

func (m *memStore) PruneQueuedJobConcurrencyGroup(ctx context.Context, repositoryID int64, group string) error {
	return m.PruneIdleJobConcurrencyGroup(ctx, repositoryID, group, "")
}

func (m *memStore) PruneIdleJobConcurrencyGroup(_ context.Context, repositoryID int64, group, activeHolderID string) error {
	member, err := redisstore.JobConcurrencyQueuedMember(repositoryID, group)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := strconv.FormatInt(repositoryID, 10) + "\x00" + strings.ToLower(group)
	state := m.jobConcurrency[key]
	if len(state.Pending) > 0 {
		return nil
	}
	if state.Holder == "" || (activeHolderID != "" && state.Holder == activeHolderID) {
		delete(m.jobConcQueued, member)
	}
	return nil
}

func (m *memStore) ListPullRequestJobIDs(_ context.Context, repositoryID, pullNumber int64, cursor string, limit int) ([]string, string, error) {
	key, err := redisstore.JobPullRequestIndexKey(repositoryID, pullNumber)
	if err != nil {
		return nil, "", err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return scanMemStringSet(m.jobPRIdx[key], cursor, limit)
}

func (m *memStore) PrunePullRequestJobIDs(_ context.Context, repositoryID, pullNumber int64, jobIDs ...string) error {
	key, err := redisstore.JobPullRequestIndexKey(repositoryID, pullNumber)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range jobIDs {
		m.removeSetMemberLocked(m.jobPRIdx, key, id)
	}
	return nil
}

func memDedupeIndexKeyForQuery(tenantID, impactIdentitySHA256, idempotencyKey string, isImpact bool) (string, error) {
	if isImpact {
		return redisstore.JobDedupeImpactIndexKey(tenantID, impactIdentitySHA256)
	}
	return redisstore.JobDedupeIdempotencyIndexKey(tenantID, idempotencyKey)
}

func (m *memStore) ListJobDedupeIDs(_ context.Context, tenantID, impactIdentitySHA256, idempotencyKey string, isImpact bool, cursor string, limit int) ([]string, string, error) {
	key, err := memDedupeIndexKeyForQuery(tenantID, impactIdentitySHA256, idempotencyKey, isImpact)
	if err != nil {
		return nil, "", err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return scanMemStringSet(m.jobDedupeIdx[key], cursor, limit)
}

func (m *memStore) PruneJobDedupeIDs(_ context.Context, tenantID, impactIdentitySHA256, idempotencyKey string, isImpact bool, jobIDs ...string) error {
	key, err := memDedupeIndexKeyForQuery(tenantID, impactIdentitySHA256, idempotencyKey, isImpact)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.pruneDedupeErr != nil {
		return m.pruneDedupeErr
	}
	for _, id := range jobIDs {
		m.removeSetMemberLocked(m.jobDedupeIdx, key, id)
	}
	return nil
}

func (m *memStore) ListJobFilterIDs(_ context.Context, idx redisstore.JobFilterIndex, cursor string, limit int) ([]string, string, error) {
	key, err := memJobFilterIndexKey(idx)
	if err != nil {
		return nil, "", err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return scanMemStringSet(m.jobFilterIdx[key], cursor, limit)
}

func (m *memStore) JobFilterIndexCardinalities(_ context.Context, indexes []redisstore.JobFilterIndex) ([]int64, error) {
	if len(indexes) == 0 {
		return nil, nil
	}
	keys := make([]string, len(indexes))
	for i, idx := range indexes {
		key, err := memJobFilterIndexKey(idx)
		if err != nil {
			return nil, err
		}
		keys[i] = key
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	counts := make([]int64, len(keys))
	for i, key := range keys {
		counts[i] = int64(len(m.jobFilterIdx[key]))
	}
	return counts, nil
}

func (m *memStore) LoadJobsBatch(_ context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	return m.loadEntitiesBatch(domain.KindJob, ids)
}

func (m *memStore) loadEntitiesBatch(kind domain.EntityKind, ids []string) ([]redisstore.LoadedEntity, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	for _, id := range ids {
		if _, err := redisstore.EntitySlotKey(kind, id); err != nil {
			return nil, err
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	bucket := m.entities[kind]
	out := make([]redisstore.LoadedEntity, len(ids))
	for i, id := range ids {
		entry, ok := bucket[id]
		if !ok {
			out[i] = redisstore.LoadedEntity{ID: id, Found: false}
			continue
		}
		payload := make(json.RawMessage, len(entry.payload))
		copy(payload, entry.payload)
		out[i] = redisstore.LoadedEntity{
			ID:       id,
			Payload:  payload,
			Revision: entry.rev,
			Found:    true,
		}
	}
	return out, nil
}

func (m *memStore) PruneJobFilterIDs(_ context.Context, idx redisstore.JobFilterIndex, jobIDs ...string) error {
	key, err := memJobFilterIndexKey(idx)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range jobIDs {
		m.removeSetMemberLocked(m.jobFilterIdx, key, id)
	}
	return nil
}

func (m *memStore) SyncRegistrationStatusIndex(_ context.Context, id string, status domain.RegistrationStatus) error {
	if _, err := redisstore.EntitySlotKey(domain.KindRegistration, id); err != nil {
		return err
	}
	if !status.Valid() {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range []domain.RegistrationStatus{domain.RegistrationPending, domain.RegistrationApproved, domain.RegistrationRejected} {
		if s == status {
			if m.regStatusIdx[s] == nil {
				m.regStatusIdx[s] = make(map[string]struct{})
			}
			m.regStatusIdx[s][id] = struct{}{}
			continue
		}
		if set := m.regStatusIdx[s]; set != nil {
			delete(set, id)
		}
	}
	return nil
}

func (m *memStore) ListRegistrationStatusIDs(_ context.Context, status domain.RegistrationStatus, cursor string, limit int) ([]string, string, error) {
	if !status.Valid() {
		return nil, "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return scanMemStringSet(m.regStatusIdx[status], cursor, limit)
}

func (m *memStore) LoadRegistrationsBatch(_ context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	return m.loadEntitiesBatch(domain.KindRegistration, ids)
}

func (m *memStore) PruneRegistrationStatusIDs(_ context.Context, status domain.RegistrationStatus, registrationIDs ...string) error {
	if !status.Valid() {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if set := m.regStatusIdx[status]; set != nil {
		for _, id := range registrationIDs {
			delete(set, id)
		}
	}
	return nil
}

func (m *memStore) backfillMemDecisionStatusIndexes(kind domain.EntityKind, idx map[domain.DecisionStatus]map[string]struct{}, backfilled *bool, cursor *string, scanLimit int) (scanned, indexed int, already bool, err error) {
	if scanLimit < 1 {
		return 0, 0, false, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if *backfilled {
		return 0, 0, true, nil
	}
	entities := m.entities[kind]
	ids := make([]string, 0, len(entities))
	for id := range entities {
		if *cursor == "" || id > *cursor {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	hasMore := len(ids) > scanLimit
	if hasMore {
		ids = ids[:scanLimit]
	}
	for _, id := range ids {
		entry := entities[id]
		scanned++
		var doc struct {
			Status domain.DecisionStatus `json:"status"`
		}
		if err := json.Unmarshal(entry.payload, &doc); err != nil {
			return scanned, indexed, false, err
		}
		if !doc.Status.Valid() {
			return scanned, indexed, false, redisstore.ErrBadInput
		}
		for _, s := range []domain.DecisionStatus{domain.DecisionPending, domain.DecisionApproved, domain.DecisionRejected} {
			if s == doc.Status {
				if idx[s] == nil {
					idx[s] = make(map[string]struct{})
				}
				idx[s][id] = struct{}{}
				continue
			}
			if set := idx[s]; set != nil {
				delete(set, id)
			}
		}
		indexed++
	}
	if hasMore {
		*cursor = ids[len(ids)-1]
		return scanned, indexed, false, nil
	}
	*cursor = ""
	*backfilled = true
	return scanned, indexed, false, nil
}

func (m *memStore) BackfillRegistrationStatusIndexes(_ context.Context, scanLimit int) (redisstore.RegistrationStatusIndexMigrationReport, error) {
	scanned, indexed, already, err := m.backfillMemDecisionStatusIndexes(domain.KindRegistration, m.regStatusIdx, &m.regStatusBackfilled, &m.regStatusBackfillCursor, scanLimit)
	return redisstore.RegistrationStatusIndexMigrationReport{
		ScannedRegistrations: scanned,
		IndexedRegistrations: indexed,
		AlreadyCompleted:     already,
	}, err
}

func memApprovalActiveKey(action domain.ApprovalAction, resourceID string) string {
	return string(action) + "\x00" + resourceID
}

func (m *memStore) syncApprovalIndexesLocked(id string, oldPayload, newPayload json.RawMessage) {
	if len(oldPayload) > 0 {
		var prev domain.Approval
		if json.Unmarshal(oldPayload, &prev) == nil {
			key := memApprovalActiveKey(prev.Action, prev.ResourceID)
			if set := m.approvalActiveIdx[key]; set != nil {
				delete(set, id)
			}
			if prev.Consumption != nil && prev.Consumption.Token != "" && m.approvalConsumedIdx[prev.Consumption.Token] == id {
				delete(m.approvalConsumedIdx, prev.Consumption.Token)
			}
		}
	}
	if len(newPayload) == 0 {
		return
	}
	var cur domain.Approval
	if json.Unmarshal(newPayload, &cur) != nil {
		return
	}
	if cur.Consumption == nil && (cur.Status == domain.ApprovalPending || cur.Status == domain.ApprovalApproved) {
		key := memApprovalActiveKey(cur.Action, cur.ResourceID)
		if m.approvalActiveIdx[key] == nil {
			m.approvalActiveIdx[key] = make(map[string]struct{})
		}
		m.approvalActiveIdx[key][id] = struct{}{}
	}
	if cur.Consumption != nil && cur.Consumption.Token != "" && cur.Status == domain.ApprovalApproved {
		m.approvalConsumedIdx[cur.Consumption.Token] = id
	}
}

func (m *memStore) LookupConsumedApprovalID(_ context.Context, token string) (string, bool, error) {
	if token == "" {
		return "", false, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	id, ok := m.approvalConsumedIdx[token]
	return id, ok, nil
}

func (m *memStore) ListActiveApprovalIDs(_ context.Context, action domain.ApprovalAction, resourceID, cursor string, limit int) ([]string, string, error) {
	if !action.Valid() || resourceID == "" || limit < 1 {
		return nil, "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	set := m.approvalActiveIdx[memApprovalActiveKey(action, resourceID)]
	ids := make([]string, 0, len(set))
	for id := range set {
		if cursor == "" || id > cursor {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	if len(ids) > limit {
		page := ids[:limit]
		return page, page[len(page)-1], nil
	}
	return ids, "", nil
}

func (m *memStore) LoadApprovalsBatch(_ context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]redisstore.LoadedEntity, len(ids))
	for i, id := range ids {
		ent, ok := m.entities[domain.KindApproval][id]
		if !ok {
			out[i] = redisstore.LoadedEntity{ID: id, Found: false}
			continue
		}
		out[i] = redisstore.LoadedEntity{
			ID:       id,
			Payload:  append(json.RawMessage(nil), ent.payload...),
			Revision: ent.rev,
			Found:    true,
		}
	}
	return out, nil
}

func (m *memStore) PruneActiveApprovalIDs(_ context.Context, action domain.ApprovalAction, resourceID string, approvalIDs ...string) error {
	if !action.Valid() || resourceID == "" {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if set := m.approvalActiveIdx[memApprovalActiveKey(action, resourceID)]; set != nil {
		for _, id := range approvalIDs {
			delete(set, id)
		}
	}
	return nil
}

func (m *memStore) BackfillApprovalSecondaryIndexes(_ context.Context, scanLimit int) (redisstore.ApprovalSecondaryIndexMigrationReport, error) {
	var report redisstore.ApprovalSecondaryIndexMigrationReport
	if scanLimit < 1 {
		return report, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.approvalBackfilled {
		report.AlreadyCompleted = true
		return report, nil
	}
	for id, entry := range m.entities[domain.KindApproval] {
		report.ScannedApprovals++
		var a domain.Approval
		if err := json.Unmarshal(entry.payload, &a); err != nil {
			return report, err
		}
		if a.Consumption == nil && (a.Status == domain.ApprovalPending || a.Status == domain.ApprovalApproved) {
			key := memApprovalActiveKey(a.Action, a.ResourceID)
			if m.approvalActiveIdx[key] == nil {
				m.approvalActiveIdx[key] = make(map[string]struct{})
			}
			m.approvalActiveIdx[key][id] = struct{}{}
			report.IndexedActiveApprovals++
		} else if a.Consumption != nil && a.Consumption.Token != "" && a.Status == domain.ApprovalApproved {
			m.approvalConsumedIdx[a.Consumption.Token] = id
			report.IndexedConsumedTokens++
		}
	}
	m.approvalBackfilled = true
	return report, nil
}

func (m *memStore) SyncApprovalStatusIndex(_ context.Context, id string, status domain.ApprovalStatus) error {
	if id == "" || !status.Valid() {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range []domain.ApprovalStatus{domain.ApprovalPending, domain.ApprovalApproved, domain.ApprovalRejected} {
		if s == status {
			if m.approvalStatusIdx[s] == nil {
				m.approvalStatusIdx[s] = make(map[string]struct{})
			}
			m.approvalStatusIdx[s][id] = struct{}{}
			continue
		}
		if set := m.approvalStatusIdx[s]; set != nil {
			delete(set, id)
		}
	}
	return nil
}

func (m *memStore) RemoveApprovalStatusIndex(_ context.Context, id string) error {
	if id == "" {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range []domain.ApprovalStatus{domain.ApprovalPending, domain.ApprovalApproved, domain.ApprovalRejected} {
		if set := m.approvalStatusIdx[s]; set != nil {
			delete(set, id)
		}
	}
	return nil
}

func (m *memStore) ListApprovalStatusIDs(_ context.Context, status domain.ApprovalStatus, cursor string, limit int) ([]string, string, error) {
	if !status.Valid() {
		return nil, "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return scanMemStringSet(m.approvalStatusIdx[status], cursor, limit)
}

func (m *memStore) PruneApprovalStatusIDs(_ context.Context, status domain.ApprovalStatus, approvalIDs ...string) error {
	if !status.Valid() {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if set := m.approvalStatusIdx[status]; set != nil {
		for _, id := range approvalIDs {
			delete(set, id)
		}
	}
	return nil
}

func (m *memStore) BackfillApprovalStatusIndexes(_ context.Context, scanLimit int) (redisstore.ApprovalStatusIndexMigrationReport, error) {
	scanned, indexed, already, err := m.backfillMemDecisionStatusIndexes(domain.KindApproval, m.approvalStatusIdx, &m.approvalStatusBackfilled, &m.approvalStatusBackfillCursor, scanLimit)
	return redisstore.ApprovalStatusIndexMigrationReport{
		ScannedApprovals: scanned,
		IndexedApprovals: indexed,
		AlreadyCompleted: already,
	}, err
}

func (m *memStore) syncMemPoolIdx(idx map[string]map[string]struct{}, kind domain.EntityKind, id, prevPoolID, nextPoolID string) error {
	if _, err := redisstore.EntitySlotKey(kind, id); err != nil {
		return err
	}
	if prevPoolID == "" && nextPoolID == "" {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if prevPoolID != "" && prevPoolID != nextPoolID {
		if set := idx[prevPoolID]; set != nil {
			delete(set, id)
		}
	}
	if nextPoolID != "" {
		if idx[nextPoolID] == nil {
			idx[nextPoolID] = make(map[string]struct{})
		}
		idx[nextPoolID][id] = struct{}{}
	}
	return nil
}

func (m *memStore) SyncSystemPoolIndex(_ context.Context, id, prevPoolID, nextPoolID string) error {
	return m.syncMemPoolIdx(m.sysPoolIdx, domain.KindSystem, id, prevPoolID, nextPoolID)
}

func (m *memStore) ListSystemPoolIDs(_ context.Context, poolID, cursor string, limit int) ([]string, string, error) {
	if _, err := redisstore.SystemPoolIndexKey(poolID); err != nil {
		return nil, "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return scanMemStringSet(m.sysPoolIdx[poolID], cursor, limit)
}

func (m *memStore) LoadSystemsBatch(_ context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	return m.loadEntitiesBatch(domain.KindSystem, ids)
}

func (m *memStore) pruneMemPoolIdx(idx map[string]map[string]struct{}, kind domain.EntityKind, poolID string, ids ...string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	set := idx[poolID]
	if set == nil {
		return
	}
	bucket := m.entities[kind]
	for _, id := range ids {
		stillMember := false
		if rec, ok := bucket[id]; ok {
			var decoded struct {
				ID     string `json:"id"`
				PoolID string `json:"pool_id"`
			}
			if err := json.Unmarshal(rec.payload, &decoded); err == nil && decoded.ID == id && decoded.PoolID == poolID {
				stillMember = true
			}
		}
		if !stillMember {
			delete(set, id)
		}
	}
}

func (m *memStore) PruneSystemPoolIDs(_ context.Context, poolID string, systemIDs ...string) error {
	if _, err := redisstore.SystemPoolIndexKey(poolID); err != nil {
		return redisstore.ErrBadInput
	}
	m.pruneMemPoolIdx(m.sysPoolIdx, domain.KindSystem, poolID, systemIDs...)
	return nil
}

func (m *memStore) SyncRulePoolIndex(_ context.Context, id, prevPoolID, nextPoolID string) error {
	return m.syncMemPoolIdx(m.rulePoolIdx, domain.KindRule, id, prevPoolID, nextPoolID)
}

func (m *memStore) ListRulePoolIDs(_ context.Context, poolID, cursor string, limit int) ([]string, string, error) {
	if _, err := redisstore.RulePoolIndexKey(poolID); err != nil {
		return nil, "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return scanMemStringSet(m.rulePoolIdx[poolID], cursor, limit)
}

func (m *memStore) LoadRulesBatch(_ context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	return m.loadEntitiesBatch(domain.KindRule, ids)
}

func (m *memStore) PruneRulePoolIDs(_ context.Context, poolID string, ruleIDs ...string) error {
	if _, err := redisstore.RulePoolIndexKey(poolID); err != nil {
		return redisstore.ErrBadInput
	}
	m.pruneMemPoolIdx(m.rulePoolIdx, domain.KindRule, poolID, ruleIDs...)
	return nil
}

func (m *memStore) CreateTenantQuota(_ context.Context, payload json.RawMessage, tenantID string) error {
	if _, err := redisstore.TenantQuotaTenantIndexKey(tenantID); err != nil {
		return redisstore.ErrBadInput
	}
	var env struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(payload, &env); err != nil || env.ID == "" {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.entities[domain.KindTenantQuota] == nil {
		m.entities[domain.KindTenantQuota] = make(map[string]memEntry)
	}
	if _, exists := m.entities[domain.KindTenantQuota][env.ID]; exists {
		return redisstore.ErrAlreadyExists
	}
	m.entities[domain.KindTenantQuota][env.ID] = memEntry{
		rev:       1,
		payload:   append(json.RawMessage(nil), payload...),
		lifecycle: m.nextLifecycleLocked(domain.KindTenantQuota, env.ID),
	}
	m.addSetMemberLocked(m.quotaTenantIdx, tenantID, env.ID)
	m.writes++
	return nil
}

func (m *memStore) SaveTenantQuotaWithJournal(_ context.Context, payload json.RawMessage, ifMatch int64, prevTenantID, nextTenantID, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) (int64, error) {
	if ifMatch < 1 {
		return 0, redisstore.ErrPreconditionRequired
	}
	if mutationID == "" || len(journal) == 0 || journalTTL < time.Millisecond {
		return 0, redisstore.ErrBadInput
	}
	if prevTenantID != "" {
		if _, err := redisstore.TenantQuotaTenantIndexKey(prevTenantID); err != nil {
			return 0, redisstore.ErrBadInput
		}
	}
	if _, err := redisstore.TenantQuotaTenantIndexKey(nextTenantID); err != nil {
		return 0, redisstore.ErrBadInput
	}
	var env struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(payload, &env); err != nil || env.ID == "" {
		return 0, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	ent, ok := m.entities[domain.KindTenantQuota][env.ID]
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
	m.entities[domain.KindTenantQuota][env.ID] = memEntry{
		rev:       next,
		payload:   append(json.RawMessage(nil), payload...),
		lifecycle: ent.lifecycle,
	}
	if prevTenantID != "" && prevTenantID != nextTenantID {
		m.removeSetMemberLocked(m.quotaTenantIdx, prevTenantID, env.ID)
	}
	m.addSetMemberLocked(m.quotaTenantIdx, nextTenantID, env.ID)
	m.journalBucketLocked(domain.KindTenantQuota)[mutationID] = append(json.RawMessage(nil), journal...)
	m.journalPend[domain.KindTenantQuota][mutationID] = true
	m.journalExpiryLocked(domain.KindTenantQuota)[mutationID] = m.clock.Now().Add(journalTTL)
	m.writes++
	return next, nil
}

func (m *memStore) RemoveTenantQuotaWithJournal(_ context.Context, id string, ifMatch int64, prevTenantID, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) error {
	if ifMatch < 1 {
		return redisstore.ErrPreconditionRequired
	}
	if id == "" || mutationID == "" || len(journal) == 0 || journalTTL < time.Millisecond {
		return redisstore.ErrBadInput
	}
	if prevTenantID != "" {
		if _, err := redisstore.TenantQuotaTenantIndexKey(prevTenantID); err != nil {
			return redisstore.ErrBadInput
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	ent, ok := m.entities[domain.KindTenantQuota][id]
	if !ok {
		return redisstore.ErrNotFound
	}
	if ent.rev != ifMatch {
		return redisstore.ErrRevisionMismatch
	}
	if lifecycle != "" && ent.lifecycle != lifecycle {
		return redisstore.ErrRevisionMismatch
	}
	delete(m.entities[domain.KindTenantQuota], id)
	if prevTenantID != "" {
		m.removeSetMemberLocked(m.quotaTenantIdx, prevTenantID, id)
	}
	m.journalBucketLocked(domain.KindTenantQuota)[mutationID] = append(json.RawMessage(nil), journal...)
	m.journalPend[domain.KindTenantQuota][mutationID] = true
	m.journalExpiryLocked(domain.KindTenantQuota)[mutationID] = m.clock.Now().Add(journalTTL)
	m.writes++
	return nil
}

func (m *memStore) SyncTenantQuotaTenantIndex(_ context.Context, id, prevTenantID, nextTenantID string) error {
	if id == "" || (prevTenantID == "" && nextTenantID == "") {
		return redisstore.ErrBadInput
	}
	if prevTenantID != "" {
		if _, err := redisstore.TenantQuotaTenantIndexKey(prevTenantID); err != nil {
			return redisstore.ErrBadInput
		}
	}
	if nextTenantID != "" {
		if _, err := redisstore.TenantQuotaTenantIndexKey(nextTenantID); err != nil {
			return redisstore.ErrBadInput
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if prevTenantID != "" && prevTenantID != nextTenantID {
		if set := m.quotaTenantIdx[prevTenantID]; set != nil {
			delete(set, id)
		}
	}
	if nextTenantID != "" {
		set := m.quotaTenantIdx[nextTenantID]
		if set == nil {
			set = make(map[string]struct{})
			m.quotaTenantIdx[nextTenantID] = set
		}
		set[id] = struct{}{}
	}
	return nil
}

func (m *memStore) ListTenantQuotaIDs(_ context.Context, tenantID, cursor string, limit int) ([]string, string, error) {
	if _, err := redisstore.TenantQuotaTenantIndexKey(tenantID); err != nil {
		return nil, "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return scanMemStringSet(m.quotaTenantIdx[tenantID], cursor, limit)
}

func (m *memStore) LoadTenantQuotasBatch(_ context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	return m.loadEntitiesBatch(domain.KindTenantQuota, ids)
}

func (m *memStore) SyncScheduleDueIndex(_ context.Context, id string, dueAt *time.Time, paused bool) error {
	if id == "" {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.scheduleDueIdx == nil {
		m.scheduleDueIdx = make(map[string]int64)
	}
	if paused || dueAt == nil {
		delete(m.scheduleDueIdx, id)
		return nil
	}
	m.scheduleDueIdx[id] = dueAt.UTC().UnixMilli()
	return nil
}

func (m *memStore) ListDueScheduleIDs(_ context.Context, now time.Time, limit int) ([]string, error) {
	if limit < 1 {
		return nil, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	nowMs := now.UTC().UnixMilli()
	type item struct {
		id    string
		score int64
	}
	var due []item
	for id, score := range m.scheduleDueIdx {
		if score <= nowMs {
			due = append(due, item{id: id, score: score})
		}
	}
	slices.SortFunc(due, func(a, b item) int {
		if a.score != b.score {
			if a.score < b.score {
				return -1
			}
			return 1
		}
		return strings.Compare(a.id, b.id)
	})
	if len(due) > limit {
		due = due[:limit]
	}
	out := make([]string, 0, len(due))
	for _, it := range due {
		out = append(out, it.id)
	}
	return out, nil
}

func (m *memStore) LoadSchedulesBatch(_ context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	return m.loadEntitiesBatch(domain.KindSchedule, ids)
}

func (m *memStore) LoadSourcesBatch(_ context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	return m.loadEntitiesBatch(domain.KindSource, ids)
}

func (m *memStore) ParkScheduleBufferedWait(_ context.Context, scheduleID, jobID string) error {
	if scheduleID == "" || jobID == "" {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.scheduleWaitJobBySched == nil {
		m.scheduleWaitJobBySched = make(map[string]string)
	}
	if m.scheduleWaitByJob == nil {
		m.scheduleWaitByJob = make(map[string]map[string]struct{})
	}
	delete(m.scheduleDueIdx, scheduleID)
	if prevJobID, ok := m.scheduleWaitJobBySched[scheduleID]; ok && prevJobID != jobID {
		if set := m.scheduleWaitByJob[prevJobID]; set != nil {
			delete(set, scheduleID)
			if len(set) == 0 {
				delete(m.scheduleWaitByJob, prevJobID)
			}
		}
	}
	m.scheduleWaitJobBySched[scheduleID] = jobID
	if m.scheduleWaitByJob[jobID] == nil {
		m.scheduleWaitByJob[jobID] = make(map[string]struct{})
	}
	m.scheduleWaitByJob[jobID][scheduleID] = struct{}{}
	return nil
}

func (m *memStore) ClearScheduleBufferedWait(_ context.Context, scheduleID string) error {
	if scheduleID == "" {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if prevJobID, ok := m.scheduleWaitJobBySched[scheduleID]; ok {
		delete(m.scheduleWaitJobBySched, scheduleID)
		if set := m.scheduleWaitByJob[prevJobID]; set != nil {
			delete(set, scheduleID)
			if len(set) == 0 {
				delete(m.scheduleWaitByJob, prevJobID)
			}
		}
	}
	return nil
}

func (m *memStore) WakeSchedulesForJob(_ context.Context, jobID string) (int, error) {
	if jobID == "" {
		return 0, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	set := m.scheduleWaitByJob[jobID]
	if len(set) == 0 {
		return 0, nil
	}
	schedIDs := make([]string, 0, len(set))
	for sid := range set {
		schedIDs = append(schedIDs, sid)
	}
	slices.Sort(schedIDs)
	delete(m.scheduleWaitByJob, jobID)
	if m.scheduleDueIdx == nil {
		m.scheduleDueIdx = make(map[string]int64)
	}
	woken := 0
	bucket := m.entities[domain.KindSchedule]
	for _, sid := range schedIDs {
		rec, ok := bucket[sid]
		if !ok {
			if m.scheduleWaitJobBySched[sid] == jobID {
				delete(m.scheduleWaitJobBySched, sid)
			}
			continue
		}
		var sched domain.Schedule
		if err := json.Unmarshal(rec.payload, &sched); err != nil {
			if m.scheduleWaitJobBySched[sid] == jobID {
				delete(m.scheduleWaitJobBySched, sid)
			}
			continue
		}
		if !sched.Paused && sched.OverlapPolicy == domain.OverlapBufferOne && sched.BufferedScheduledAt != nil {
			if len(sched.LastRunJobIDs) > 0 {
				matched := false
				for _, id := range sched.LastRunJobIDs {
					if id == jobID {
						matched = true
						break
					}
				}
				if !matched {
					continue
				}
			} else if sched.LastJobID != nil && *sched.LastJobID != "" && *sched.LastJobID != jobID {
				continue
			}
		}
		delete(m.scheduleWaitJobBySched, sid)
		if !sched.Paused {
			if dueAt := sched.DueAt(); dueAt != nil {
				m.scheduleDueIdx[sid] = dueAt.UTC().UnixMilli()
				woken++
			}
		}
	}
	return woken, nil
}

func (m *memStore) ScanBufferedWaitScheduleIDs(_ context.Context, cursor string, limit int) ([]string, string, error) {
	if limit < 1 {
		return nil, "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	ids := make([]string, 0, len(m.scheduleWaitJobBySched))
	for sid := range m.scheduleWaitJobBySched {
		if cursor == "" || sid > cursor {
			ids = append(ids, sid)
		}
	}
	slices.Sort(ids)
	if len(ids) > limit {
		page := ids[:limit]
		return page, page[len(page)-1], nil
	}
	return ids, "", nil
}

func (m *memStore) PruneTenantQuotaIDs(_ context.Context, tenantID string, quotaIDs ...string) error {
	if _, err := redisstore.TenantQuotaTenantIndexKey(tenantID); err != nil {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	set := m.quotaTenantIdx[tenantID]
	if set == nil {
		return nil
	}
	bucket := m.entities[domain.KindTenantQuota]
	for _, id := range quotaIDs {
		stillMember := false
		if rec, ok := bucket[id]; ok {
			var decoded struct {
				ID       string `json:"id"`
				TenantID string `json:"tenant_id"`
			}
			if err := json.Unmarshal(rec.payload, &decoded); err == nil && decoded.ID == id && decoded.TenantID == tenantID {
				stillMember = true
			}
		}
		if !stillMember {
			delete(set, id)
		}
	}
	return nil
}

func (m *memStore) LoadTenantJobCounts(_ context.Context, tenantID string) (queued, active int64, err error) {
	if tenantID == "" {
		return 0, 0, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	counts := m.jobAdm[tenantID]
	return counts["queued"], counts["active"], nil
}

func (m *memStore) JobConcurrencyIdentityActivated(context.Context) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.jobConcurrencyActivated, nil
}

func memJobRepositoryKey(impact *domain.JobImpact) (string, bool) {
	if impact == nil {
		return "", true
	}
	if impact.RepositoryID < 0 || impact.RepositoryID > 9007199254740991 {
		return "", false
	}
	if impact.RepositoryID > 0 {
		return "repository-id:" + strconv.FormatInt(impact.RepositoryID, 10), true
	}
	if impact.Repo == "" {
		return "", false
	}
	return "repository-name:" + impact.Repo, true
}

func (m *memStore) CreateJobAdmission(_ context.Context, payload json.RawMessage, tenantID, admissionClass string, maxQueued, maxActive int64, superseded []redisstore.JobSupersedeMutation) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	admitted, err := decodeMemJobPayload(payload)
	if err != nil || admitted.ID == "" || tenantID == "" {
		return redisstore.ErrBadInput
	}
	env := struct{ ID string }{ID: admitted.ID}
	if admissionClass != "queued" && admissionClass != "active" {
		return redisstore.ErrBadInput
	}
	if m.entities[domain.KindJob] == nil {
		m.entities[domain.KindJob] = make(map[string]memEntry)
	}
	if admitted.Impact != nil && admitted.Impact.SourceEvent != nil && admitted.Impact.SourceEvent.EventType == "pull_request" {
		if admitted.Impact.RepositoryID < 1 || admitted.Impact.SourceEvent.PullNumber < 1 {
			return redisstore.ErrBadInput
		}
		barrierKey, err := redisstore.PullRequestAdmissionBarrierKey(admitted.Impact.RepositoryID, int64(admitted.Impact.SourceEvent.PullNumber))
		if err != nil {
			return redisstore.ErrBadInput
		}
		if barrier, ok := m.prBarriers[barrierKey]; ok && barrier.expiresAt.After(m.clock.Now()) {
			return redisstore.ErrAdmissionBarrierHeld
		}
	}
	if _, exists := m.entities[domain.KindJob][env.ID]; exists {
		return redisstore.ErrAlreadyExists
	}
	type supersedeEntry struct {
		mutation redisstore.JobSupersedeMutation
		entry    memEntry
		oldClass string
	}
	concKey, concEnabled := memJobConcurrencyKey(admitted)
	initialConc := redisstore.JobConcurrencyState{}
	newCancel := false
	if concEnabled {
		initialConc = copyJobConcurrencyState(m.jobConcurrency[concKey])
		newCancel = admitted.Impact.SourceEvent.Concurrency.CancelInProgress
	}
	entries := make([]supersedeEntry, 0, len(superseded))
	entryByID := make(map[string]supersedeEntry, len(superseded))
	supersededQueued := int64(0)
	supersededActive := int64(0)
	seen := make(map[string]struct{}, len(superseded))
	for _, mutation := range superseded {
		if mutation.ID == "" || mutation.ID == env.ID || mutation.TenantID != tenantID || mutation.IfMatch < 1 || mutation.Payload == "" {
			return redisstore.ErrBadInput
		}
		if _, duplicate := seen[mutation.ID]; duplicate {
			return redisstore.ErrBadInput
		}
		seen[mutation.ID] = struct{}{}
		entry, exists := m.entities[domain.KindJob][mutation.ID]
		if !exists {
			return redisstore.ErrNotFound
		}
		if entry.rev != mutation.IfMatch {
			return redisstore.ErrRevisionMismatch
		}
		oldJob, err := decodeMemJobPayload(entry.payload)
		if err != nil {
			return redisstore.ErrBadInput
		}
		newJob, err := decodeMemJobPayload(json.RawMessage(mutation.Payload))
		if err != nil {
			return redisstore.ErrBadInput
		}
		if oldJob.ID != mutation.ID || oldJob.TenantID != tenantID ||
			(oldJob.State != domain.JobQueued && oldJob.State != domain.JobDispatching && oldJob.State != domain.JobRunning && oldJob.State != domain.JobReconciling) ||
			newJob.ID != mutation.ID || newJob.TenantID != tenantID || newJob.State != domain.JobCancelled || newJob.Revision != mutation.IfMatch+1 {
			return redisstore.ErrRevisionMismatch
		}
		oldConcurrencyKey, oldHasConcurrency := memJobConcurrencyKey(oldJob)
		mutationConcurrencyKey, mutationHasConcurrency := memJobConcurrencyKey(newJob)
		oldCancelInProgress := false
		if oldHasConcurrency {
			oldCancelInProgress = oldJob.Impact.SourceEvent.Concurrency.CancelInProgress
		}
		mutationCancelInProgress := false
		if mutationHasConcurrency {
			mutationCancelInProgress = newJob.Impact.SourceEvent.Concurrency.CancelInProgress
		}
		oldRepositoryKey, oldRepositoryValid := memJobRepositoryKey(oldJob.Impact)
		mutationRepositoryKey, mutationRepositoryValid := memJobRepositoryKey(newJob.Impact)
		if !oldRepositoryValid || !mutationRepositoryValid {
			return redisstore.ErrBadInput
		}
		if oldHasConcurrency != mutationHasConcurrency || oldRepositoryKey != mutationRepositoryKey ||
			oldConcurrencyKey != mutationConcurrencyKey || oldCancelInProgress != mutationCancelInProgress {
			return redisstore.ErrRevisionMismatch
		}
		oldClass := jobAdmissionClass(oldJob.State)
		switch oldClass {
		case "queued":
			supersededQueued++
		case "active":
			supersededActive++
		}
		item := supersedeEntry{mutation: mutation, entry: entry, oldClass: oldClass}
		if oldHasConcurrency {
			mutationConc := copyJobConcurrencyState(m.jobConcurrency[oldConcurrencyKey])
			isHolder := mutationConc.Holder == mutation.ID
			isPending := memPendingHas(mutationConc.Pending, mutation.ID)
			if !isHolder && !isPending {
				return redisstore.ErrConcurrencyConflict
			}
			if concEnabled && oldConcurrencyKey == concKey && isHolder && !newCancel {
				return redisstore.ErrConcurrencyConflict
			}
		}
		entries = append(entries, item)
		entryByID[mutation.ID] = item
	}
	if concEnabled {
		for _, pending := range initialConc.Pending {
			if _, ok := entryByID[pending.ID]; !ok {
				return redisstore.ErrConcurrencyConflict
			}
		}
		if initialConc.Holder != "" && newCancel {
			if _, ok := entryByID[initialConc.Holder]; !ok {
				return redisstore.ErrConcurrencyConflict
			}
		}
	}
	counts := m.jobAdmissionCounts(tenantID)
	effectiveQueued := counts["queued"] - supersededQueued
	if effectiveQueued < 0 {
		effectiveQueued = 0
	}
	effectiveActive := counts["active"] - supersededActive
	if effectiveActive < 0 {
		effectiveActive = 0
	}
	if maxActive > 0 && effectiveActive >= maxActive {
		return redisstore.ErrTenantQuotaExceeded
	}
	if admissionClass == "queued" && maxQueued > 0 && effectiveQueued+1 > maxQueued {
		return redisstore.ErrTenantQuotaExceeded
	}
	for _, item := range entries {
		m.entities[domain.KindJob][item.mutation.ID] = memEntry{rev: item.mutation.IfMatch + 1, payload: append(json.RawMessage(nil), item.mutation.Payload...), lifecycle: item.entry.lifecycle}
		if item.oldClass != "none" {
			m.moveJobAdmissionLocked(tenantID, item.oldClass, "none")
		}
		if oldJob, err := decodeMemJobPayload(item.entry.payload); err == nil {
			m.removeJobSecondaryIndexesLocked(oldJob)
			m.removeJobFilterIndexesLocked(oldJob)
			m.releaseJobConcurrencyJobLocked(oldJob)
		}
		if newJob, err := decodeMemJobPayload(json.RawMessage(item.mutation.Payload)); err == nil {
			m.addJobFilterIndexesLocked(newJob)
		}
	}
	m.entities[domain.KindJob][env.ID] = memEntry{rev: 1, payload: append(json.RawMessage(nil), payload...), lifecycle: m.nextLifecycleLocked(domain.KindJob, env.ID)}
	m.addJobFilterIndexesLocked(admitted)
	counts[admissionClass]++
	if prKey, ok := memJobPRIndexKey(admitted); ok {
		m.addSetMemberLocked(m.jobPRIdx, prKey, env.ID)
	}
	if admissionClass == "queued" {
		if dedupeKey, ok := memJobDedupeIndexKey(admitted); ok {
			m.addSetMemberLocked(m.jobDedupeIdx, dedupeKey, env.ID)
		}
	}
	if concEnabled {
		state := copyJobConcurrencyState(m.jobConcurrency[concKey])
		if initialConc.Holder != "" || len(initialConc.Pending) > 0 {
			state.Pending = insertMemPendingJob(state.Pending, redisstore.JobConcurrencyPendingEntry{ID: env.ID, SinceMS: m.clock.Now().UnixMilli()})
		} else {
			state.Holder = env.ID
		}
		m.jobConcurrency[concKey] = state
		if member, ok := memJobConcQueuedMember(admitted); ok && (admissionClass == "queued" || len(state.Pending) > 0) {
			m.jobConcQueued[member] = struct{}{}
		}
	}
	m.writes++
	return nil
}

func (m *memStore) SaveJobAdmission(_ context.Context, payload json.RawMessage, ifMatch int64, tenantID, oldClass, newClass string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ifMatch < 1 {
		return 0, redisstore.ErrPreconditionRequired
	}
	job, err := decodeMemJobPayload(payload)
	if err != nil || job.ID == "" || tenantID == "" {
		return 0, redisstore.ErrBadInput
	}
	env := struct{ ID string }{ID: job.ID}
	ent, ok := m.entities[domain.KindJob][env.ID]
	if !ok {
		return 0, redisstore.ErrNotFound
	}
	if ent.rev != ifMatch {
		return 0, redisstore.ErrRevisionMismatch
	}
	prevJob, _ := decodeMemJobPayload(ent.payload)
	next := ifMatch + 1
	m.entities[domain.KindJob][env.ID] = memEntry{rev: next, payload: append(json.RawMessage(nil), payload...), lifecycle: ent.lifecycle}
	m.removeJobFilterIndexesLocked(prevJob)
	m.addJobFilterIndexesLocked(job)
	m.moveJobAdmissionLocked(tenantID, oldClass, newClass)
	if newClass == "none" {
		m.removeJobSecondaryIndexesLocked(job)
		m.releaseJobConcurrencyJobLocked(job)
		if jobRetryableTerminal(job.State) {
			m.markDirtyJobUpstreamLocked(job.ID)
		}
	} else if newClass != "queued" {
		if dedupeKey, ok := memJobDedupeIndexKey(job); ok {
			m.removeSetMemberLocked(m.jobDedupeIdx, dedupeKey, job.ID)
		}
		if member, ok := memJobConcQueuedMember(job); ok {
			if key, ok := memJobConcurrencyKey(job); ok {
				state := m.jobConcurrency[key]
				if state.Holder == job.ID && len(state.Pending) == 0 {
					delete(m.jobConcQueued, member)
				}
			}
		}
	} else {
		if dedupeKey, ok := memJobDedupeIndexKey(job); ok {
			m.addSetMemberLocked(m.jobDedupeIdx, dedupeKey, job.ID)
		}
		if member, ok := memJobConcQueuedMember(job); ok {
			m.jobConcQueued[member] = struct{}{}
		}
	}
	m.writes++
	return next, nil
}

func (m *memStore) RemoveJobAdmission(_ context.Context, id string, ifMatch int64, tenantID, oldClass string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ifMatch < 1 {
		return redisstore.ErrPreconditionRequired
	}
	ent, ok := m.entities[domain.KindJob][id]
	if !ok {
		return redisstore.ErrNotFound
	}
	if ent.rev != ifMatch {
		return redisstore.ErrRevisionMismatch
	}
	job, _ := decodeMemJobPayload(ent.payload)
	job.ID = id
	delete(m.entities[domain.KindJob], id)
	m.moveJobAdmissionLocked(tenantID, oldClass, "none")
	m.removeJobSecondaryIndexesLocked(job)
	m.removeJobFilterIndexesLocked(job)
	m.releaseJobConcurrencyJobLocked(job)
	m.markDirtyJobUpstreamLocked(id)
	m.writes++
	return nil
}

func (m *memStore) SaveJobAdmissionWithJournal(_ context.Context, payload json.RawMessage, ifMatch int64, tenantID, oldClass, newClass, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ifMatch < 1 {
		return 0, redisstore.ErrPreconditionRequired
	}
	if tenantID == "" || mutationID == "" || len(journal) == 0 || journalTTL < time.Millisecond {
		return 0, redisstore.ErrBadInput
	}
	job, err := decodeMemJobPayload(payload)
	if err != nil || job.ID == "" {
		return 0, redisstore.ErrBadInput
	}
	env := struct{ ID string }{ID: job.ID}
	ent, ok := m.entities[domain.KindJob][env.ID]
	if !ok {
		return 0, redisstore.ErrNotFound
	}
	if ent.rev != ifMatch {
		return 0, redisstore.ErrRevisionMismatch
	}
	if lifecycle != "" && ent.lifecycle != lifecycle {
		return 0, redisstore.ErrRevisionMismatch
	}
	prevJob, _ := decodeMemJobPayload(ent.payload)
	next := ifMatch + 1
	m.entities[domain.KindJob][env.ID] = memEntry{rev: next, payload: append(json.RawMessage(nil), payload...), lifecycle: ent.lifecycle}
	m.removeJobFilterIndexesLocked(prevJob)
	m.addJobFilterIndexesLocked(job)
	m.moveJobAdmissionLocked(tenantID, oldClass, newClass)
	if newClass == "none" {
		m.removeJobSecondaryIndexesLocked(job)
		m.releaseJobConcurrencyJobLocked(job)
		if jobRetryableTerminal(job.State) {
			m.markDirtyJobUpstreamLocked(job.ID)
		}
	} else if newClass != "queued" {
		if dedupeKey, ok := memJobDedupeIndexKey(job); ok {
			m.removeSetMemberLocked(m.jobDedupeIdx, dedupeKey, job.ID)
		}
		if member, ok := memJobConcQueuedMember(job); ok {
			if key, ok := memJobConcurrencyKey(job); ok {
				state := m.jobConcurrency[key]
				if state.Holder == job.ID && len(state.Pending) == 0 {
					delete(m.jobConcQueued, member)
				}
			}
		}
	} else {
		if dedupeKey, ok := memJobDedupeIndexKey(job); ok {
			m.addSetMemberLocked(m.jobDedupeIdx, dedupeKey, job.ID)
		}
		if member, ok := memJobConcQueuedMember(job); ok {
			m.jobConcQueued[member] = struct{}{}
		}
	}
	m.journalBucketLocked(domain.KindJob)[mutationID] = append(json.RawMessage(nil), journal...)
	m.journalPend[domain.KindJob][mutationID] = true
	m.writes++
	return next, nil
}

func (m *memStore) RemoveJobAdmissionWithJournal(_ context.Context, id string, ifMatch int64, tenantID, oldClass, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ifMatch < 1 {
		return redisstore.ErrPreconditionRequired
	}
	if tenantID == "" || mutationID == "" || len(journal) == 0 || journalTTL < time.Millisecond {
		return redisstore.ErrBadInput
	}
	ent, ok := m.entities[domain.KindJob][id]
	if !ok {
		return redisstore.ErrNotFound
	}
	if ent.rev != ifMatch {
		return redisstore.ErrRevisionMismatch
	}
	if lifecycle != "" && ent.lifecycle != lifecycle {
		return redisstore.ErrRevisionMismatch
	}
	job, _ := decodeMemJobPayload(ent.payload)
	job.ID = id
	delete(m.entities[domain.KindJob], id)
	m.moveJobAdmissionLocked(tenantID, oldClass, "none")
	m.removeJobSecondaryIndexesLocked(job)
	m.removeJobFilterIndexesLocked(job)
	m.releaseJobConcurrencyJobLocked(job)
	m.markDirtyJobUpstreamLocked(id)
	m.journalBucketLocked(domain.KindJob)[mutationID] = append(json.RawMessage(nil), journal...)
	m.journalPend[domain.KindJob][mutationID] = true
	m.writes++
	return nil
}

func (m *memStore) Scan(_ context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if limit < 1 {
		return nil, "", redisstore.ErrBadInput
	}
	if strings.ContainsAny(cursor, "{}") {
		return nil, "", redisstore.ErrBadInput
	}
	byID := m.entities[kind]
	ids := make([]string, 0, len(byID))
	for id := range byID {
		if cursor == "" || id > cursor {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	out := make([]json.RawMessage, 0, min(limit, len(ids)))
	var next string
	for i, id := range ids {
		if i == limit {
			next = ids[i-1]
			break
		}
		out = append(out, byID[id].payload)
	}
	return out, next, nil
}

func (m *memStore) LoadRuleOrder(_ context.Context) (json.RawMessage, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.ruleOrder == nil {
		return nil, 0, redisstore.ErrNotFound
	}
	return m.ruleOrder.payload, m.ruleOrder.rev, nil
}

func (m *memStore) CreateRuleOrder(_ context.Context, payload json.RawMessage) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.ruleOrder != nil {
		return redisstore.ErrAlreadyExists
	}
	m.ruleOrder = &memEntry{rev: 1, payload: append(json.RawMessage(nil), payload...)}
	m.writes++
	return nil
}

func (m *memStore) SaveRuleOrder(_ context.Context, payload json.RawMessage, ifMatch int64) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.ruleOrder == nil {
		return 0, redisstore.ErrNotFound
	}
	if m.ruleOrder.rev != ifMatch {
		return 0, redisstore.ErrRevisionMismatch
	}
	m.ruleOrder.rev++
	m.ruleOrder.payload = append(json.RawMessage(nil), payload...)
	m.writes++
	return m.ruleOrder.rev, nil
}

func (m *memStore) RecordRuleVersion(_ context.Context, ruleID string, rev int64, payload json.RawMessage) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.ruleVersions[ruleID] == nil {
		m.ruleVersions[ruleID] = make(map[int64]json.RawMessage)
	}
	m.ruleVersions[ruleID][rev] = append(json.RawMessage(nil), payload...)
	m.writes++
	return nil
}

func (m *memStore) GetRuleVersion(_ context.Context, ruleID string, rev int64) (json.RawMessage, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	raw, ok := m.ruleVersions[ruleID][rev]
	if !ok {
		return nil, redisstore.ErrNotFound
	}
	return raw, nil
}

func (m *memStore) ListRuleVersions(_ context.Context, ruleID, cursor string, limit int) ([]json.RawMessage, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var after int64
	if cursor != "" {
		v, err := strconv.ParseInt(cursor, 10, 64)
		if err != nil || v < 1 {
			return nil, "", redisstore.ErrBadInput
		}
		after = v
	}
	vers := m.ruleVersions[ruleID]
	revs := make([]int64, 0, len(vers))
	for r := range vers {
		if r > after {
			revs = append(revs, r)
		}
	}
	slices.Sort(revs)
	out := make([]json.RawMessage, 0, min(limit, len(revs)))
	var next string
	for i, r := range revs {
		if i == limit {
			next = strconv.FormatInt(revs[i-1], 10)
			break
		}
		out = append(out, vers[r])
	}
	return out, next, nil
}

func (m *memStore) LoadSchema(_ context.Context, kind domain.EntityKind) (json.RawMessage, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.schemas[kind]
	if !ok {
		return nil, 0, redisstore.ErrNotFound
	}
	return s.payload, s.rev, nil
}

func (m *memStore) CreateSchema(_ context.Context, kind domain.EntityKind, payload json.RawMessage) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.schemas[kind]; ok {
		return redisstore.ErrAlreadyExists
	}
	m.schemas[kind] = memEntry{rev: 1, payload: append(json.RawMessage(nil), payload...)}
	m.writes++
	return nil
}

func (m *memStore) SaveSchema(_ context.Context, kind domain.EntityKind, payload json.RawMessage, ifMatch int64) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.schemas[kind]
	if !ok {
		return 0, redisstore.ErrNotFound
	}
	if s.rev != ifMatch {
		return 0, redisstore.ErrRevisionMismatch
	}
	s.rev++
	s.payload = append(json.RawMessage(nil), payload...)
	m.schemas[kind] = s
	m.writes++
	return s.rev, nil
}

func (m *memStore) RemoveSchema(_ context.Context, kind domain.EntityKind, ifMatch int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.schemas[kind]
	if !ok {
		return redisstore.ErrNotFound
	}
	if s.rev != ifMatch {
		return redisstore.ErrRevisionMismatch
	}
	delete(m.schemas, kind)
	m.writes++
	return nil
}

func (m *memStore) CreateSyncProposal(_ context.Context, p domain.SyncProposal) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.proposals[p.ID]; ok {
		return redisstore.ErrAlreadyExists
	}
	m.proposals[p.ID] = struct {
		prop domain.SyncProposal
		rev  int64
	}{prop: p, rev: 1}
	m.writes++
	return nil
}

func (m *memStore) LoadSyncProposal(_ context.Context, id string) (domain.SyncProposal, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.proposals[id]
	if !ok {
		return domain.SyncProposal{}, 0, redisstore.ErrNotFound
	}
	return v.prop, v.rev, nil
}

func (m *memStore) SaveSyncProposal(_ context.Context, p domain.SyncProposal, ifMatch int64) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.proposals[p.ID]
	if !ok {
		return 0, redisstore.ErrNotFound
	}
	if v.rev != ifMatch {
		return 0, redisstore.ErrRevisionMismatch
	}
	v.prop = p
	v.rev++
	m.proposals[p.ID] = v
	m.writes++
	return v.rev, nil
}

func (m *memStore) LoadConfigRevision(_ context.Context) (int64, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.configRev == 0 {
		return 0, "", redisstore.ErrNotFound
	}
	return m.configRev, m.configRevToken, nil
}

func (m *memStore) InitConfigRevision(_ context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.configRev != 0 {
		return redisstore.ErrAlreadyExists
	}
	m.configRev = 1
	m.writes++
	return nil
}

func (m *memStore) BumpConfigRevision(_ context.Context, ifMatch int64, importToken string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.configRev == 0 {
		return 0, redisstore.ErrNotFound
	}
	if m.configRev != ifMatch {
		return 0, redisstore.ErrRevisionMismatch
	}
	m.configRev++
	m.configRevToken = importToken
	m.writes++
	return m.configRev, nil
}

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
		SchemaCount:                22,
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
