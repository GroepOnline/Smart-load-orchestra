package redisstore

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func pullRequestAdmissionBarrierScriptKey(payload json.RawMessage) (string, bool, error) {
	base, err := TenantKey("ctl-job")
	if err != nil {
		return "", false, err
	}
	noop := base + ":pr-cancel:none"
	var job domain.Job
	if err := json.Unmarshal(payload, &job); err != nil {
		return "", false, fmt.Errorf("%w: decode pull-request admission payload: %w", ErrBadInput, err)
	}
	if job.Impact == nil || job.Impact.SourceEvent == nil || job.Impact.SourceEvent.EventType != "pull_request" {
		return noop, false, nil
	}
	pullNumber := int64(job.Impact.SourceEvent.PullNumber)
	if job.Impact.RepositoryID < 1 || pullNumber < 1 {
		return "", false, fmt.Errorf("%w: pull_request admission requires exact repository and pull identity", ErrBadInput)
	}
	key, err := PullRequestAdmissionBarrierKey(job.Impact.RepositoryID, pullNumber)
	if err != nil {
		return "", false, err
	}
	return key, true, nil
}

// JobSupersedeMutation is the exact non-terminal job cancellation payload that
// must commit in the same single-slot transition as a replacement job admission.
type JobSupersedeMutation struct {
	ID       string `json:"id"`
	IfMatch  int64  `json:"if_match"`
	TenantID string `json:"tenant_id"`
	Payload  string `json:"payload"`
}

func validateJobSupersedeMutations(tenantID, admittedID string, mutations []JobSupersedeMutation) error {
	if tenantID == "" {
		return ErrBadInput
	}
	seen := make(map[string]struct{}, len(mutations))
	for _, mutation := range mutations {
		if mutation.ID == "" || mutation.ID == admittedID || mutation.TenantID != tenantID || mutation.IfMatch < 1 || mutation.IfMatch > math.MaxInt64-1 || mutation.Payload == "" {
			return ErrBadInput
		}
		if _, ok := seen[mutation.ID]; ok {
			return ErrBadInput
		}
		seen[mutation.ID] = struct{}{}
		payloadID, err := extractPayloadID(json.RawMessage(mutation.Payload))
		if err != nil {
			return err
		}
		if payloadID != mutation.ID {
			return ErrBadInput
		}
	}
	return nil
}

type jobSupersedeScriptMutation struct {
	ID              string `json:"id"`
	IfMatch         int64  `json:"if_match"`
	TenantID        string `json:"tenant_id"`
	Payload         string `json:"payload"`
	ConcGroupMember string `json:"conc_group_member,omitempty"`
}

func (s *jobAdmissionStore) jobAdmissionScriptInputs(ctx context.Context, id string, payload json.RawMessage, superseded []JobSupersedeMutation) ([]string, bool, string, []jobSupersedeScriptMutation, error) {
	entKey, err := EntitySlotKey(domain.KindJob, id)
	if err != nil {
		return nil, false, "", nil, err
	}
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		return nil, false, "", nil, err
	}
	lifeKey, err := EntityLifecycleKey(domain.KindJob, id)
	if err != nil {
		return nil, false, "", nil, err
	}
	concurrencyKey, concurrencyEnabled, err := jobConcurrencyScriptKeyForAdmission(payload)
	if err != nil {
		return nil, false, "", nil, err
	}
	newIdxKeys, err := jobSecondaryIndexKeysFromPayload(payload)
	if err != nil {
		return nil, false, "", nil, err
	}
	cancelledStateKey, err := JobStateIndexKey(domain.JobCancelled)
	if err != nil {
		return nil, false, "", nil, err
	}
	keys := []string{
		entKey, idxKey, JobAdmissionCountersKey(), JobAdmissionMembersKey(),
		lifeKey, concurrencyKey, JobConcurrencyQueuedIndexKey(), newIdxKeys.prKey, newIdxKeys.dedupeKey,
		newIdxKeys.stateKey, newIdxKeys.tenantKey, newIdxKeys.repoKey, newIdxKeys.poolKey, cancelledStateKey,
	}
	scriptSuperseded := make([]jobSupersedeScriptMutation, 0, len(superseded))
	for _, mutation := range superseded {
		mutationEntKey, err := EntitySlotKey(domain.KindJob, mutation.ID)
		if err != nil {
			return nil, false, "", nil, err
		}
		mutationConcurrencyKey, _, supIdxKeys, err := s.store.jobExistingConcurrencyAndIndexes(ctx, mutationEntKey)
		if err != nil {
			return nil, false, "", nil, err
		}
		keys = append(keys, mutationEntKey, mutationConcurrencyKey, supIdxKeys.prKey, supIdxKeys.dedupeKey, supIdxKeys.stateKey)
		scriptSuperseded = append(scriptSuperseded, jobSupersedeScriptMutation{
			ID:              mutation.ID,
			IfMatch:         mutation.IfMatch,
			TenantID:        mutation.TenantID,
			Payload:         mutation.Payload,
			ConcGroupMember: supIdxKeys.concGroupMember,
		})
	}
	barrierKey, _, err := pullRequestAdmissionBarrierScriptKey(payload)
	if err != nil {
		return nil, false, "", nil, err
	}
	keys = append(keys, barrierKey)
	return keys, concurrencyEnabled, newIdxKeys.concGroupMember, scriptSuperseded, nil
}

// CreateJobAdmission atomically admits a Job under tenant quota counters,
// creates its entity and cancels every non-terminal superseded job in one transition.
func (s *jobAdmissionStore) CreateJobAdmission(ctx context.Context, payload json.RawMessage, tenantID, admissionClass string, maxQueued, maxActive int64, superseded []JobSupersedeMutation) error {
	if tenantID == "" || admissionClass == "" || maxQueued < 0 || maxActive < 0 {
		return ErrBadInput
	}
	id, err := extractPayloadID(payload)
	if err != nil {
		return err
	}
	if err := validateJobSupersedeMutations(tenantID, id, superseded); err != nil {
		return err
	}
	keys, concurrencyEnabled, concGroupMember, scriptSuperseded, err := s.store.jobAdmissionScriptInputs(ctx, id, payload, superseded)
	if err != nil {
		return err
	}
	supersededJSON, err := json.Marshal(scriptSuperseded)
	if err != nil {
		return fmt.Errorf("%w: encode supersede mutations: %w", ErrBadInput, err)
	}
	_, err = s.store.pin.Run(ctx, ControlJobAdmissionCreate,
		keys,
		[]any{s.store.nowMs(), id, string(payload), tenantID, admissionClass, maxQueued, maxActive, string(supersededJSON), concurrencyScriptFlag(concurrencyEnabled), concGroupMember},
		s.store.writePin)
	return translateControl(err)
}

// SaveJobAdmission atomically saves a Job and moves its tenant admission counters.
func (s *jobAdmissionStore) SaveJobAdmission(ctx context.Context, payload json.RawMessage, ifMatch int64, tenantID, oldClass, newClass string) (int64, error) {
	if ifMatch < 1 {
		return 0, ErrPreconditionRequired
	}
	if tenantID == "" || oldClass == "" || newClass == "" {
		return 0, ErrBadInput
	}
	id, err := extractPayloadID(payload)
	if err != nil {
		return 0, err
	}
	entKey, err := EntitySlotKey(domain.KindJob, id)
	if err != nil {
		return 0, err
	}
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		return 0, err
	}
	concurrencyKey, concurrencyEnabled, oldIdxKeys, err := s.store.jobExistingConcurrencyAndIndexes(ctx, entKey)
	if err != nil {
		return 0, err
	}
	newIdxKeys, err := jobSecondaryIndexKeysFromPayload(payload)
	if err != nil {
		return 0, err
	}
	downKey, err := JobDepsDownstreamKey(id)
	if err != nil {
		return 0, err
	}
	concMember := oldIdxKeys.concGroupMember
	if concMember == "" {
		concMember = newIdxKeys.concGroupMember
	}
	reply, err := s.store.pin.Run(ctx, ControlJobSave,
		[]string{
			entKey, idxKey, JobAdmissionCountersKey(), JobAdmissionMembersKey(),
			concurrencyKey, JobConcurrencyQueuedIndexKey(),
			oldIdxKeys.prKey, newIdxKeys.prKey, oldIdxKeys.dedupeKey, newIdxKeys.dedupeKey,
			oldIdxKeys.stateKey, newIdxKeys.stateKey, oldIdxKeys.tenantKey, newIdxKeys.tenantKey,
			oldIdxKeys.repoKey, newIdxKeys.repoKey, oldIdxKeys.poolKey, newIdxKeys.poolKey,
			downKey, JobDepsDirtyIndexKey(),
		},
		[]any{s.store.nowMs(), id, ifMatch, string(payload), tenantID, oldClass, newClass, concurrencyScriptFlag(concurrencyEnabled), concMember},
		s.store.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	return int64Reply(reply)
}

func jobAdmissionJournalKeys(id string) ([]string, error) {
	entKey, err := EntitySlotKey(domain.KindJob, id)
	if err != nil {
		return nil, err
	}
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		return nil, err
	}
	itemsKey, err := EntityOutboxItemsKey(domain.KindJob)
	if err != nil {
		return nil, err
	}
	pendingKey, err := EntityOutboxPendingKey(domain.KindJob)
	if err != nil {
		return nil, err
	}
	expiresKey, err := EntityOutboxExpiresKey(domain.KindJob)
	if err != nil {
		return nil, err
	}
	metaKey, err := EntityOutboxMetaKey(domain.KindJob)
	if err != nil {
		return nil, err
	}
	return []string{entKey, idxKey, JobAdmissionCountersKey(), JobAdmissionMembersKey(), itemsKey, pendingKey, expiresKey, metaKey}, nil
}

func validateSaveJobAdmissionWithJournalInput(ifMatch int64, tenantID, oldClass, newClass, mutationID string, journal json.RawMessage, journalTTL time.Duration) error {
	if ifMatch < 1 {
		return ErrPreconditionRequired
	}
	if ifMatch == math.MaxInt64 {
		return fmt.Errorf("%w: revision overflow", ErrBadInput)
	}
	if tenantID == "" || oldClass == "" || newClass == "" || mutationID == "" || len(journal) == 0 || journalTTL < time.Millisecond {
		return ErrBadInput
	}
	return nil
}

// SaveJobAdmissionWithJournal atomically saves a Job, moves tenant admission counters, and writes its mutation journal.
func (s *jobAdmissionStore) SaveJobAdmissionWithJournal(ctx context.Context, payload json.RawMessage, ifMatch int64, tenantID, oldClass, newClass, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) (int64, error) {
	if err := validateSaveJobAdmissionWithJournalInput(ifMatch, tenantID, oldClass, newClass, mutationID, journal, journalTTL); err != nil {
		return 0, err
	}
	id, err := extractPayloadID(payload)
	if err != nil {
		return 0, err
	}
	keys, err := jobAdmissionJournalKeys(id)
	if err != nil {
		return 0, err
	}
	concurrencyKey, concurrencyEnabled, oldIdxKeys, err := s.store.jobExistingConcurrencyAndIndexes(ctx, keys[0])
	if err != nil {
		return 0, err
	}
	newIdxKeys, err := jobSecondaryIndexKeysFromPayload(payload)
	if err != nil {
		return 0, err
	}
	downKey, err := JobDepsDownstreamKey(id)
	if err != nil {
		return 0, err
	}
	concMember := oldIdxKeys.concGroupMember
	if concMember == "" {
		concMember = newIdxKeys.concGroupMember
	}
	keys = append(keys,
		concurrencyKey, JobConcurrencyQueuedIndexKey(),
		oldIdxKeys.prKey, newIdxKeys.prKey, oldIdxKeys.dedupeKey, newIdxKeys.dedupeKey,
		oldIdxKeys.stateKey, newIdxKeys.stateKey, oldIdxKeys.tenantKey, newIdxKeys.tenantKey,
		oldIdxKeys.repoKey, newIdxKeys.repoKey, oldIdxKeys.poolKey, newIdxKeys.poolKey,
		downKey, JobDepsDirtyIndexKey(),
	)
	reply, err := s.store.pin.Run(ctx, ControlJobSaveJournal,
		keys,
		[]any{s.store.nowMs(), id, ifMatch, string(payload), tenantID, oldClass, newClass, mutationID, string(journal), journalTTL.Milliseconds(), lifecycle, concurrencyScriptFlag(concurrencyEnabled), concMember},
		s.store.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	return int64Reply(reply)
}

// RemoveJobAdmissionWithJournal atomically deletes a Job, releases admission, and writes its mutation journal.
func (s *jobAdmissionStore) RemoveJobAdmissionWithJournal(ctx context.Context, id string, ifMatch int64, tenantID, oldClass, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) error {
	if ifMatch < 1 {
		return ErrPreconditionRequired
	}
	if tenantID == "" || oldClass == "" || mutationID == "" || len(journal) == 0 || journalTTL < time.Millisecond {
		return ErrBadInput
	}
	keys, err := jobAdmissionJournalKeys(id)
	if err != nil {
		return err
	}
	concurrencyKey, concurrencyEnabled, oldIdxKeys, err := s.store.jobExistingConcurrencyAndIndexes(ctx, keys[0])
	if err != nil {
		return err
	}
	downKey, err := JobDepsDownstreamKey(id)
	if err != nil {
		return err
	}
	keys = append(keys,
		concurrencyKey, JobConcurrencyQueuedIndexKey(), oldIdxKeys.prKey, oldIdxKeys.dedupeKey,
		oldIdxKeys.stateKey, oldIdxKeys.tenantKey, oldIdxKeys.repoKey, oldIdxKeys.poolKey,
		downKey, JobDepsDirtyIndexKey(),
	)
	_, err = s.store.pin.Run(ctx, ControlJobRemoveJournal,
		keys,
		[]any{id, ifMatch, tenantID, oldClass, s.store.nowMs(), mutationID, string(journal), journalTTL.Milliseconds(), lifecycle, concurrencyScriptFlag(concurrencyEnabled), oldIdxKeys.concGroupMember},
		s.store.writePin)
	return translateControl(err)
}

// RemoveJobAdmission atomically deletes a Job and releases its tenant admission counter.
func (s *jobAdmissionStore) RemoveJobAdmission(ctx context.Context, id string, ifMatch int64, tenantID, oldClass string) error {
	if ifMatch < 1 {
		return ErrPreconditionRequired
	}
	if tenantID == "" || oldClass == "" {
		return ErrBadInput
	}
	entKey, err := EntitySlotKey(domain.KindJob, id)
	if err != nil {
		return err
	}
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		return err
	}
	concurrencyKey, concurrencyEnabled, oldIdxKeys, err := s.store.jobExistingConcurrencyAndIndexes(ctx, entKey)
	if err != nil {
		return err
	}
	downKey, err := JobDepsDownstreamKey(id)
	if err != nil {
		return err
	}
	_, err = s.store.pin.Run(ctx, ControlJobRemove,
		[]string{
			entKey, idxKey, JobAdmissionCountersKey(), JobAdmissionMembersKey(),
			concurrencyKey, JobConcurrencyQueuedIndexKey(), oldIdxKeys.prKey, oldIdxKeys.dedupeKey,
			oldIdxKeys.stateKey, oldIdxKeys.tenantKey, oldIdxKeys.repoKey, oldIdxKeys.poolKey,
			downKey, JobDepsDirtyIndexKey(),
		},
		[]any{id, ifMatch, tenantID, oldClass, concurrencyScriptFlag(concurrencyEnabled), oldIdxKeys.concGroupMember},
		s.store.writePin)
	return translateControl(err)
}
