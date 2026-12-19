package redisstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func legacyJobConcurrencyKeyForIdentity(repo, group string) (string, error) {
	base, err := TenantKey("ctl-job")
	if err != nil {
		return "", err
	}
	if repo == "" || len(repo) > 256 || strings.TrimSpace(repo) != repo || group == "" || len(group) > 256 || strings.TrimSpace(group) != group {
		return "", fmt.Errorf("%w: malformed legacy workflow concurrency identity", ErrBadInput)
	}
	for _, r := range group {
		if r < 0x20 || r > 0x7e {
			return "", fmt.Errorf("%w: malformed workflow concurrency group", ErrBadInput)
		}
	}
	sum := sha256.Sum256([]byte(strings.ToLower(repo) + "\x00" + strings.ToLower(group)))
	return base + ":conc:" + hex.EncodeToString(sum[:]), nil
}

func jobConcurrencyKeyForIdentity(repositoryID int64, group string) (string, error) {
	base, err := TenantKey("ctl-job")
	if err != nil {
		return "", err
	}
	if repositoryID <= 0 || repositoryID > 9007199254740991 || group == "" || len(group) > 256 || strings.TrimSpace(group) != group {
		return "", fmt.Errorf("%w: malformed workflow concurrency identity", ErrBadInput)
	}
	for _, r := range group {
		if r < 0x20 || r > 0x7e {
			return "", fmt.Errorf("%w: malformed workflow concurrency group", ErrBadInput)
		}
	}
	sum := sha256.Sum256([]byte("repository-id:" + strconv.FormatInt(repositoryID, 10) + "\x00" + strings.ToLower(group)))
	return base + ":conc:" + hex.EncodeToString(sum[:]), nil
}

func jobConcurrencyScriptKey(payload json.RawMessage) (string, bool, error) {
	return jobConcurrencyScriptKeyMode(payload, false)
}

func jobConcurrencyScriptKeyForAdmission(payload json.RawMessage) (string, bool, error) {
	return jobConcurrencyScriptKeyMode(payload, true)
}

func jobConcurrencyScriptKeyMode(payload json.RawMessage, admission bool) (string, bool, error) {
	base, err := TenantKey("ctl-job")
	if err != nil {
		return "", false, err
	}
	noop := base + ":conc:none"
	var job domain.Job
	if err := json.Unmarshal(payload, &job); err != nil {
		return "", false, fmt.Errorf("%w: decode job concurrency payload: %v", ErrBadInput, err)
	}
	if job.Impact == nil || job.Impact.SourceEvent == nil || job.Impact.SourceEvent.Concurrency == nil {
		return noop, false, nil
	}
	if job.Impact.RepositoryID < 0 || job.Impact.RepositoryID > 9007199254740991 {
		return "", false, fmt.Errorf("%w: malformed workflow concurrency repository identity", ErrBadInput)
	}
	if job.Impact.RepositoryID == 0 {
		if admission {
			return "", false, fmt.Errorf("%w: workflow concurrency admission requires exact repository identity", ErrBadInput)
		}
		key, err := legacyJobConcurrencyKeyForIdentity(job.Impact.Repo, job.Impact.SourceEvent.Concurrency.Group)
		if err != nil {
			return "", false, err
		}
		return key, true, nil
	}
	key, err := jobConcurrencyKeyForIdentity(job.Impact.RepositoryID, job.Impact.SourceEvent.Concurrency.Group)
	if err != nil {
		return "", false, err
	}
	return key, true, nil
}

// JobConcurrencyPendingEntry is one FIFO waiting occupant of a workflow
// concurrency group. The ordering is maintained atomically inside the control
// slot; external callers must treat it as read-only evidence.
type JobConcurrencyPendingEntry struct {
	ID      string `json:"id"`
	SinceMS int64  `json:"since_ms"`
}

// JobConcurrencyState is the control-plane occupancy projection for one exact
// GitHub repository id plus case-insensitively normalized workflow concurrency group.
type JobConcurrencyState struct {
	Holder  string
	Pending []JobConcurrencyPendingEntry
}

func decodeJobConcurrencyPending(raw string) ([]JobConcurrencyPendingEntry, error) {
	if raw == "" {
		return []JobConcurrencyPendingEntry{}, nil
	}
	var pending []JobConcurrencyPendingEntry
	if err := json.Unmarshal([]byte(raw), &pending); err != nil {
		return nil, fmt.Errorf("%w: malformed workflow concurrency pending evidence", ErrConcurrencyConflict)
	}
	seen := make(map[string]struct{}, len(pending))
	for _, entry := range pending {
		if entry.ID == "" || entry.SinceMS < 0 || entry.SinceMS > 9007199254740991 {
			return nil, fmt.Errorf("%w: malformed workflow concurrency pending entry", ErrConcurrencyConflict)
		}
		if _, duplicate := seen[entry.ID]; duplicate {
			return nil, fmt.Errorf("%w: workflow concurrency pending evidence contains a duplicate occupant", ErrConcurrencyConflict)
		}
		seen[entry.ID] = struct{}{}
	}
	return pending, nil
}

// JobConcurrencyIdentityActivated reports whether the exact-repository-id
// occupancy cutover is activated. Before activation no id-keyed dispatch may
// run: a pre-identity name-keyed holder is invisible to the id-keyed occupancy,
// so dispatch could otherwise run two jobs of the same repository/group at once.
// The marker is written atomically with durable migration completion by the
// startup migration boundary, after legacy occupancy has been moved or proven
// absent and pre-boundary exact occupancy has been validated.
func (s *EntityStore) JobConcurrencyIdentityActivated(ctx context.Context) (bool, error) {
	base, err := TenantKey("ctl-job")
	if err != nil {
		return false, err
	}
	key := base + ":conc-id-activated"
	c, err := s.pin.Cmdable(ctx, key)
	if err != nil {
		return false, err
	}
	raw, err := c.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("redisstore: read workflow concurrency activation: %w", err)
	}
	return strings.TrimSpace(raw) == "1", nil
}

// LoadJobConcurrencyState reads the durable occupancy state for one workflow
// concurrency group. It is a point-in-time read used to prepare inputs; every
// mutating admission or promotion remains validated atomically inside Lua.
func (s *EntityStore) LoadJobConcurrencyState(ctx context.Context, repositoryID int64, group string) (JobConcurrencyState, error) {
	key, err := jobConcurrencyKeyForIdentity(repositoryID, group)
	if err != nil {
		return JobConcurrencyState{}, err
	}
	c, err := s.pin.Cmdable(ctx, key)
	if err != nil {
		return JobConcurrencyState{}, err
	}
	fields, err := c.HGetAll(ctx, key).Result()
	if err != nil {
		return JobConcurrencyState{}, fmt.Errorf("redisstore: load workflow concurrency state: %w", err)
	}
	pending, err := decodeJobConcurrencyPending(fields["pending"])
	if err != nil {
		return JobConcurrencyState{}, err
	}
	if holder, exists := fields["holder"]; exists && holder == "" {
		return JobConcurrencyState{}, fmt.Errorf("%w: malformed workflow concurrency holder evidence", ErrConcurrencyConflict)
	}
	for _, entry := range pending {
		if entry.ID == fields["holder"] {
			return JobConcurrencyState{}, fmt.Errorf("%w: workflow concurrency holder is also pending", ErrConcurrencyConflict)
		}
	}
	return JobConcurrencyState{Holder: fields["holder"], Pending: pending}, nil
}

// PromoteJobConcurrency atomically moves the oldest pending occupant into the
// active holder position when the group has no active holder.
func (s *EntityStore) PromoteJobConcurrency(ctx context.Context, repositoryID int64, group string) (string, error) {
	concurrencyKey, err := jobConcurrencyKeyForIdentity(repositoryID, group)
	if err != nil {
		return "", err
	}
	concMember, err := JobConcurrencyQueuedMember(repositoryID, group)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		return "", err
	}
	reply, err := s.pin.Run(ctx, ControlJobConcurrencyPromote, []string{idxKey, concurrencyKey, JobConcurrencyQueuedIndexKey()}, []any{concMember}, s.writePin)
	if err != nil {
		return "", translateControl(err)
	}
	promoted, ok := reply.(string)
	if !ok {
		return "", fmt.Errorf("redisstore: malformed workflow concurrency promote reply %T %v", reply, reply)
	}
	return promoted, nil
}

// ReleaseStaleJobConcurrencyHolder atomically clears expectedHolderID when it
// is still the recorded holder (or when the holder field is already absent) for
// (repositoryID, group), promoting the oldest pending occupant if any or
// pruning the idle group from idx:conc_queued.
func (s *EntityStore) ReleaseStaleJobConcurrencyHolder(ctx context.Context, repositoryID int64, group, expectedHolderID string) (string, error) {
	if expectedHolderID == "" {
		return "", ErrBadInput
	}
	concurrencyKey, err := jobConcurrencyKeyForIdentity(repositoryID, group)
	if err != nil {
		return "", err
	}
	concMember, err := JobConcurrencyQueuedMember(repositoryID, group)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		return "", err
	}
	reply, err := s.pin.Run(ctx, ControlJobConcurrencyReleaseHolder, []string{idxKey, concurrencyKey, JobConcurrencyQueuedIndexKey()}, []any{concMember, expectedHolderID}, s.writePin)
	if err != nil {
		return "", translateControl(err)
	}
	promoted, ok := reply.(string)
	if !ok {
		return "", fmt.Errorf("redisstore: malformed workflow concurrency release reply %T %v", reply, reply)
	}
	return promoted, nil
}

func jobConcurrencyStateContains(state JobConcurrencyState, id string) bool {
	if state.Holder == id {
		return true
	}
	for _, entry := range state.Pending {
		if entry.ID == id {
			return true
		}
	}
	return false
}

func (s *EntityStore) jobConcurrencyKeyContains(ctx context.Context, key, id string) (bool, error) {
	c, err := s.pin.Cmdable(ctx, key)
	if err != nil {
		return false, err
	}
	fields, err := c.HGetAll(ctx, key).Result()
	if err != nil {
		return false, fmt.Errorf("redisstore: load workflow concurrency occupant evidence: %w", err)
	}
	pending, err := decodeJobConcurrencyPending(fields["pending"])
	if err != nil {
		return false, err
	}
	if holder, exists := fields["holder"]; exists && holder == "" {
		return false, fmt.Errorf("%w: malformed workflow concurrency holder evidence", ErrConcurrencyConflict)
	}
	return jobConcurrencyStateContains(JobConcurrencyState{Holder: fields["holder"], Pending: pending}, id), nil
}

func (s *EntityStore) jobConcurrencyKeyFromPayload(ctx context.Context, payload json.RawMessage) (string, bool, error) {
	canonicalKey, enabled, err := jobConcurrencyScriptKey(payload)
	if err != nil || !enabled {
		return canonicalKey, enabled, err
	}
	var job domain.Job
	if err := json.Unmarshal(payload, &job); err != nil {
		return "", false, fmt.Errorf("%w: decode job concurrency payload: %v", ErrBadInput, err)
	}
	if job.Impact.RepositoryID == 0 {
		return canonicalKey, true, nil
	}
	legacyKey, err := legacyJobConcurrencyKeyForIdentity(job.Impact.Repo, job.Impact.SourceEvent.Concurrency.Group)
	if err != nil {
		return "", false, err
	}
	// Occupancy does not move between the exact (canonicalKey) and legacy
	// (legacyKey) namespaces during normal lifecycle execution; the startup
	// migration is the only move and it closes lifecycle traffic while it runs.
	// This read therefore selects whichever namespace currently holds the job
	// (returning legacyKey when only legacyMember is true so pre-migration
	// occupants release from their legacy key, canonicalKey otherwise, and
	// ErrConcurrencyConflict if present in both), while the release mutation
	// itself remains atomic in Lua.
	exactMember, err := s.jobConcurrencyKeyContains(ctx, canonicalKey, job.ID)
	if err != nil {
		return "", false, err
	}
	legacyMember, err := s.jobConcurrencyKeyContains(ctx, legacyKey, job.ID)
	if err != nil {
		return "", false, err
	}
	if exactMember && legacyMember {
		return "", false, fmt.Errorf("%w: workflow concurrency occupant exists in exact and legacy keys", ErrConcurrencyConflict)
	}
	if legacyMember {
		return legacyKey, true, nil
	}
	return canonicalKey, true, nil
}

func concurrencyScriptFlag(enabled bool) string {
	if enabled {
		return "1"
	}
	return ""
}

func pullRequestAdmissionBarrierScriptKey(payload json.RawMessage) (string, bool, error) {
	base, err := TenantKey("ctl-job")
	if err != nil {
		return "", false, err
	}
	noop := base + ":pr-cancel:none"
	var job domain.Job
	if err := json.Unmarshal(payload, &job); err != nil {
		return "", false, fmt.Errorf("%w: decode pull-request admission payload: %v", ErrBadInput, err)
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
