package redisstore

import (
	"context"
	"encoding/json"
)

// Minimal test-only hooks for package redisstore_test files that exercise
// unexported helpers without widening the production API.

// NewClusterPinWithResolver constructs a ClusterPin backed by a custom MasterResolver for tests.
func NewClusterPinWithResolver(r MasterResolver) *ClusterPin {
	return &ClusterPin{resolver: r}
}

// ScriptConnForTest aliases the unexported scriptConn interface for unit tests.
type ScriptConnForTest = scriptConn

// TranslateForTest exposes translate for unit tests.
func TranslateForTest(err error) error { return translate(err) }

// EvalShaReloadForTest exposes evalShaReload for unit tests.
func EvalShaReloadForTest(ctx context.Context, conn ScriptConnForTest, script *Script, keys []string, args []any) (any, error) {
	return evalShaReload(ctx, conn, script, keys, args)
}

// RunPinnedForTest exposes runPinned for unit tests.
func RunPinnedForTest(ctx context.Context, conn ScriptConnForTest, script *Script, keys []string, args []any, pin Pin) (any, error) {
	return runPinned(ctx, conn, script, keys, args, pin)
}

// Int64AtForTest exposes int64At for unit tests.
func Int64AtForTest(v any, idx int) (int64, error) { return int64At(v, idx) }

// Int64ReplyForTest exposes int64Reply for unit tests.
func Int64ReplyForTest(v any) (int64, error) { return int64Reply(v) }

// ValidateOfferAttemptInputForTest exposes validateOfferAttemptInput for unit tests.
func ValidateOfferAttemptInputForTest(in OfferAttemptInput) (int64, error) {
	return validateOfferAttemptInput(in)
}

// ParseOfferedAttemptForTest exposes parseOfferedAttempt for unit tests.
func ParseOfferedAttemptForTest(reply any) (OfferedAttempt, error) {
	return parseOfferedAttempt(reply)
}

// PoolKeysForTest exposes poolKeys for unit tests.
func PoolKeysForTest(poolID, sysID, attemptID string) (ctr, sys, att, leases string, err error) {
	return poolKeys(poolID, sysID, attemptID)
}

// ScanBatchCountForTest exposes scanBatchCount for unit tests.
func ScanBatchCountForTest(limit int) (int64, error) { return scanBatchCount(limit) }

// LegacyJobConcurrencyKeyForIdentityForTest exposes legacyJobConcurrencyKeyForIdentity for unit tests.
func LegacyJobConcurrencyKeyForIdentityForTest(repo, group string) (string, error) {
	return legacyJobConcurrencyKeyForIdentity(repo, group)
}

// JobConcurrencyKeyForIdentityForTest exposes jobConcurrencyKeyForIdentity for unit tests.
func JobConcurrencyKeyForIdentityForTest(repositoryID int64, group string) (string, error) {
	return jobConcurrencyKeyForIdentity(repositoryID, group)
}

// JobConcurrencyScriptKeyForTest exposes jobConcurrencyScriptKey for unit tests.
func JobConcurrencyScriptKeyForTest(payload json.RawMessage) (string, bool, error) {
	return jobConcurrencyScriptKey(payload)
}

// JobConcurrencyScriptKeyForAdmissionForTest exposes jobConcurrencyScriptKeyForAdmission for unit tests.
func JobConcurrencyScriptKeyForAdmissionForTest(payload json.RawMessage) (string, bool, error) {
	return jobConcurrencyScriptKeyForAdmission(payload)
}

// DecodeJobConcurrencyPendingForTest exposes decodeJobConcurrencyPending for unit tests.
func DecodeJobConcurrencyPendingForTest(raw string) ([]JobConcurrencyPendingEntry, error) {
	return decodeJobConcurrencyPending(raw)
}

// ValidateJobSupersedeMutationsForTest exposes validateJobSupersedeMutations for unit tests.
func ValidateJobSupersedeMutationsForTest(tenantID, admittedID string, mutations []JobSupersedeMutation) error {
	return validateJobSupersedeMutations(tenantID, admittedID, mutations)
}

// PullRequestAdmissionBarrierScriptKeyForTest exposes pullRequestAdmissionBarrierScriptKey for unit tests.
func PullRequestAdmissionBarrierScriptKeyForTest(payload json.RawMessage) (string, bool, error) {
	return pullRequestAdmissionBarrierScriptKey(payload)
}

// EntityStorePinForTest exposes an EntityStore's SlotClientProvider for unit tests.
func EntityStorePinForTest(s *EntityStore) SlotClientProvider { return s.pin }

// JobConcurrencyKeyForExistingForTest exposes jobConcurrencyKeyForExisting for unit tests.
func JobConcurrencyKeyForExistingForTest(ctx context.Context, s *EntityStore, entKey string) (string, bool, error) {
	return s.jobConcurrencyKeyForExisting(ctx, entKey)
}

// JobAdmissionScriptKeysForTest exposes jobAdmissionScriptKeys for unit tests.
func JobAdmissionScriptKeysForTest(ctx context.Context, s *EntityStore, id string, payload json.RawMessage, superseded []JobSupersedeMutation) ([]string, bool, error) {
	return s.jobAdmissionScriptKeys(ctx, id, payload, superseded)
}
