package redisstore

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type storedSyncProposal struct {
	Proposal domain.SyncProposal  `json:"proposal"`
	State    domain.ProposalState `json:"state"`
}

// CreateSyncProposal stores a new SyncProposal and its internal FSM state.
func (s *EntityStore) CreateSyncProposal(ctx context.Context, p domain.SyncProposal) error {
	docKey, err := SyncProposalDocKey(p.ID)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(storedSyncProposal{Proposal: p, State: p.State})
	if err != nil {
		return err
	}
	return s.createDoc(ctx, docKey, SyncProposalIndexKey(), p.ID, raw)
}

// LoadSyncProposal loads a SyncProposal with its persisted ProposalState and revision.
func (s *EntityStore) LoadSyncProposal(ctx context.Context, id string) (domain.SyncProposal, int64, error) {
	docKey, err := SyncProposalDocKey(id)
	if err != nil {
		return domain.SyncProposal{}, 0, err
	}
	raw, rev, err := s.loadDoc(ctx, docKey)
	if err != nil {
		return domain.SyncProposal{}, 0, err
	}
	var env storedSyncProposal
	if err := json.Unmarshal(raw, &env); err != nil {
		return domain.SyncProposal{}, 0, err
	}
	env.Proposal.State = env.State
	return env.Proposal, rev, nil
}

// SaveSyncProposal updates a SyncProposal with If-Match CAS.
func (s *EntityStore) SaveSyncProposal(ctx context.Context, p domain.SyncProposal, ifMatch int64) (int64, error) {
	if ifMatch < 1 {
		return 0, ErrPreconditionRequired
	}
	docKey, err := SyncProposalDocKey(p.ID)
	if err != nil {
		return 0, err
	}
	raw, err := json.Marshal(storedSyncProposal{Proposal: p, State: p.State})
	if err != nil {
		return 0, err
	}
	return s.saveDoc(ctx, docKey, SyncProposalIndexKey(), p.ID, ifMatch, raw)
}

type configRevisionDocument struct {
	Kind        string `json:"kind"`
	ImportToken string `json:"import_token,omitempty"`
}

// LoadConfigRevision returns the stored ConfigBundle revision and import-saga ownership token, or ErrNotFound.
func (s *EntityStore) LoadConfigRevision(ctx context.Context) (int64, string, error) {
	raw, rev, err := s.loadDoc(ctx, ConfigRevisionKey())
	if err != nil {
		return 0, "", err
	}
	var doc configRevisionDocument
	if err := json.Unmarshal(raw, &doc); err != nil {
		return 0, "", fmt.Errorf("redisstore: decode config revision: %w", err)
	}
	return rev, doc.ImportToken, nil
}

// InitConfigRevision creates the ConfigBundle revision record at revision 1.
func (s *EntityStore) InitConfigRevision(ctx context.Context) error {
	return s.createDoc(ctx, ConfigRevisionKey(), ConfigRevisionIndexKey(), "rev", json.RawMessage(`{"kind":"config_revision"}`))
}

// BumpConfigRevision atomically advances ConfigBundle revision from ifMatch to ifMatch+1.
// importToken records which import saga performed the bump so Phase-2 recovery
// cannot mistake a concurrent writer's revision for its own partial write.
func (s *EntityStore) BumpConfigRevision(ctx context.Context, ifMatch int64, importToken string) (int64, error) {
	if ifMatch < 1 {
		return 0, ErrPreconditionRequired
	}
	raw, err := json.Marshal(configRevisionDocument{Kind: "config_revision", ImportToken: importToken})
	if err != nil {
		return 0, err
	}
	return s.saveDoc(ctx, ConfigRevisionKey(), ConfigRevisionIndexKey(), "rev", ifMatch, raw)
}

// --- Pool & Budget Projections ---

// SyncPoolSystem atomically projects the dispatch-admission view of a System
// into its pool slot. The control plane uses this complete projection so offer_attempt can compare and act
// against the same admission facts the scheduler used.
func (s *EntityStore) SyncPoolSystem(ctx context.Context, sys domain.System, entityRev int64) error {
	key, err := PoolSystemKey(sys.PoolID, sys.ID)
	if err != nil {
		return err
	}
	if sys.Status == "" || entityRev < 1 || sys.MaxConcurrency < 1 || sys.Resources.CPUMillis < 1 || sys.Resources.MemoryBytes < 1 {
		return ErrBadInput
	}
	disk := int64(0)
	if sys.Resources.DiskBytes != nil {
		if *sys.Resources.DiskBytes < 0 {
			return ErrBadInput
		}
		disk = *sys.Resources.DiskBytes
	}
	args := make([]any, 0, 10+len(sys.HandoffModes)+len(sys.SupportedIsolation)+len(sys.Capabilities))
	args = append(args, string(sys.Status), entityRev, sys.MaxConcurrency, sys.Resources.CPUMillis, sys.Resources.MemoryBytes, disk, len(sys.HandoffModes))
	for _, mode := range sys.HandoffModes {
		if mode == "" {
			return ErrBadInput
		}
		args = append(args, string(mode))
	}
	args = append(args, len(sys.SupportedIsolation))
	for _, isolation := range sys.SupportedIsolation {
		if isolation == "" {
			return ErrBadInput
		}
		args = append(args, isolation)
	}
	args = append(args, len(sys.Capabilities))
	for _, capability := range sys.Capabilities {
		if capability == "" {
			return ErrBadInput
		}
		args = append(args, capability)
	}
	_, err = s.pin.Run(ctx, ControlPoolSyncSys, []string{key}, args, s.writePin)
	return translateControl(err)
}

// ReserveBudget atomically reserves estimated units against {bud:<bid>}.
// The caller's validated absolute expiresAtMs is authoritative: translate it
// to the script's relative TTL on the store clock so the stored expiry is
// exactly that value instead of an independently derived one.
func (s *EntityStore) ReserveBudget(ctx context.Context, budgetID, reservationID string, estimatedUnits, expiresAtMs int64) (int64, int64, error) {
	if estimatedUnits < 1 || estimatedUnits > 1<<53-1 {
		return 0, 0, ErrBadEstimate
	}
	if reservationID == "" || expiresAtMs < 1 {
		return 0, 0, ErrBadInput
	}
	keys, err := budgetKeys(budgetID)
	if err != nil {
		return 0, 0, err
	}
	nowMs := s.nowMs()
	ttlMs := expiresAtMs - nowMs
	if ttlMs < 1 {
		return 0, 0, ErrBadInput
	}
	reply, err := s.pin.Run(ctx, BudgetReserve, keys[:], []any{nowMs, ttlMs, reservationID, estimatedUnits}, s.writePin)
	if err != nil {
		return 0, 0, translateControl(err)
	}
	reserved, err := int64At(reply, 0)
	if err != nil {
		return 0, 0, err
	}
	remaining, err := int64At(reply, 1)
	if err != nil {
		return 0, 0, err
	}
	return reserved, remaining, nil
}

// ReleaseBudget idempotently releases a live reservation and reports whether
// one existed. A false result is not an error: crash recovery can safely retry.
func (s *EntityStore) ReleaseBudget(ctx context.Context, budgetID, reservationID string) (bool, error) {
	if reservationID == "" {
		return false, ErrBadInput
	}
	keys, err := budgetKeys(budgetID)
	if err != nil {
		return false, err
	}
	reply, err := s.pin.Run(ctx, BudgetRelease, keys[:], []any{reservationID}, s.writePin)
	if err != nil {
		return false, translateControl(err)
	}
	released, err := int64Reply(reply)
	return released == 1, err
}

// SettleBudget converts a reservation into actual spend. The returned applied
// flag is false for an idempotent replay already present in the settled hash.
func (s *EntityStore) SettleBudget(ctx context.Context, budgetID, reservationID string, actualUnits int64) (bool, int64, error) {
	if actualUnits < 0 || actualUnits > 1<<53-1 {
		return false, 0, ErrBadActual
	}
	if reservationID == "" {
		return false, 0, ErrBadInput
	}
	keys, err := budgetKeys(budgetID)
	if err != nil {
		return false, 0, err
	}
	reply, err := s.pin.Run(ctx, BudgetSettle, keys[:], []any{reservationID, actualUnits}, s.writePin)
	if err != nil {
		return false, 0, translateControl(err)
	}
	applied, err := int64At(reply, 0)
	if err != nil {
		return false, 0, err
	}
	spent, err := int64At(reply, 2)
	if err != nil {
		return false, 0, err
	}
	return applied == 1, spent, nil
}

// SyncBudgetLimit projects a Budget's limit into {bud:<bid>}.
func (s *EntityStore) SyncBudgetLimit(ctx context.Context, budgetID string, limit, entityRev int64) error {
	key, err := BudgetKey(budgetID)
	if err != nil {
		return err
	}
	if limit < 1 || entityRev < 1 {
		return ErrBadInput
	}
	_, err = s.pin.Run(ctx, ControlBudgetSync, []string{key}, []any{limit, entityRev}, s.writePin)
	return translateControl(err)
}

// MarkPoolJobMeta records the Phase 2 job marker {pool:<pid>}:job:<jid>:meta.
func (s *EntityStore) MarkPoolJobMeta(ctx context.Context, poolID, jobID string) error {
	key, err := PoolJobMetaKey(poolID, jobID)
	if err != nil {
		return err
	}
	_, err = s.pin.Run(ctx, ControlPoolJobMeta, []string{key}, []any{s.nowMs(), jobID}, s.writePin)
	return translateControl(err)
}

// HasPoolJobMeta reports whether {pool:<pid>}:job:<jid>:meta exists.
func (s *EntityStore) HasPoolJobMeta(ctx context.Context, poolID, jobID string) (bool, error) {
	key, err := PoolJobMetaKey(poolID, jobID)
	if err != nil {
		return false, err
	}
	c, err := s.pin.Cmdable(ctx, key)
	if err != nil {
		return false, err
	}
	n, err := c.Exists(ctx, key).Result()
	if err != nil {
		return false, fmt.Errorf("redisstore: exists %q: %w", key, err)
	}
	return n > 0, nil
}
