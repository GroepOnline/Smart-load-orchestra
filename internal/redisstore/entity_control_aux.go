package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// --- Auxiliary Control Plane Storage ---

// LoadRuleOrder returns the singleton RuleOrder JSON and its revision.
func (s *EntityStore) LoadRuleOrder(ctx context.Context) (json.RawMessage, int64, error) {
	return s.loadDoc(ctx, RuleOrderSlotKey())
}

// CreateRuleOrder initializes the singleton RuleOrder document (revision 1).
func (s *EntityStore) CreateRuleOrder(ctx context.Context, payload json.RawMessage) error {
	return s.createDoc(ctx, RuleOrderSlotKey(), RuleOrderIndexKey(), "order", payload)
}

// SaveRuleOrder updates the singleton RuleOrder document with If-Match CAS.
func (s *EntityStore) SaveRuleOrder(ctx context.Context, payload json.RawMessage, ifMatch int64) (int64, error) {
	if ifMatch < 1 {
		return 0, ErrPreconditionRequired
	}
	return s.saveDoc(ctx, RuleOrderSlotKey(), RuleOrderIndexKey(), "order", ifMatch, payload)
}

// RecordRuleVersion stores an immutable revision snapshot for ruleID.
func (s *EntityStore) RecordRuleVersion(ctx context.Context, ruleID string, rev int64, payload json.RawMessage) error {
	if err := checkID("rule", ruleID); err != nil {
		return err
	}
	verKey, err := RuleVersionKey(ruleID, rev)
	if err != nil {
		return err
	}
	idxKey, err := RuleVersionIndexKey(ruleID)
	if err != nil {
		return err
	}
	_, err = s.pin.Run(ctx, ControlRuleVersionPut,
		[]string{verKey, idxKey},
		[]any{s.nowMs(), rev, string(payload)},
		s.writePin)
	return translateControl(err)
}

// GetRuleVersion loads a single historical revision of ruleID.
func (s *EntityStore) GetRuleVersion(ctx context.Context, ruleID string, rev int64) (json.RawMessage, error) {
	if err := checkID("rule", ruleID); err != nil {
		return nil, err
	}
	verKey, err := RuleVersionKey(ruleID, rev)
	if err != nil {
		return nil, err
	}
	c, err := s.pin.Cmdable(ctx, verKey)
	if err != nil {
		return nil, err
	}
	val, err := c.HGet(ctx, verKey, "payload").Result()
	if errors.Is(err, redis.Nil) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("redisstore: get rule version %q rev %d: %w", ruleID, rev, err)
	}
	return json.RawMessage(val), nil
}

func scanBatchCount(limit int) (int64, error) {
	if limit < 1 || limit == math.MaxInt {
		return 0, ErrBadInput
	}
	return int64(limit + 1), nil
}

// ListRuleVersions returns historical revisions of ruleID in ascending revision order.
func (s *EntityStore) ListRuleVersions(ctx context.Context, ruleID, cursor string, limit int) ([]json.RawMessage, string, error) {
	batch, err := scanBatchCount(limit)
	if err != nil {
		return nil, "", err
	}
	minScore := "-inf"
	if cursor != "" {
		rev, err := strconv.ParseInt(cursor, 10, 64)
		if err != nil || rev < 1 {
			return nil, "", fmt.Errorf("%w: invalid rule version cursor %q", ErrBadInput, cursor)
		}
		minScore = "(" + strconv.FormatInt(rev, 10)
	}
	idxKey, err := RuleVersionIndexKey(ruleID)
	if err != nil {
		return nil, "", err
	}
	c, err := s.pin.Cmdable(ctx, idxKey)
	if err != nil {
		return nil, "", err
	}
	revs, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
		Key:     idxKey,
		Start:   minScore,
		Stop:    "+inf",
		ByScore: true,
		Count:   batch,
	}).Result()
	if err != nil {
		return nil, "", fmt.Errorf("redisstore: list rule versions %q: %w", ruleID, err)
	}
	items := make([]json.RawMessage, 0, min(limit, len(revs)))
	var next string
	var lastRev string
	for _, r := range revs {
		revNum, err := strconv.ParseInt(r, 10, 64)
		if err != nil {
			continue
		}
		raw, err := s.GetRuleVersion(ctx, ruleID, revNum)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, "", err
		}
		if len(items) == limit {
			next = lastRev
			break
		}
		items = append(items, raw)
		lastRev = r
	}
	return items, next, nil
}

// LoadSchema loads a stored schema document and revision for kind.
func (s *EntityStore) LoadSchema(ctx context.Context, kind domain.EntityKind) (json.RawMessage, int64, error) {
	docKey, err := SchemaDocKey(kind)
	if err != nil {
		return nil, 0, err
	}
	return s.loadDoc(ctx, docKey)
}

// CreateSchema stores a new schema document (If-None-Match: *).
func (s *EntityStore) CreateSchema(ctx context.Context, kind domain.EntityKind, payload json.RawMessage) error {
	docKey, err := SchemaDocKey(kind)
	if err != nil {
		return err
	}
	return s.createDoc(ctx, docKey, SchemaIndexKey(), string(kind), payload)
}

// SaveSchema updates an existing schema document with If-Match CAS.
func (s *EntityStore) SaveSchema(ctx context.Context, kind domain.EntityKind, payload json.RawMessage, ifMatch int64) (int64, error) {
	if ifMatch < 1 {
		return 0, ErrPreconditionRequired
	}
	docKey, err := SchemaDocKey(kind)
	if err != nil {
		return 0, err
	}
	return s.saveDoc(ctx, docKey, SchemaIndexKey(), string(kind), ifMatch, payload)
}

// RemoveSchema deletes a stored schema document with If-Match CAS.
func (s *EntityStore) RemoveSchema(ctx context.Context, kind domain.EntityKind, ifMatch int64) error {
	if ifMatch < 1 {
		return ErrPreconditionRequired
	}
	docKey, err := SchemaDocKey(kind)
	if err != nil {
		return err
	}
	return s.removeDoc(ctx, docKey, SchemaIndexKey(), string(kind), ifMatch)
}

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
