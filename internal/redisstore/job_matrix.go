package redisstore

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// JobMatrixActiveIndexKey returns the same-slot sorted set tracking active
// matrix groups that require fail_fast or max_parallel reconciliation.
func JobMatrixActiveIndexKey() string { return "{tenant:ctl-job}:idx:matrix_active" }

// JobMatrixGroupKey returns the same-slot hash key
// "{tenant:ctl-job}:matrix:<group_id>" storing matrix group membership and
// max_parallel slot occupancy.
func JobMatrixGroupKey(groupID string) (string, error) {
	if groupID == "" || len(groupID) > 128 || strings.TrimSpace(groupID) != groupID {
		return "", fmt.Errorf("%w: invalid matrix group id %q", ErrKey, groupID)
	}
	for _, r := range groupID {
		if r < 0x21 || r > 0x7e {
			return "", fmt.Errorf("%w: invalid matrix group id %q", ErrKey, groupID)
		}
	}
	base, err := TenantKey("ctl-job")
	if err != nil {
		return "", err
	}
	return base + ":matrix:" + groupID, nil
}

// JobMatrixGroupState is the durable control-plane projection of one matrix
// group inside the {tenant:ctl-job} hash slot.
type JobMatrixGroupState struct {
	GroupID     string
	Members     []string
	FailFast    bool
	MaxParallel int64
	Active      []string
	Pending     []string
	Found       bool
}

type jobBatchMatrixScriptGroup struct {
	GroupID     string   `json:"group_id"`
	Members     []string `json:"members"`
	FailFast    int      `json:"fail_fast"`
	MaxParallel int64    `json:"max_parallel"`
	Active      []string `json:"active"`
	Pending     []string `json:"pending"`
}

func decodeMatrixIDList(raw string) ([]string, error) {
	if raw == "" {
		return []string{}, nil
	}
	var ids []string
	if err := json.Unmarshal([]byte(raw), &ids); err != nil {
		return nil, fmt.Errorf("%w: decode matrix group id list: %w", ErrConcurrencyConflict, err)
	}
	if ids == nil {
		return []string{}, nil
	}
	return ids, nil
}

// LoadJobMatrixGroupState reads the durable matrix group membership and slot
// occupancy state for groupID.
func (s *jobIndexStore) LoadJobMatrixGroupState(ctx context.Context, groupID string) (JobMatrixGroupState, error) {
	key, err := JobMatrixGroupKey(groupID)
	if err != nil {
		return JobMatrixGroupState{}, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return JobMatrixGroupState{}, err
	}
	fields, err := c.HGetAll(ctx, key).Result()
	if err != nil {
		return JobMatrixGroupState{}, fmt.Errorf("redisstore: load matrix group %q: %w", groupID, err)
	}
	if len(fields) == 0 {
		return JobMatrixGroupState{GroupID: groupID, Found: false}, nil
	}
	members, err := decodeMatrixIDList(fields["members"])
	if err != nil {
		return JobMatrixGroupState{}, err
	}
	active, err := decodeMatrixIDList(fields["active"])
	if err != nil {
		return JobMatrixGroupState{}, err
	}
	pending, err := decodeMatrixIDList(fields["pending"])
	if err != nil {
		return JobMatrixGroupState{}, err
	}
	var maxParallel int64
	if raw := fields["max_parallel"]; raw != "" {
		parsed, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || parsed < 0 {
			return JobMatrixGroupState{}, fmt.Errorf("%w: malformed matrix max_parallel %q", ErrConcurrencyConflict, raw)
		}
		maxParallel = parsed
	}
	return JobMatrixGroupState{
		GroupID:     groupID,
		Members:     members,
		FailFast:    fields["fail_fast"] == "1",
		MaxParallel: maxParallel,
		Active:      active,
		Pending:     pending,
		Found:       true,
	}, nil
}

// ScanActiveJobMatrixGroups returns one lexicographical page of active matrix
// group IDs from {tenant:ctl-job}:idx:matrix_active.
func (s *jobIndexStore) ScanActiveJobMatrixGroups(ctx context.Context, cursor string, limit int) ([]string, string, error) {
	return s.store.scanLexMembers(ctx, JobMatrixActiveIndexKey(), cursor, limit)
}

// ReconcileJobMatrixGroupSlots atomically removes terminalIDs from active and
// pending lists of groupID, promotes queued pending jobs up to max_parallel,
// and optionally removes groupID from {tenant:ctl-job}:idx:matrix_active.
func (s *jobIndexStore) ReconcileJobMatrixGroupSlots(ctx context.Context, groupID string, terminalIDs []string, pruneGroup bool) ([]string, error) {
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	groupKey, err := JobMatrixGroupKey(groupID)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	if terminalIDs == nil {
		terminalIDs = []string{}
	}
	termJSON, err := json.Marshal(terminalIDs)
	if err != nil {
		return nil, fmt.Errorf("%w: encode terminal matrix ids: %w", ErrBadInput, err)
	}
	pruneFlag := "0"
	if pruneGroup {
		pruneFlag = "1"
	}
	reply, err := s.store.pin.Run(ctx, ControlJobMatrixReconcileSlots,
		[]string{idxKey, groupKey, JobMatrixActiveIndexKey()},
		[]any{groupID, string(termJSON), pruneFlag},
		s.store.writePin)
	if err != nil {
		return nil, translateControl(err)
	}
	raw, ok := reply.(string)
	if !ok {
		return nil, fmt.Errorf("redisstore: unexpected matrix reconcile reply type %T", reply)
	}
	return decodeMatrixIDList(raw)
}
