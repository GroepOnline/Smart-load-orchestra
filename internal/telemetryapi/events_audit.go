package telemetryapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func (s *Service) ListEvents(ctx context.Context, cursor *string) (page[telemetryhttp.Event], error) {
	return listConverted[telemetryhttp.Event](ctx, s, domain.KindEvent, cursor)
}

func (s *Service) ListILBInsights(ctx context.Context, cursor *string) (page[telemetryhttp.DecisionTrace], error) {
	return listConverted[telemetryhttp.DecisionTrace](ctx, s, domain.KindDecisionTrace, cursor)
}

func resourceFromData(data map[string]any, fallback string) string {
	for _, key := range []string{"id", "attempt_id", "job_id", "trace_id", "proposal_id"} {
		if v, ok := data[key].(string); ok && v != "" {
			return v
		}
	}
	return fallback
}

func (s *Service) ListAudit(ctx context.Context, cursor *string) (page[telemetryhttp.AuditRecord], error) {
	events, err := s.ListEvents(ctx, cursor)
	if err != nil {
		return page[telemetryhttp.AuditRecord]{}, err
	}
	items := make([]telemetryhttp.AuditRecord, 0, len(events.Items))
	for _, ev := range events.Items {
		actor := "system"
		if v, ok := ev.Data["actor"].(string); ok && v != "" {
			actor = v
		}
		items = append(items, telemetryhttp.AuditRecord{
			Action: ev.Type, Actor: actor, OccurredAt: ev.CreatedAt, ResourceId: resourceFromData(ev.Data, ev.Id),
		})
	}
	return page[telemetryhttp.AuditRecord]{Items: items, Next: events.Next}, nil
}

func (s *Service) loadAttempt(ctx context.Context, attemptID string) (domain.Attempt, error) {
	raw, _, err := s.deps.Entities.Load(ctx, domain.KindAttempt, attemptID)
	if err != nil {
		return domain.Attempt{}, fmt.Errorf("%w: attempt %q", ErrNotFound, attemptID)
	}
	var att domain.Attempt
	if err := json.Unmarshal(raw, &att); err != nil {
		return domain.Attempt{}, fmt.Errorf("telemetryapi: decode attempt: %w", err)
	}
	return att, nil
}

func (s *Service) loadSystemPool(ctx context.Context, systemID string) (string, error) {
	raw, _, err := s.deps.Entities.Load(ctx, domain.KindSystem, systemID)
	if err != nil {
		return "", fmt.Errorf("%w: system %q", ErrNotFound, systemID)
	}
	var sys domain.System
	if err := json.Unmarshal(raw, &sys); err != nil {
		return "", fmt.Errorf("telemetryapi: decode system: %w", err)
	}
	if sys.PoolID == "" {
		return "", fmt.Errorf("%w: system has no pool", ErrBadRequest)
	}
	return sys.PoolID, nil
}

func runtimeInt(fields map[string]string, name string) (int64, error) {
	raw := fields[name]
	if raw == "" {
		return 0, fmt.Errorf("telemetryapi: runtime attempt missing %s", name)
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v < 0 {
		return 0, fmt.Errorf("telemetryapi: runtime attempt invalid %s", name)
	}
	return v, nil
}

func runtimeInts(fields map[string]string, names ...string) (map[string]int64, error) {
	out := make(map[string]int64, len(names))
	for _, name := range names {
		v, err := runtimeInt(fields, name)
		if err != nil {
			return nil, err
		}
		out[name] = v
	}
	return out, nil
}

func optionalRuntimeInt(fields map[string]string, name string, minimum int64) (*int64, error) {
	raw := fields[name]
	if raw == "" {
		return nil, nil
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v < minimum {
		return nil, fmt.Errorf("telemetryapi: runtime attempt invalid %s", name)
	}
	return &v, nil
}

func optionalRuntimeBool(fields map[string]string, name string) (*bool, error) {
	raw := fields[name]
	if raw == "" {
		return nil, nil
	}
	if raw != "true" && raw != "false" {
		return nil, fmt.Errorf("telemetryapi: runtime attempt invalid %s", name)
	}
	v := raw == "true"
	return &v, nil
}

func runtimeTime(ms int64) time.Time {
	if ms <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms).UTC()
}

// runtimeUpdatedAt includes the timestamps written by the pool-slot
// lifecycle scripts. The persisted updated_ms alone is the offer time.
func runtimeUpdatedAt(fields map[string]string, updatedMs int64) (time.Time, error) {
	for _, name := range []string{"claimed_ms", "renewed_ms", "completed_ms", "reconciled_ms"} {
		if _, ok := fields[name]; !ok {
			continue
		}
		ms, err := runtimeInt(fields, name)
		if err != nil {
			return time.Time{}, err
		}
		if ms == 0 || time.UnixMilli(ms).Year() > 9999 {
			return time.Time{}, fmt.Errorf("telemetryapi: runtime attempt invalid %s", name)
		}
		updatedMs = max(updatedMs, ms)
	}
	return runtimeTime(updatedMs), nil
}

func runtimeAttemptBaseline(fields map[string]string) (map[string]int64, time.Time, error) {
	ints, err := runtimeInts(fields, "fence", "estimated_units", "revision", "created_ms", "updated_ms")
	if err != nil {
		return nil, time.Time{}, err
	}
	if ints["fence"] < 1 {
		return nil, time.Time{}, fmt.Errorf("telemetryapi: runtime attempt invalid fence")
	}
	if ints["estimated_units"] < 1 {
		return nil, time.Time{}, fmt.Errorf("telemetryapi: runtime attempt invalid estimated_units")
	}
	for _, name := range []string{"created_ms", "updated_ms"} {
		if ints[name] == 0 || time.UnixMilli(ints[name]).Year() > 9999 {
			return nil, time.Time{}, fmt.Errorf("telemetryapi: runtime attempt invalid %s", name)
		}
	}
	updatedAt, err := runtimeUpdatedAt(fields, ints["updated_ms"])
	if err != nil {
		return nil, time.Time{}, err
	}
	return ints, updatedAt, nil
}

func (s *Service) GetAttempt(ctx context.Context, attemptID string) (telemetryhttp.RuntimeAttempt, error) {
	att, err := s.loadAttempt(ctx, attemptID)
	if err != nil {
		return telemetryhttp.RuntimeAttempt{}, err
	}
	poolID, err := s.loadSystemPool(ctx, att.SystemID)
	if err != nil {
		return telemetryhttp.RuntimeAttempt{}, err
	}
	fields, err := s.deps.Logs.AttemptRuntime(ctx, poolID, attemptID)
	if err != nil {
		return telemetryhttp.RuntimeAttempt{}, fmt.Errorf("telemetryapi: read attempt runtime: %w", err)
	}
	if len(fields) == 0 {
		return telemetryhttp.RuntimeAttempt{}, fmt.Errorf("%w: attempt runtime %q", ErrNotFound, attemptID)
	}
	ints, updatedAt, err := runtimeAttemptBaseline(fields)
	if err != nil {
		return telemetryhttp.RuntimeAttempt{}, err
	}
	if fields["job"] != att.JobID || fields["sys"] != att.SystemID {
		return telemetryhttp.RuntimeAttempt{}, fmt.Errorf("telemetryapi: runtime attempt identity mismatch")
	}
	out := telemetryhttp.RuntimeAttempt{
		Id:             attemptID,
		SchemaVersion:  telemetryhttp.RuntimeAttemptSchemaVersionN10,
		Revision:       ints["revision"],
		CreatedAt:      runtimeTime(ints["created_ms"]),
		UpdatedAt:      updatedAt,
		JobId:          fields["job"],
		SystemId:       fields["sys"],
		FenceToken:     ints["fence"],
		HandoffMode:    telemetryhttp.RuntimeAttemptHandoffMode(fields["kind"]),
		IsolationClass: fields["isolation"],
		EstimatedUnits: ints["estimated_units"],
		State:          telemetryhttp.RuntimeAttemptState(fields["state"]),
	}
	if !out.HandoffMode.Valid() || !out.State.Valid() || out.IsolationClass == "" {
		return telemetryhttp.RuntimeAttempt{}, fmt.Errorf("telemetryapi: runtime attempt invalid state or mode")
	}
	if err := applyRuntimeAttemptOptionalEvidence(fields, &out); err != nil {
		return telemetryhttp.RuntimeAttempt{}, err
	}
	return out, nil
}

func applyRuntimeAttemptOptionalEvidence(fields map[string]string, out *telemetryhttp.RuntimeAttempt) error {
	lease, err := optionalRuntimeInt(fields, "lease_exp", 1)
	if err != nil {
		return err
	}
	out.LeaseExpiresAtMs = lease
	measured, err := optionalRuntimeInt(fields, "measured_usage", 0)
	if err != nil {
		return err
	}
	out.MeasuredUsage = measured
	measuredDuration, err := optionalRuntimeInt(fields, "measured_duration_ms", 0)
	if err != nil {
		return err
	}
	out.MeasuredDurationMs = measuredDuration
	logComplete, err := optionalRuntimeBool(fields, "log_complete")
	if err != nil {
		return err
	}
	out.LogComplete = logComplete
	if digest := fields["executor_digest"]; digest != "" {
		if !domain.ValidSHA256Digest(digest) {
			return fmt.Errorf("telemetryapi: runtime attempt invalid executor_digest")
		}
		out.ExecutorDigest = &digest
	}
	return nil
}

func (s *Service) GetAttemptLogs(ctx context.Context, attemptID string, cursor *string) (page[telemetryhttp.LogRecord], error) {
	att, err := s.loadAttempt(ctx, attemptID)
	if err != nil {
		return page[telemetryhttp.LogRecord]{}, err
	}
	poolID, err := s.loadSystemPool(ctx, att.SystemID)
	if err != nil {
		return page[telemetryhttp.LogRecord]{}, err
	}
	after := int64(-1)
	if cursor != nil && *cursor != "" {
		after, err = strconv.ParseInt(*cursor, 10, 64)
		if err != nil || after < 0 {
			return page[telemetryhttp.LogRecord]{}, fmt.Errorf("%w: invalid log cursor", ErrBadRequest)
		}
	}
	items, hasMore, err := s.deps.Logs.AttemptLogsPage(ctx, poolID, attemptID, after, s.cfg.PageLimit)
	if err != nil {
		return page[telemetryhttp.LogRecord]{}, fmt.Errorf("telemetryapi: read logs: %w", err)
	}
	if hasMore && len(items) > 0 {
		next := strconv.FormatInt(int64(items[len(items)-1].Offset), 10)
		return page[telemetryhttp.LogRecord]{Items: items, Next: &next}, nil
	}
	return page[telemetryhttp.LogRecord]{Items: items}, nil
}

type jobFilterIndexCardinalityReader interface {
	JobFilterIndexCardinalities(ctx context.Context, indexes []redisstore.JobFilterIndex) ([]int64, error)
}

func (s *Service) scanCount(ctx context.Context, kind domain.EntityKind, match func(json.RawMessage) bool) (int, error) {
	count := 0
	cursor := ""
	pageLimit := max(s.cfg.PageLimit, 256)
	for {
		raws, next, err := s.deps.Entities.Scan(ctx, kind, cursor, pageLimit)
		if err != nil {
			return 0, err
		}
		for _, raw := range raws {
			if match == nil || match(raw) {
				count++
			}
		}
		if next == "" {
			return count, nil
		}
		cursor = next
	}
}

func (s *Service) countQueuedJobs(ctx context.Context) (int, error) {
	if reader, ok := s.deps.Entities.(jobFilterIndexCardinalityReader); ok {
		counts, err := reader.JobFilterIndexCardinalities(ctx, []redisstore.JobFilterIndex{
			{Kind: redisstore.JobFilterState, State: domain.JobQueued},
		})
		if err != nil {
			return 0, err
		}
		if len(counts) != 1 || counts[0] < 0 || counts[0] > math.MaxInt {
			return 0, fmt.Errorf("telemetryapi: invalid queued job cardinality response")
		}
		return int(counts[0]), nil
	}
	return s.scanCount(ctx, domain.KindJob, func(raw json.RawMessage) bool {
		var job domain.Job
		return json.Unmarshal(raw, &job) == nil && job.State == domain.JobQueued
	})
}

func (s *Service) Overview(ctx context.Context) (telemetryhttp.Overview, error) {
	systems, err := s.scanCount(ctx, domain.KindSystem, func(raw json.RawMessage) bool {
		var sys domain.System
		return json.Unmarshal(raw, &sys) == nil && sys.Status == domain.SystemOnline
	})
	if err != nil {
		return telemetryhttp.Overview{}, err
	}
	queued, err := s.countQueuedJobs(ctx)
	if err != nil {
		return telemetryhttp.Overview{}, err
	}
	return telemetryhttp.Overview{
		QueuedJobs:     queued,
		Systems:        systems,
		SnapshotCursor: strconv.FormatInt(s.deps.Clock.Now().UnixMilli(), 10),
	}, nil
}

func (s *Service) ListLedger(ctx context.Context, cursor *string) (page[telemetryhttp.LedgerRecord], error) {
	start := ""
	if cursor != nil {
		start = *cursor
	}
	raws, next, err := s.deps.Entities.Scan(ctx, domain.KindBudget, start, s.cfg.PageLimit)
	if err != nil {
		return page[telemetryhttp.LedgerRecord]{}, err
	}
	items := make([]telemetryhttp.LedgerRecord, 0)
	for _, raw := range raws {
		var budget domain.Budget
		if err := json.Unmarshal(raw, &budget); err != nil {
			return page[telemetryhttp.LedgerRecord]{}, fmt.Errorf("telemetryapi: decode budget: %w", err)
		}
		settled, err := s.deps.Ledger.Settled(ctx, budget.ID)
		if err != nil {
			return page[telemetryhttp.LedgerRecord]{}, fmt.Errorf("telemetryapi: read ledger: %w", err)
		}
		ids := make([]string, 0, len(settled))
		for id := range settled {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			units, err := strconv.Atoi(settled[id])
			if err != nil {
				continue
			}
			items = append(items, telemetryhttp.LedgerRecord{BudgetId: budget.ID, ItemId: id, Units: units, OccurredAt: budget.UpdatedAt})
		}
	}
	var nextp *string
	if next != "" {
		nextp = &next
	}
	return page[telemetryhttp.LedgerRecord]{Items: items, Next: nextp}, nil
}

func translateError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, redisstore.ErrBadInput) || errors.Is(err, redisstore.ErrKey) {
		return fmt.Errorf("%w: %v", ErrBadRequest, err)
	}
	return err
}

func requestHash(parts ...string) string {
	h := sha256.New()
	for _, part := range parts {
		h.Write([]byte{0})
		h.Write([]byte(part))
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (s *Service) beginIdem(ctx context.Context, scope, key, reqHash string) (redisstore.IdempotencyRecord, error) {
	return s.deps.Idempotency.Begin(ctx, s.cfg.TicketTenant, scope+"/"+key, reqHash, scope, "", s.cfg.TicketTTL)
}

func (s *Service) commitIdem(ctx context.Context, scope, key, reqHash string, status int, body []byte) error {
	return s.deps.Idempotency.Commit(ctx, s.cfg.TicketTenant, scope+"/"+key, reqHash, status, "", body, s.cfg.TicketTTL)
}
