package telemetryapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func (q *eventQueryService) ListILBInsights(ctx context.Context, cursor *string) (Page[telemetryhttp.DecisionTrace], error) {
	s := q.svc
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

func (q *eventQueryService) ListAudit(ctx context.Context, cursor *string) (Page[telemetryhttp.AuditRecord], error) {
	s := q.svc
	events, err := s.ListEvents(ctx, cursor, EventFilter{})
	if err != nil {
		return Page[telemetryhttp.AuditRecord]{}, err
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
	return Page[telemetryhttp.AuditRecord]{Items: items, Next: events.Next}, nil
}

func (q *eventQueryService) loadAttempt(ctx context.Context, attemptID string) (domain.Attempt, error) {
	s := q.svc
	raw, _, err := s.deps.Entities.Load(ctx, domain.KindAttempt, attemptID)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			return domain.Attempt{}, fmt.Errorf("%w: attempt %q", ErrNotFound, attemptID)
		}
		return domain.Attempt{}, translateError(err)
	}
	var att domain.Attempt
	if err := json.Unmarshal(raw, &att); err != nil {
		return domain.Attempt{}, fmt.Errorf("telemetryapi: decode attempt: %w", err)
	}
	return att, nil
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

type runtimeAttemptBaselineValues struct {
	fence          int64
	estimatedUnits int64
	revision       int64
	createdMs      int64
}

var runtimeLifecycleTimestampFields = [4]string{"claimed_ms", "renewed_ms", "completed_ms", "reconciled_ms"}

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
	for _, name := range runtimeLifecycleTimestampFields {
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

func runtimeAttemptBaseline(fields map[string]string) (runtimeAttemptBaselineValues, time.Time, error) {
	var vals runtimeAttemptBaselineValues
	var err error
	if vals.fence, err = runtimeInt(fields, "fence"); err != nil {
		return vals, time.Time{}, err
	}
	if vals.estimatedUnits, err = runtimeInt(fields, "estimated_units"); err != nil {
		return vals, time.Time{}, err
	}
	if vals.revision, err = runtimeInt(fields, "revision"); err != nil {
		return vals, time.Time{}, err
	}
	if vals.createdMs, err = runtimeInt(fields, "created_ms"); err != nil {
		return vals, time.Time{}, err
	}
	updatedMs, err := runtimeInt(fields, "updated_ms")
	if err != nil {
		return vals, time.Time{}, err
	}
	if vals.fence < 1 {
		return vals, time.Time{}, fmt.Errorf("telemetryapi: runtime attempt invalid fence")
	}
	if vals.estimatedUnits < 1 {
		return vals, time.Time{}, fmt.Errorf("telemetryapi: runtime attempt invalid estimated_units")
	}
	if vals.createdMs == 0 || time.UnixMilli(vals.createdMs).Year() > 9999 {
		return vals, time.Time{}, fmt.Errorf("telemetryapi: runtime attempt invalid created_ms")
	}
	if updatedMs == 0 || time.UnixMilli(updatedMs).Year() > 9999 {
		return vals, time.Time{}, fmt.Errorf("telemetryapi: runtime attempt invalid updated_ms")
	}
	updatedAt, err := runtimeUpdatedAt(fields, updatedMs)
	if err != nil {
		return vals, time.Time{}, err
	}
	return vals, updatedAt, nil
}

func (q *eventQueryService) GetAttempt(ctx context.Context, attemptID string) (telemetryhttp.RuntimeAttempt, error) {
	s := q.svc
	att, err := s.loadAttempt(ctx, attemptID)
	if err != nil {
		return telemetryhttp.RuntimeAttempt{}, err
	}
	_, poolID, err := s.loadJobPool(ctx, att.JobID)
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
	vals, updatedAt, err := runtimeAttemptBaseline(fields)
	if err != nil {
		return telemetryhttp.RuntimeAttempt{}, err
	}
	if fields["job"] != att.JobID || fields["sys"] != att.SystemID {
		return telemetryhttp.RuntimeAttempt{}, fmt.Errorf("telemetryapi: runtime attempt identity mismatch")
	}
	out := telemetryhttp.RuntimeAttempt{
		Id:             attemptID,
		SchemaVersion:  telemetryhttp.RuntimeAttemptSchemaVersionN10,
		Revision:       vals.revision,
		CreatedAt:      runtimeTime(vals.createdMs),
		UpdatedAt:      updatedAt,
		JobId:          fields["job"],
		SystemId:       fields["sys"],
		FenceToken:     vals.fence,
		HandoffMode:    telemetryhttp.RuntimeAttemptHandoffMode(fields["kind"]),
		IsolationClass: fields["isolation"],
		EstimatedUnits: vals.estimatedUnits,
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

func (q *eventQueryService) GetAttemptLogs(ctx context.Context, attemptID string, cursor *string) (Page[telemetryhttp.LogRecord], error) {
	s := q.svc
	att, err := s.loadAttempt(ctx, attemptID)
	if err != nil {
		return Page[telemetryhttp.LogRecord]{}, err
	}
	_, poolID, err := s.loadJobPool(ctx, att.JobID)
	if err != nil {
		return Page[telemetryhttp.LogRecord]{}, err
	}
	after := int64(-1)
	if cursor != nil && *cursor != "" {
		after, err = strconv.ParseInt(*cursor, 10, 64)
		if err != nil || after < 0 {
			return Page[telemetryhttp.LogRecord]{}, fmt.Errorf("%w: invalid log cursor", ErrBadRequest)
		}
	}
	items, hasMore, err := s.deps.Logs.AttemptLogsPage(ctx, poolID, attemptID, after, s.cfg.PageLimit)
	if err != nil {
		return Page[telemetryhttp.LogRecord]{}, fmt.Errorf("telemetryapi: read logs: %w", err)
	}
	if hasMore && len(items) > 0 {
		next := strconv.FormatInt(int64(items[len(items)-1].Offset), 10)
		return Page[telemetryhttp.LogRecord]{Items: items, Next: &next}, nil
	}
	return Page[telemetryhttp.LogRecord]{Items: items}, nil
}

type jobFilterIndexCardinalityReader interface {
	JobFilterIndexCardinalities(ctx context.Context, indexes []redisstore.JobFilterIndex) ([]int64, error)
}

func (q *eventQueryService) scanCount(ctx context.Context, kind domain.EntityKind, match func(json.RawMessage) bool) (int, error) {
	s := q.svc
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

func decodeOverviewJobCardinalities(counts []int64) (int, int, error) {
	if len(counts) != 2 || counts[0] < 0 || counts[0] > math.MaxInt || counts[1] < 0 || counts[1] > math.MaxInt {
		return 0, 0, fmt.Errorf("telemetryapi: invalid overview job cardinality response")
	}
	return int(counts[0]), int(counts[1]), nil
}

func (q *eventQueryService) countOverviewJobs(ctx context.Context) (int, int, error) {
	s := q.svc
	if reader, ok := s.deps.Entities.(jobFilterIndexCardinalityReader); ok {
		counts, err := reader.JobFilterIndexCardinalities(ctx, []redisstore.JobFilterIndex{
			{Kind: redisstore.JobFilterState, State: domain.JobQueued},
			{Kind: redisstore.JobFilterState, State: domain.JobAwaitingApproval},
		})
		if err != nil {
			return 0, 0, err
		}
		return decodeOverviewJobCardinalities(counts)
	}
	queued := 0
	awaiting := 0
	cursor := ""
	pageLimit := max(s.cfg.PageLimit, 256)
	for {
		raws, next, err := s.deps.Entities.Scan(ctx, domain.KindJob, cursor, pageLimit)
		if err != nil {
			return 0, 0, err
		}
		for _, raw := range raws {
			var job domain.Job
			if json.Unmarshal(raw, &job) != nil {
				continue
			}
			switch job.State {
			case domain.JobQueued:
				queued++
			case domain.JobAwaitingApproval:
				awaiting++
			default:
			}
		}
		if next == "" {
			return queued, awaiting, nil
		}
		cursor = next
	}
}

func (q *eventQueryService) Overview(ctx context.Context) (telemetryhttp.Overview, error) {
	s := q.svc
	systems, err := s.scanCount(ctx, domain.KindSystem, func(raw json.RawMessage) bool {
		var sys domain.System
		return json.Unmarshal(raw, &sys) == nil && sys.Status == domain.SystemOnline
	})
	if err != nil {
		return telemetryhttp.Overview{}, err
	}
	queued, awaitingApproval, err := s.countOverviewJobs(ctx)
	if err != nil {
		return telemetryhttp.Overview{}, err
	}
	return telemetryhttp.Overview{
		AwaitingApprovalJobs: awaitingApproval,
		QueuedJobs:           queued,
		Systems:              systems,
		SnapshotCursor:       strconv.FormatInt(s.deps.Clock.Now().UnixMilli(), 10),
	}, nil
}

func (q *eventQueryService) ListLedger(ctx context.Context, cursor *string) (Page[telemetryhttp.LedgerRecord], error) {
	s := q.svc
	return s.listLedger(ctx, cursor)
}

func translateError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, redisstore.ErrBadInput) || errors.Is(err, redisstore.ErrKey) {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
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

func (q *eventQueryService) beginIdem(ctx context.Context, scope, key, reqHash string) (redisstore.IdempotencyRecord, error) {
	s := q.svc
	return s.deps.Idempotency.Begin(ctx, s.cfg.TicketTenant, scope+"/"+key, reqHash, scope, "", s.cfg.TicketTTL)
}

func (q *eventQueryService) commitIdem(ctx context.Context, scope, key, reqHash string, status int, body []byte) error {
	s := q.svc
	return s.deps.Idempotency.Commit(ctx, s.cfg.TicketTenant, scope+"/"+key, reqHash, status, "", body, s.cfg.TicketTTL)
}

const idemAbortTimeout = 5 * time.Second

func (q *eventQueryService) abortIdem(ctx context.Context, scope, key, reqHash string) {
	s := q.svc
	s.abortIdemKey(ctx, scope+"/"+key, reqHash)
}

func (q *eventQueryService) abortIdemKey(ctx context.Context, scopedKey, reqHash string) {
	s := q.svc
	abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), idemAbortTimeout)
	defer cancel()
	_ = s.deps.Idempotency.Abort(abortCtx, s.cfg.TicketTenant, scopedKey, reqHash)
}
