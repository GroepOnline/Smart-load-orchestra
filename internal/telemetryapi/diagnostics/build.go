package diagnostics

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

const (
	DefaultLogTailLines = 100
	MaxLogTailLines     = 200
	MaxAttempts         = 10
	MaxAttemptPages     = 8
	MaxLogScanPages     = 16
	MaxOutputValueBytes = 512
	MaxLogLineBytes     = 1024
	MaxResponseBytes    = 256 * 1024
)

// JobAttemptIndexReader provides indexed lookup of attempts for one job.
type JobAttemptIndexReader interface {
	ListJobAttempts(ctx context.Context, jobID, cursor string, limit int) ([]json.RawMessage, string, error)
}

// LogPageReader reads paginated log records for an attempt.
type LogPageReader interface {
	AttemptLogsPage(ctx context.Context, poolID, attemptID string, after int64, limit int) ([]telemetryhttp.LogRecord, bool, error)
}

// LogTailReader reads the trailing log records of an attempt directly.
type LogTailReader interface {
	AttemptLogsTail(ctx context.Context, poolID, attemptID string, limit int) ([]telemetryhttp.LogRecord, bool, error)
}

// ProjectAttemptsFunc projects persisted attempts with live runtime overlays.
type ProjectAttemptsFunc func(ctx context.Context, poolID string, attempts []domain.Attempt) []telemetryhttp.RuntimeAttempt

// Params configures one bounded diagnostics snapshot build.
type Params struct {
	Entities        domain.EntityStore
	Logs            LogPageReader
	PageLimit       int
	MaxBodyBytes    int64
	ProjectAttempts ProjectAttemptsFunc
	LoadJob         func(ctx context.Context, jobID string) (domain.Job, error)
	TranslateErr    func(err error) error
	ErrBadRequest   error
}

// Build aggregates bounded execution diagnostics for jobID in one call.
func Build(ctx context.Context, p Params, jobID string, logTailLines *int) (telemetryhttp.JobDiagnostics, error) {
	if strings.TrimSpace(jobID) == "" {
		return telemetryhttp.JobDiagnostics{}, fmt.Errorf("%w: empty job_id", p.ErrBadRequest)
	}
	if _, err := redisstore.AttemptJobIndexKey(jobID); err != nil {
		return telemetryhttp.JobDiagnostics{}, fmt.Errorf("%w: invalid job_id", p.ErrBadRequest)
	}
	tailLimit := DefaultLogTailLines
	if logTailLines != nil {
		if *logTailLines < 0 || *logTailLines > MaxLogTailLines {
			return telemetryhttp.JobDiagnostics{}, fmt.Errorf("%w: log_tail_lines must be in [0, %d]", p.ErrBadRequest, MaxLogTailLines)
		}
		tailLimit = *logTailLines
	}

	job, err := p.LoadJob(ctx, jobID)
	if err != nil {
		return telemetryhttp.JobDiagnostics{}, err
	}
	cacheStoreID, err := loadProfileCacheStoreID(ctx, p.Entities, job.ProfileID, p.TranslateErr)
	if err != nil {
		return telemetryhttp.JobDiagnostics{}, err
	}
	attempts, err := loadRecentJobAttempts(ctx, p.Entities, jobID, p.PageLimit, p.ErrBadRequest)
	if err != nil {
		return telemetryhttp.JobDiagnostics{}, err
	}

	var outputsTruncated bool
	diagAttempts := projectDiagnosticsAttempts(ctx, p.ProjectAttempts, job.PoolID, attempts, &outputsTruncated)
	latestAttemptID := resolveLatestAttemptID(job, attempts)

	logs, logTruncated := loadLogTail(ctx, p.Logs, job.PoolID, latestAttemptID, tailLimit)
	diag := assemble(job, cacheStoreID, latestAttemptID, diagAttempts, logs, logTruncated, &outputsTruncated)
	budget := min(p.MaxBodyBytes, int64(MaxResponseBytes))
	enforceSizeBudget(&diag, budget)
	return diag, nil
}

// LoadJobAttemptsPage reads one page of attempts for jobID using the indexed
// reader when available and falling back to bounded scans otherwise.
func LoadJobAttemptsPage(ctx context.Context, entities domain.EntityStore, jobID, cursor string, pageLimit int, errBadRequest error) ([]domain.Attempt, string, error) {
	if reader, ok := entities.(JobAttemptIndexReader); ok {
		raws, next, err := reader.ListJobAttempts(ctx, jobID, cursor, pageLimit)
		if err != nil {
			if errors.Is(err, redisstore.ErrBadInput) {
				return nil, "", fmt.Errorf("%w: %w", errBadRequest, err)
			}
			return nil, "", fmt.Errorf("telemetryapi: list job attempts: %w", err)
		}
		attempts := make([]domain.Attempt, 0, len(raws))
		for _, raw := range raws {
			var att domain.Attempt
			if err := json.Unmarshal(raw, &att); err != nil {
				return nil, "", fmt.Errorf("telemetryapi: decode entity: %w", err)
			}
			attempts = append(attempts, att)
		}
		return attempts, next, nil
	}
	return scanJobAttemptsFallback(ctx, entities, jobID, cursor, pageLimit)
}

func scanJobAttemptsFallback(ctx context.Context, entities domain.EntityStore, jobID, cursor string, pageLimit int) ([]domain.Attempt, string, error) {
	var matched []domain.Attempt
	scanCursor := cursor
	batchLimit := max(pageLimit, 256)
	for len(matched) <= pageLimit {
		raws, next, err := entities.Scan(ctx, domain.KindAttempt, scanCursor, batchLimit)
		if err != nil {
			return nil, "", fmt.Errorf("telemetryapi: scan attempts: %w", err)
		}
		for _, raw := range raws {
			var att domain.Attempt
			if err := json.Unmarshal(raw, &att); err != nil {
				return nil, "", fmt.Errorf("telemetryapi: decode entity: %w", err)
			}
			if att.JobID == jobID && (cursor == "" || att.ID > cursor) {
				matched = append(matched, att)
				if len(matched) > pageLimit {
					break
				}
			}
		}
		if next == "" {
			break
		}
		scanCursor = next
	}
	if len(matched) <= pageLimit {
		return matched, "", nil
	}
	pageItems := matched[:pageLimit]
	return pageItems, pageItems[len(pageItems)-1].ID, nil
}

// ReadAttemptLogsTailPaged reads up to the last limit log records using bounded
// page reads when an O(1) max-offset tail lookup is unavailable.
func ReadAttemptLogsTailPaged(ctx context.Context, reader LogPageReader, poolID, attemptID string, limit int) ([]telemetryhttp.LogRecord, bool, error) {
	after := int64(-1)
	tail := make([]telemetryhttp.LogRecord, 0, limit)
	truncated := false
	for range MaxLogScanPages {
		page, hasMore, err := reader.AttemptLogsPage(ctx, poolID, attemptID, after, limit)
		if err != nil {
			return nil, false, err
		}
		if len(page) == 0 {
			break
		}
		after = int64(page[len(page)-1].Offset)
		tail = append(tail, page...)
		if len(tail) > limit {
			truncated = true
			tail = slices.Clone(tail[len(tail)-limit:])
		}
		if !hasMore {
			break
		}
		truncated = true
	}
	return tail, truncated, nil
}

func loadProfileCacheStoreID(ctx context.Context, entities domain.EntityStore, profileID string, translateErr func(error) error) (*string, error) {
	if strings.TrimSpace(profileID) == "" {
		return nil, nil
	}
	raw, _, err := entities.Load(ctx, domain.KindExecutionProfile, profileID)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			return nil, nil
		}
		return nil, translateErr(err)
	}
	var profile domain.ExecutionProfile
	if err := json.Unmarshal(raw, &profile); err != nil {
		return nil, fmt.Errorf("telemetryapi: decode profile: %w", err)
	}
	if profile.CacheStoreID == nil || strings.TrimSpace(*profile.CacheStoreID) == "" {
		return nil, nil
	}
	id := *profile.CacheStoreID
	return &id, nil
}

func loadRecentJobAttempts(ctx context.Context, entities domain.EntityStore, jobID string, pageLimit int, errBadRequest error) ([]domain.Attempt, error) {
	cursor := ""
	recent := make([]domain.Attempt, 0, MaxAttempts)
	for range MaxAttemptPages {
		page, next, err := LoadJobAttemptsPage(ctx, entities, jobID, cursor, pageLimit, errBadRequest)
		if err != nil {
			return nil, err
		}
		if len(page) > 0 {
			recent = append(recent, page...)
			if len(recent) > MaxAttempts {
				recent = slices.Clone(recent[len(recent)-MaxAttempts:])
			}
		}
		if next == "" || next == cursor {
			break
		}
		cursor = next
	}
	return recent, nil
}

func resolveLatestAttemptID(job domain.Job, attempts []domain.Attempt) *string {
	if job.LatestAttemptID != nil && strings.TrimSpace(*job.LatestAttemptID) != "" {
		id := *job.LatestAttemptID
		return &id
	}
	if len(attempts) > 0 {
		id := attempts[len(attempts)-1].ID
		return &id
	}
	return nil
}

func projectDiagnosticsAttempts(ctx context.Context, project ProjectAttemptsFunc, poolID string, attempts []domain.Attempt, outputsTruncated *bool) []telemetryhttp.JobDiagnosticsAttempt {
	if len(attempts) == 0 {
		return []telemetryhttp.JobDiagnosticsAttempt{}
	}
	projected := project(ctx, poolID, attempts)
	out := make([]telemetryhttp.JobDiagnosticsAttempt, 0, len(attempts))
	for i, att := range attempts {
		out = append(out, attemptFromRuntime(projected[i], att, outputsTruncated))
	}
	return out
}

func attemptFromRuntime(rt telemetryhttp.RuntimeAttempt, att domain.Attempt, outputsTruncated *bool) telemetryhttp.JobDiagnosticsAttempt {
	item := telemetryhttp.JobDiagnosticsAttempt{
		Id:                 rt.Id,
		Revision:           rt.Revision,
		SystemId:           rt.SystemId,
		State:              telemetryhttp.JobDiagnosticsAttemptState(rt.State),
		HandoffMode:        telemetryhttp.JobDiagnosticsAttemptHandoffMode(rt.HandoffMode),
		IsolationClass:     rt.IsolationClass,
		CreatedAt:          rt.CreatedAt,
		UpdatedAt:          rt.UpdatedAt,
		MeasuredUsage:      rt.MeasuredUsage,
		MeasuredDurationMs: rt.MeasuredDurationMs,
		LogComplete:        rt.LogComplete,
	}
	if att.OutcomeClass != nil && *att.OutcomeClass != "" {
		oc := string(*att.OutcomeClass)
		item.OutcomeClass = &oc
	}
	if att.CacheTelemetry != nil {
		item.CacheTelemetry = toCacheTelemetry(att.CacheTelemetry)
	}
	if len(att.Outputs) > 0 {
		bounded := truncateStringMap(att.Outputs, MaxOutputValueBytes, outputsTruncated)
		item.Outputs = &bounded
	}
	return item
}

func toCacheTelemetry(ct *domain.AttemptCacheTelemetry) *telemetryhttp.JobDiagnosticsCacheTelemetry {
	hits, misses := ct.Hits, ct.Misses
	rHits, rMisses := ct.RemoteHits, ct.RemoteMisses
	rDown, rUp, rLat := ct.RemoteDownloadBytes, ct.RemoteUploadBytes, ct.RemoteLatencyMS
	return &telemetryhttp.JobDiagnosticsCacheTelemetry{
		Hits:                &hits,
		Misses:              &misses,
		RemoteHits:          &rHits,
		RemoteMisses:        &rMisses,
		RemoteDownloadBytes: &rDown,
		RemoteUploadBytes:   &rUp,
		RemoteLatencyMs:     &rLat,
	}
}

func loadLogTail(ctx context.Context, reader LogPageReader, poolID string, attemptID *string, limit int) ([]telemetryhttp.LogRecord, bool) {
	if limit <= 0 || poolID == "" || attemptID == nil || *attemptID == "" {
		return []telemetryhttp.LogRecord{}, false
	}
	var (
		items     []telemetryhttp.LogRecord
		truncated bool
		err       error
	)
	if tailReader, ok := reader.(LogTailReader); ok {
		items, truncated, err = tailReader.AttemptLogsTail(ctx, poolID, *attemptID, limit)
	} else {
		items, truncated, err = ReadAttemptLogsTailPaged(ctx, reader, poolID, *attemptID, limit)
	}
	if err != nil || len(items) == 0 {
		return []telemetryhttp.LogRecord{}, false
	}
	for i := range items {
		var lineCut bool
		items[i].Message, lineCut = truncateUTF8(items[i].Message, MaxLogLineBytes)
		if lineCut {
			truncated = true
		}
	}
	return items, truncated
}

func assemble(
	job domain.Job,
	cacheStoreID, latestAttemptID *string,
	attempts []telemetryhttp.JobDiagnosticsAttempt,
	logs []telemetryhttp.LogRecord,
	logTruncated bool,
	outputsTruncated *bool,
) telemetryhttp.JobDiagnostics {
	diag := telemetryhttp.JobDiagnostics{
		JobId:             job.ID,
		Revision:          job.Revision,
		State:             string(job.State),
		Priority:          job.Priority,
		CreatedAt:         job.CreatedAt,
		UpdatedAt:         job.UpdatedAt,
		LatestAttemptId:   latestAttemptID,
		CacheStoreId:      cacheStoreID,
		Attempts:          attempts,
		LatestAttemptLogs: logs,
		LogTailTruncated:  logTruncated,
	}
	if job.PoolID != "" {
		p := job.PoolID
		diag.PoolId = &p
	}
	if job.ProfileID != "" {
		p := job.ProfileID
		diag.ProfileId = &p
	}
	if len(job.ServiceRefs) > 0 {
		refs := slices.Clone(job.ServiceRefs)
		diag.ServiceRefs = &refs
	}
	if len(job.Services) > 0 {
		svcs := toServices(job.Services)
		diag.Services = &svcs
	}
	if len(job.DependsOn) > 0 {
		deps := toDependencies(job.DependsOn)
		diag.DependsOn = &deps
	}
	if len(job.Outputs) > 0 {
		bounded := truncateStringMap(job.Outputs, MaxOutputValueBytes, outputsTruncated)
		diag.Outputs = &bounded
	}
	if job.ResolvedOutputs != nil {
		diag.ResolvedOutputs = toResolvedOutputs(job.ResolvedOutputs, outputsTruncated)
	}
	diag.OutputsTruncated = *outputsTruncated
	return diag
}
