// Package overview computes telemetry dashboard overview snapshots using
// indexed Valkey job cardinalities when available and bounded entity scans.
package overview

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type jobFilterIndexCardinalityReader interface {
	JobFilterIndexCardinalities(ctx context.Context, indexes []redisstore.JobFilterIndex) ([]int64, error)
}

type approvalStatusCardinalityReader interface {
	ApprovalStatusIndexCardinality(ctx context.Context, status domain.ApprovalStatus) (int64, error)
}

type activeAttemptLister interface {
	ListActiveAttempts(ctx context.Context, cursor string, limit int) ([]json.RawMessage, string, error)
}

type jobBatchLoader interface {
	LoadJobsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error)
}

type attemptCacheTelemetryRollupReader interface {
	LoadAttemptCacheTelemetryRollup(ctx context.Context) (redisstore.AttemptCacheTelemetryRollup, error)
}

func scanCount(ctx context.Context, entities domain.EntityStore, pageLimit int, kind domain.EntityKind, match func(json.RawMessage) bool) (int, error) {
	count, cursor, limit := 0, "", max(pageLimit, 256)
	for {
		raws, next, err := entities.Scan(ctx, kind, cursor, limit)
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

func decodeJobCardinalities(counts []int64) (telemetryhttp.OverviewJobStateCounts, int, error) {
	if len(counts) != 4 {
		return telemetryhttp.OverviewJobStateCounts{}, 0, fmt.Errorf("telemetryapi: invalid overview job cardinality response")
	}
	for _, n := range counts {
		if n < 0 || n > math.MaxInt {
			return telemetryhttp.OverviewJobStateCounts{}, 0, fmt.Errorf("telemetryapi: invalid overview job cardinality response")
		}
	}
	return telemetryhttp.OverviewJobStateCounts{
		Queued:       int(counts[0]),
		Running:      int(counts[2]),
		FailedRecent: int(counts[3]),
	}, int(counts[1]), nil
}

var overviewJobFilterIndexes = []redisstore.JobFilterIndex{
	{Kind: redisstore.JobFilterState, State: domain.JobQueued},
	{Kind: redisstore.JobFilterState, State: domain.JobAwaitingApproval},
	{Kind: redisstore.JobFilterState, State: domain.JobRunning},
	{Kind: redisstore.JobFilterState, State: domain.JobFailed},
}

type jobSidecarView struct {
	State       domain.JobState           `json:"state"`
	ServiceRefs []string                  `json:"service_refs,omitempty"`
	Services    []domain.ServiceContainer `json:"services,omitempty"`
}

type attemptOverviewView struct {
	JobID          string                        `json:"job_id"`
	State          domain.AttemptState           `json:"state"`
	CacheTelemetry *domain.AttemptCacheTelemetry `json:"cache_telemetry,omitempty"`
}

type systemStatusView struct {
	Status domain.SystemStatus `json:"status"`
}

type leaseExpiryView struct {
	ExpiresAt time.Time `json:"expires_at"`
}

type approvalStatusView struct {
	Status domain.ApprovalStatus `json:"status"`
}

type overviewBoxedFields struct {
	activeLeases     int
	activeSidecars   int
	pendingApprovals int
	jobCounts        telemetryhttp.OverviewJobStateCounts
	runnerCounts     telemetryhttp.OverviewRunnerStatusCounts
	cacheTelemetry   telemetryhttp.OverviewCacheTelemetry
}

func jobSidecarCount(job jobSidecarView) int {
	if len(job.Services) > 0 {
		return len(job.Services)
	}
	return len(job.ServiceRefs)
}

func countJobs(ctx context.Context, entities domain.EntityStore, pageLimit int) (telemetryhttp.OverviewJobStateCounts, int, error) {
	if reader, ok := entities.(jobFilterIndexCardinalityReader); ok {
		counts, err := reader.JobFilterIndexCardinalities(ctx, overviewJobFilterIndexes)
		if err != nil {
			return telemetryhttp.OverviewJobStateCounts{}, 0, err
		}
		return decodeJobCardinalities(counts)
	}
	var jobs telemetryhttp.OverviewJobStateCounts
	awaiting := 0
	_, err := scanCount(ctx, entities, pageLimit, domain.KindJob, func(raw json.RawMessage) bool {
		var job jobSidecarView
		if json.Unmarshal(raw, &job) == nil {
			switch job.State {
			case domain.JobQueued:
				jobs.Queued++
			case domain.JobAwaitingApproval:
				awaiting++
			case domain.JobRunning:
				jobs.Running++
			case domain.JobFailed:
				jobs.FailedRecent++
			default:
			}
		}
		return false
	})
	return jobs, awaiting, err
}

func collectActiveJobIDsIndexed(ctx context.Context, lister activeAttemptLister, pageLimit int) (map[string]struct{}, error) {
	activeJobIDs := make(map[string]struct{})
	cursor, limit := "", max(pageLimit, 256)
	for {
		raws, next, err := lister.ListActiveAttempts(ctx, cursor, limit)
		if err != nil {
			return nil, err
		}
		for _, raw := range raws {
			var att attemptOverviewView
			if json.Unmarshal(raw, &att) == nil && att.State.IsActive() && att.JobID != "" {
				activeJobIDs[att.JobID] = struct{}{}
			}
		}
		if next == "" {
			return activeJobIDs, nil
		}
		cursor = next
	}
}

func loadRollupCacheTelemetry(ctx context.Context, reader attemptCacheTelemetryRollupReader) (telemetryhttp.OverviewCacheTelemetry, error) {
	rollup, err := reader.LoadAttemptCacheTelemetryRollup(ctx)
	if err != nil {
		return telemetryhttp.OverviewCacheTelemetry{}, err
	}
	if rollup.SampleAttempts < 0 || rollup.SampleAttempts > math.MaxInt {
		return telemetryhttp.OverviewCacheTelemetry{}, fmt.Errorf("telemetryapi: invalid overview cache telemetry rollup response")
	}
	return telemetryhttp.OverviewCacheTelemetry{
		SampleAttempts:      int(rollup.SampleAttempts),
		Hits:                max(rollup.Hits, 0),
		Misses:              max(rollup.Misses, 0),
		RemoteHits:          max(rollup.RemoteHits, 0),
		RemoteMisses:        max(rollup.RemoteMisses, 0),
		RemoteDownloadBytes: max(rollup.RemoteDownloadBytes, 0),
		RemoteUploadBytes:   max(rollup.RemoteUploadBytes, 0),
	}, nil
}

func finalizeCacheTelemetry(agg telemetryhttp.OverviewCacheTelemetry) (telemetryhttp.OverviewCacheTelemetry, bool) {
	if agg.SampleAttempts == 0 {
		return telemetryhttp.OverviewCacheTelemetry{}, false
	}
	totalHits := agg.Hits + agg.RemoteHits
	totalLookups := totalHits + agg.Misses + agg.RemoteMisses
	if totalLookups > 0 {
		agg.HitRate = float32(float64(totalHits) / float64(totalLookups))
	}
	return agg, true
}

func scanAttemptTelemetryFallback(
	ctx context.Context,
	entities domain.EntityStore,
	pageLimit int,
	needActive, needCache bool,
	activeJobIDs map[string]struct{},
	agg *telemetryhttp.OverviewCacheTelemetry,
) error {
	_, err := scanCount(ctx, entities, pageLimit, domain.KindAttempt, func(raw json.RawMessage) bool {
		var att attemptOverviewView
		if json.Unmarshal(raw, &att) != nil {
			return false
		}
		if needActive && att.State.IsActive() && att.JobID != "" {
			activeJobIDs[att.JobID] = struct{}{}
		}
		if needCache && att.CacheTelemetry != nil {
			ct := att.CacheTelemetry
			agg.SampleAttempts++
			agg.Hits += max(ct.Hits, 0)
			agg.Misses += max(ct.Misses, 0)
			agg.RemoteHits += max(ct.RemoteHits, 0)
			agg.RemoteMisses += max(ct.RemoteMisses, 0)
			agg.RemoteDownloadBytes += max(ct.RemoteDownloadBytes, 0)
			agg.RemoteUploadBytes += max(ct.RemoteUploadBytes, 0)
		}
		return false
	})
	return err
}

func aggregateAttemptTelemetry(ctx context.Context, entities domain.EntityStore, pageLimit int) (telemetryhttp.OverviewCacheTelemetry, bool, int, error) {
	rollupReader, hasRollup := entities.(attemptCacheTelemetryRollupReader)
	activeLister, hasActiveIndex := entities.(activeAttemptLister)
	var agg telemetryhttp.OverviewCacheTelemetry
	var activeJobIDs map[string]struct{}
	var err error

	if hasRollup {
		agg, err = loadRollupCacheTelemetry(ctx, rollupReader)
		if err != nil {
			return telemetryhttp.OverviewCacheTelemetry{}, false, 0, err
		}
	}
	if hasActiveIndex {
		activeJobIDs, err = collectActiveJobIDsIndexed(ctx, activeLister, pageLimit)
		if err != nil {
			return telemetryhttp.OverviewCacheTelemetry{}, false, 0, err
		}
	}
	if !hasRollup || !hasActiveIndex {
		if activeJobIDs == nil {
			activeJobIDs = make(map[string]struct{})
		}
		if err := scanAttemptTelemetryFallback(ctx, entities, pageLimit, !hasActiveIndex, !hasRollup, activeJobIDs, &agg); err != nil {
			return telemetryhttp.OverviewCacheTelemetry{}, false, 0, err
		}
	}
	activeSidecars, err := countSidecarsForJobs(ctx, entities, activeJobIDs)
	if err != nil {
		return telemetryhttp.OverviewCacheTelemetry{}, false, 0, err
	}
	finalAgg, hasCache := finalizeCacheTelemetry(agg)
	return finalAgg, hasCache, activeSidecars, nil
}

func countSidecarsForJobs(ctx context.Context, entities domain.EntityStore, jobIDs map[string]struct{}) (int, error) {
	if len(jobIDs) == 0 {
		return 0, nil
	}
	if batchLoader, ok := entities.(jobBatchLoader); ok {
		ids := make([]string, 0, len(jobIDs))
		for jobID := range jobIDs {
			ids = append(ids, jobID)
		}
		slices.Sort(ids)
		loaded, err := batchLoader.LoadJobsBatch(ctx, ids)
		if err != nil {
			return 0, err
		}
		total := 0
		for _, item := range loaded {
			if !item.Found {
				continue
			}
			var job jobSidecarView
			if json.Unmarshal(item.Payload, &job) == nil {
				total += jobSidecarCount(job)
			}
		}
		return total, nil
	}
	total := 0
	for jobID := range jobIDs {
		raw, _, err := entities.Load(ctx, domain.KindJob, jobID)
		if errors.Is(err, redisstore.ErrNotFound) {
			continue
		}
		if err != nil {
			return 0, err
		}
		var job jobSidecarView
		if json.Unmarshal(raw, &job) == nil {
			total += jobSidecarCount(job)
		}
	}
	return total, nil
}

func countSystems(ctx context.Context, entities domain.EntityStore, pageLimit int) (telemetryhttp.OverviewRunnerStatusCounts, error) {
	var counts telemetryhttp.OverviewRunnerStatusCounts
	_, err := scanCount(ctx, entities, pageLimit, domain.KindSystem, func(raw json.RawMessage) bool {
		var sys systemStatusView
		if json.Unmarshal(raw, &sys) != nil {
			return false
		}
		switch sys.Status {
		case domain.SystemOnline:
			counts.Online++
		case domain.SystemDraining:
			counts.Draining++
		case domain.SystemPaused:
			counts.Paused++
		case domain.SystemUnhealthy:
			counts.Degraded++
		case domain.SystemPending, domain.SystemRejected, domain.SystemDecommissioned:
			counts.Offline++
		default:
		}
		return false
	})
	return counts, err
}

func countActiveLeases(ctx context.Context, entities domain.EntityStore, pageLimit int, now time.Time) (int, error) {
	return scanCount(ctx, entities, pageLimit, domain.KindExclusiveLease, func(raw json.RawMessage) bool {
		var lease leaseExpiryView
		return json.Unmarshal(raw, &lease) == nil && lease.ExpiresAt.After(now)
	})
}

func countPendingApprovals(ctx context.Context, entities domain.EntityStore, pageLimit int) (int, error) {
	if reader, ok := entities.(approvalStatusCardinalityReader); ok {
		n, err := reader.ApprovalStatusIndexCardinality(ctx, domain.ApprovalPending)
		if err != nil {
			return 0, err
		}
		if n < 0 || n > math.MaxInt {
			return 0, fmt.Errorf("telemetryapi: invalid overview approval cardinality response")
		}
		return int(n), nil
	}
	return scanCount(ctx, entities, pageLimit, domain.KindApproval, func(raw json.RawMessage) bool {
		var approval approvalStatusView
		return json.Unmarshal(raw, &approval) == nil && approval.Status == domain.ApprovalPending
	})
}

// Build aggregates system health buckets, job state counts, active exclusive
// leases, pending approvals, active sidecars, and CAS cache telemetry into a
// single telemetry Overview snapshot.
func Build(ctx context.Context, entities domain.EntityStore, pageLimit int, now time.Time) (telemetryhttp.Overview, error) {
	runnerCounts, err := countSystems(ctx, entities, pageLimit)
	if err != nil {
		return telemetryhttp.Overview{}, err
	}
	jobCounts, awaitingApproval, err := countJobs(ctx, entities, pageLimit)
	if err != nil {
		return telemetryhttp.Overview{}, err
	}
	activeLeases, err := countActiveLeases(ctx, entities, pageLimit, now)
	if err != nil {
		return telemetryhttp.Overview{}, err
	}
	pendingApprovals, err := countPendingApprovals(ctx, entities, pageLimit)
	if err != nil {
		return telemetryhttp.Overview{}, err
	}
	cacheTelemetry, hasCacheTelemetry, activeSidecars, err := aggregateAttemptTelemetry(ctx, entities, pageLimit)
	if err != nil {
		return telemetryhttp.Overview{}, err
	}
	boxed := &overviewBoxedFields{
		activeLeases:     activeLeases,
		activeSidecars:   activeSidecars,
		pendingApprovals: pendingApprovals,
		jobCounts:        jobCounts,
		runnerCounts:     runnerCounts,
		cacheTelemetry:   cacheTelemetry,
	}
	out := telemetryhttp.Overview{
		ActiveLeases:         &boxed.activeLeases,
		ActiveSidecars:       &boxed.activeSidecars,
		AwaitingApprovalJobs: awaitingApproval,
		JobStateCounts:       &boxed.jobCounts,
		PendingApprovals:     &boxed.pendingApprovals,
		QueuedJobs:           jobCounts.Queued,
		RunnerStatusCounts:   &boxed.runnerCounts,
		SnapshotCursor:       strconv.FormatInt(now.UnixMilli(), 10),
		Systems:              runnerCounts.Online,
	}
	if hasCacheTelemetry {
		out.CacheTelemetry = &boxed.cacheTelemetry
	}
	return out, nil
}

// RuntimeAttemptFromDomain converts a persisted domain.Attempt into a telemetry RuntimeAttempt.
func RuntimeAttemptFromDomain(att domain.Attempt) telemetryhttp.RuntimeAttempt {
	out := telemetryhttp.RuntimeAttempt{
		Id:                 att.ID,
		SchemaVersion:      telemetryhttp.RuntimeAttemptSchemaVersionN10,
		Revision:           att.Revision,
		CreatedAt:          att.CreatedAt,
		UpdatedAt:          att.UpdatedAt,
		JobId:              att.JobID,
		SystemId:           att.SystemID,
		FenceToken:         att.FenceToken,
		HandoffMode:        telemetryhttp.RuntimeAttemptHandoffMode(att.HandoffMode),
		IsolationClass:     att.IsolationClass,
		EstimatedUnits:     att.EstimatedUnits,
		State:              telemetryhttp.RuntimeAttemptState(att.State),
		MeasuredUsage:      att.MeasuredUsage,
		MeasuredDurationMs: att.MeasuredDurationMS,
		LogComplete:        att.LogComplete,
		ExecutorDigest:     att.ExecutorDigest,
	}
	if att.LeaseExpiresAtMs > 0 {
		lease := att.LeaseExpiresAtMs
		out.LeaseExpiresAtMs = &lease
	}
	ApplyAttemptTelemetry(att, &out)
	return out
}

// ApplyAttemptTelemetry copies optional cache telemetry and emitted outputs from
// a domain.Attempt onto a projected telemetryhttp.RuntimeAttempt when not already set.
func ApplyAttemptTelemetry(att domain.Attempt, out *telemetryhttp.RuntimeAttempt) {
	if out.CacheTelemetry == nil && att.CacheTelemetry != nil {
		ct := *att.CacheTelemetry
		out.CacheTelemetry = &struct {
			Hits                *int64 `json:"hits,omitempty"`
			Misses              *int64 `json:"misses,omitempty"`
			RemoteDownloadBytes *int64 `json:"remote_download_bytes,omitempty"`
			RemoteHits          *int64 `json:"remote_hits,omitempty"`
			RemoteLatencyMs     *int64 `json:"remote_latency_ms,omitempty"`
			RemoteMisses        *int64 `json:"remote_misses,omitempty"`
			RemoteUploadBytes   *int64 `json:"remote_upload_bytes,omitempty"`
		}{
			Hits:                &ct.Hits,
			Misses:              &ct.Misses,
			RemoteHits:          &ct.RemoteHits,
			RemoteMisses:        &ct.RemoteMisses,
			RemoteDownloadBytes: &ct.RemoteDownloadBytes,
			RemoteUploadBytes:   &ct.RemoteUploadBytes,
			RemoteLatencyMs:     &ct.RemoteLatencyMS,
		}
	}
	if out.Outputs == nil && len(att.Outputs) > 0 {
		copied := make(map[string]string, len(att.Outputs))
		maps.Copy(copied, att.Outputs)
		out.Outputs = &copied
	}
	if out.Summary == nil && att.Summary != "" {
		s := att.Summary
		out.Summary = &s
	}
	if out.Annotations == nil && len(att.Annotations) > 0 {
		converted := ConvertAnnotations(att.Annotations)
		out.Annotations = &converted
	}
}
