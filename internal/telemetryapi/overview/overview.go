// Package overview computes telemetry dashboard overview snapshots using
// indexed Valkey job cardinalities when available and bounded entity scans.
package overview

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type jobFilterIndexCardinalityReader interface {
	JobFilterIndexCardinalities(ctx context.Context, indexes []redisstore.JobFilterIndex) ([]int64, error)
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

type jobStateView struct {
	State domain.JobState `json:"state"`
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
	pendingApprovals int
	jobCounts        telemetryhttp.OverviewJobStateCounts
	runnerCounts     telemetryhttp.OverviewRunnerStatusCounts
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
		var job jobStateView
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
	return scanCount(ctx, entities, pageLimit, domain.KindApproval, func(raw json.RawMessage) bool {
		var approval approvalStatusView
		return json.Unmarshal(raw, &approval) == nil && approval.Status == domain.ApprovalPending
	})
}

// Build aggregates system health buckets, job state counts, active exclusive
// leases, and pending approvals into a single telemetry Overview snapshot.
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
	boxed := &overviewBoxedFields{
		activeLeases:     activeLeases,
		pendingApprovals: pendingApprovals,
		jobCounts:        jobCounts,
		runnerCounts:     runnerCounts,
	}
	return telemetryhttp.Overview{
		ActiveLeases:         &boxed.activeLeases,
		AwaitingApprovalJobs: awaitingApproval,
		JobStateCounts:       &boxed.jobCounts,
		PendingApprovals:     &boxed.pendingApprovals,
		QueuedJobs:           jobCounts.Queued,
		RunnerStatusCounts:   &boxed.runnerCounts,
		SnapshotCursor:       strconv.FormatInt(now.UnixMilli(), 10),
		Systems:              runnerCounts.Online,
	}, nil
}
