package snapshot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"math"
	"strconv"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

var (
	// ErrCollectorUnavailable is returned when the collector has no backing EntityReader.
	ErrCollectorUnavailable = errors.New("snapshot: collector requires a Valkey entity store")
	// ErrOverviewMissing is returned when the snapshot overview cursor cannot be constructed.
	ErrOverviewMissing = errors.New("snapshot: observed empty snapshot_cursor")
)

// FleetSnapshot matches the payload shape expected by ChefStatus
// orchestra-projection.ts and boundOrchestraPayload.
type FleetSnapshot struct {
	Overview  telemetryhttp.Overview        `json:"overview"`
	Systems   []domain.System               `json:"systems"`
	Pools     []domain.Pool                 `json:"pools"`
	Jobs      []domain.Job                  `json:"jobs"`
	Insights  []telemetryhttp.DecisionTrace `json:"insights"`
	Attempts  []telemetryhttp.ActiveAttempt `json:"attempts"`
	Total     int                           `json:"total"`
	Truncated bool                          `json:"truncated"`
}

// EntityReader is the minimal Valkey entity read surface required to build a
// FleetSnapshot; *redisstore.EntityStore satisfies it directly.
type EntityReader interface {
	Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error)
}

type activeAttemptIndexReader interface {
	ListActiveAttempts(ctx context.Context, cursor string, limit int) ([]json.RawMessage, string, error)
}

type jobFilterIndexCardinalityReader interface {
	JobFilterIndexCardinalities(ctx context.Context, indexes []redisstore.JobFilterIndex) ([]int64, error)
}

// CollectorConfig configures a Valkey-backed FleetSnapshot Collector.
type CollectorConfig struct {
	Entities       EntityReader
	Clock          domain.Clock
	ReadinessCheck func() error
	MaxItems       int
	PageLimit      int
}

type utcClock struct{}

func (utcClock) Now() time.Time { return clock.NowUTC() }

// Collector reads fleet systems, pools, jobs, insights, active attempts, and
// overview counts directly from Valkey EntityStore without requiring in-process
// control or telemetry HTTP services.
type Collector struct {
	entities       EntityReader
	clock          domain.Clock
	readinessCheck func() error
	maxItems       int
	pageLimit      int
}

// NewCollector builds a Collector from cfg.
func NewCollector(cfg CollectorConfig) *Collector {
	pageLimit := max(cfg.PageLimit, 1)
	maxItems := cfg.MaxItems
	if maxItems < 1 {
		maxItems = pageLimit
	}
	clock := cfg.Clock
	if clock == nil {
		clock = utcClock{}
	}
	return &Collector{
		entities:       cfg.Entities,
		clock:          clock,
		readinessCheck: cfg.ReadinessCheck,
		maxItems:       maxItems,
		pageLimit:      min(maxItems, pageLimit),
	}
}

// Collect reads a fresh FleetSnapshot from Valkey. It fails closed on nil
// storage, incomplete legacy migration, Valkey read errors, or malformed data
// and never synthesizes empty snapshots.
func (c *Collector) Collect(ctx context.Context) (any, error) {
	if c == nil || c.entities == nil {
		return nil, ErrCollectorUnavailable
	}
	if c.readinessCheck != nil {
		if err := c.readinessCheck(); err != nil {
			return nil, fmt.Errorf("snapshot collector deferred during migration: %w", err)
		}
	}
	cursorMS := c.clock.Now().UTC().UnixMilli()
	if cursorMS <= 0 {
		return nil, ErrOverviewMissing
	}

	var snap FleetSnapshot
	systems, onlineSystems, sysTotal, sysTrunc, err := c.collectSystems(ctx)
	if err != nil {
		return nil, fmt.Errorf("collect systems: %w", err)
	}
	pools, poolTotal, poolTrunc, err := collectDecodedPages[domain.Pool](ctx, c.entities, domain.KindPool, c.maxItems, c.pageLimit)
	if err != nil {
		return nil, fmt.Errorf("collect pools: %w", err)
	}
	jobs, queuedJobs, awaitingApprovalJobs, jobTotal, jobTrunc, err := c.collectJobs(ctx)
	if err != nil {
		return nil, fmt.Errorf("collect jobs: %w", err)
	}
	insights, insightTotal, insightTrunc, err := collectDecodedPages[telemetryhttp.DecisionTrace](ctx, c.entities, domain.KindDecisionTrace, c.maxItems, c.pageLimit)
	if err != nil {
		return nil, fmt.Errorf("collect insights: %w", err)
	}
	attempts, attemptTotal, attemptTrunc, err := c.collectAttempts(ctx)
	if err != nil {
		return nil, fmt.Errorf("collect attempts: %w", err)
	}

	snap.Overview = telemetryhttp.Overview{
		SnapshotCursor:       strconv.FormatInt(cursorMS, 10),
		Systems:              onlineSystems,
		QueuedJobs:           queuedJobs,
		AwaitingApprovalJobs: awaitingApprovalJobs,
	}
	snap.Systems = systems
	snap.Pools = pools
	snap.Jobs = jobs
	snap.Insights = insights
	snap.Attempts = attempts
	snap.Total = sysTotal + poolTotal + jobTotal + insightTotal + attemptTotal
	snap.Truncated = sysTrunc || poolTrunc || jobTrunc || insightTrunc || attemptTrunc
	return snap, nil
}

func (c *Collector) collectSystems(ctx context.Context) ([]domain.System, int, int, bool, error) {
	items, total, truncated, nextCursor, err := scanDecodedKind[domain.System](ctx, c.entities, domain.KindSystem, c.maxItems, c.pageLimit)
	if err != nil {
		return nil, 0, 0, false, err
	}
	online := 0
	for i := range items {
		if items[i].Status == domain.SystemOnline {
			online++
		}
	}
	if truncated && nextCursor != "" {
		extra, err := c.countRemaining(ctx, domain.KindSystem, nextCursor, func(raw json.RawMessage) (bool, error) {
			var sys domain.System
			if err := json.Unmarshal(raw, &sys); err != nil {
				return false, err
			}
			return sys.Status == domain.SystemOnline, nil
		})
		if err != nil {
			return nil, 0, 0, false, err
		}
		online += extra
	}
	return items, online, total, truncated, nil
}

func decodeOverviewJobCardinalities(counts []int64) (int, int, error) {
	if len(counts) != 2 || counts[0] < 0 || counts[0] > math.MaxInt || counts[1] < 0 || counts[1] > math.MaxInt {
		return 0, 0, fmt.Errorf("invalid overview job cardinality response")
	}
	return int(counts[0]), int(counts[1]), nil
}

func (c *Collector) collectJobs(ctx context.Context) ([]domain.Job, int, int, int, bool, error) {
	items, total, truncated, nextCursor, err := scanDecodedKind[domain.Job](ctx, c.entities, domain.KindJob, c.maxItems, c.pageLimit)
	if err != nil {
		return nil, 0, 0, 0, false, err
	}
	if reader, ok := c.entities.(jobFilterIndexCardinalityReader); ok {
		counts, err := reader.JobFilterIndexCardinalities(ctx, []redisstore.JobFilterIndex{
			{Kind: redisstore.JobFilterState, State: domain.JobQueued},
			{Kind: redisstore.JobFilterState, State: domain.JobAwaitingApproval},
		})
		if err != nil {
			return nil, 0, 0, 0, false, err
		}
		queued, awaiting, err := decodeOverviewJobCardinalities(counts)
		if err != nil {
			return nil, 0, 0, 0, false, err
		}
		return items, queued, awaiting, total, truncated, nil
	}
	queued := 0
	awaiting := 0
	for i := range items {
		switch items[i].State {
		case domain.JobQueued:
			queued++
		case domain.JobAwaitingApproval:
			awaiting++
		default:
		}
	}
	if truncated && nextCursor != "" {
		extraQueued, extraAwaiting, err := c.countRemainingOverviewJobs(ctx, nextCursor)
		if err != nil {
			return nil, 0, 0, 0, false, err
		}
		queued += extraQueued
		awaiting += extraAwaiting
	}
	return items, queued, awaiting, total, truncated, nil
}

func (c *Collector) countRemainingOverviewJobs(ctx context.Context, startCursor string) (int, int, error) {
	queued := 0
	awaiting := 0
	cursor := startCursor
	seen := map[string]struct{}{"": {}, startCursor: {}}
	batch := max(c.pageLimit, 256)
	for {
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		raws, next, err := c.entities.Scan(ctx, domain.KindJob, cursor, batch)
		if err != nil {
			return 0, 0, err
		}
		for _, raw := range raws {
			var job domain.Job
			if err := json.Unmarshal(raw, &job); err != nil {
				return 0, 0, err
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
		if _, dup := seen[next]; dup {
			return 0, 0, fmt.Errorf("scan %s cursor did not advance (%q)", domain.KindJob, next)
		}
		seen[next] = struct{}{}
		cursor = next
	}
}

func (c *Collector) countRemaining(
	ctx context.Context,
	kind domain.EntityKind,
	startCursor string,
	match func(json.RawMessage) (bool, error),
) (int, error) {
	count := 0
	cursor := startCursor
	seen := map[string]struct{}{"": {}, startCursor: {}}
	batch := max(c.pageLimit, 256)
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		raws, next, err := c.entities.Scan(ctx, kind, cursor, batch)
		if err != nil {
			return 0, err
		}
		for _, raw := range raws {
			ok, err := match(raw)
			if err != nil {
				return 0, err
			}
			if ok {
				count++
			}
		}
		if next == "" {
			return count, nil
		}
		if _, dup := seen[next]; dup {
			return 0, fmt.Errorf("pagination cursor did not advance")
		}
		seen[next] = struct{}{}
		cursor = next
	}
}

func (c *Collector) collectAttempts(ctx context.Context) ([]telemetryhttp.ActiveAttempt, int, bool, error) {
	if reader, ok := c.entities.(activeAttemptIndexReader); ok {
		return collectActiveAttempts(ctx, c.maxItems, c.pageLimit, reader.ListActiveAttempts)
	}
	return collectActiveAttempts(ctx, c.maxItems, c.pageLimit, func(callCtx context.Context, cursor string, limit int) ([]json.RawMessage, string, error) {
		return c.entities.Scan(callCtx, domain.KindAttempt, cursor, limit)
	})
}

func decodeActiveAttempt(raw json.RawMessage) (telemetryhttp.ActiveAttempt, bool, error) {
	var att domain.Attempt
	if err := json.Unmarshal(raw, &att); err != nil {
		return telemetryhttp.ActiveAttempt{}, false, fmt.Errorf("decode attempt: %w", err)
	}
	if !att.State.IsActive() {
		return telemetryhttp.ActiveAttempt{}, false, nil
	}
	return telemetryhttp.ActiveAttempt{
		AttemptId: att.ID,
		JobId:     att.JobID,
		SystemId:  att.SystemID,
		State:     telemetryhttp.ActiveAttemptState(att.State),
	}, true, nil
}

func collectActiveAttempts(
	ctx context.Context,
	maxItems int,
	pageLimit int,
	fetch func(context.Context, string, int) ([]json.RawMessage, string, error),
) ([]telemetryhttp.ActiveAttempt, int, bool, error) {
	items := make([]telemetryhttp.ActiveAttempt, 0)
	cursor := ""
	seen := map[string]struct{}{"": {}}
	maxPages := max(maxItems, 1)
	total := 0
	for range maxPages {
		if err := ctx.Err(); err != nil {
			return nil, 0, false, err
		}
		raws, next, err := fetch(ctx, cursor, pageLimit)
		if err != nil {
			return nil, 0, false, err
		}
		for _, raw := range raws {
			active, ok, err := decodeActiveAttempt(raw)
			if err != nil {
				return nil, 0, false, err
			}
			if !ok {
				continue
			}
			total++
			if len(items) < maxItems {
				items = append(items, active)
				continue
			}
			return items, total, true, nil
		}
		if next == "" {
			return items, total, false, nil
		}
		if len(items) >= maxItems {
			return items, total, true, nil
		}
		if _, dup := seen[next]; dup {
			return nil, 0, false, fmt.Errorf("pagination cursor did not advance")
		}
		seen[next] = struct{}{}
		cursor = next
	}
	return nil, 0, false, fmt.Errorf("pagination exceeded page limit")
}

func collectDecodedPages[T any](
	ctx context.Context,
	entities EntityReader,
	kind domain.EntityKind,
	maxItems int,
	pageLimit int,
) ([]T, int, bool, error) {
	items, total, truncated, _, err := scanDecodedKind[T](ctx, entities, kind, maxItems, pageLimit)
	return items, total, truncated, err
}

func scanDecodedKind[T any](
	ctx context.Context,
	entities EntityReader,
	kind domain.EntityKind,
	maxItems int,
	pageLimit int,
) ([]T, int, bool, string, error) {
	items := make([]T, 0)
	cursor := ""
	seen := map[string]struct{}{"": {}}
	maxPages := max(maxItems, 1)
	total := 0
	for range maxPages {
		if err := ctx.Err(); err != nil {
			return nil, 0, false, "", err
		}
		raws, next, err := entities.Scan(ctx, kind, cursor, pageLimit)
		if err != nil {
			return nil, 0, false, "", err
		}
		decoded := make([]T, 0, len(raws))
		for _, raw := range raws {
			var item T
			if err := json.Unmarshal(raw, &item); err != nil {
				return nil, 0, false, "", fmt.Errorf("decode %s: %w", kind, err)
			}
			decoded = append(decoded, item)
		}
		total += len(decoded)
		remaining := maxItems - len(items)
		if remaining > 0 {
			if len(decoded) > remaining {
				items = append(items, decoded[:remaining]...)
				return items, total, true, next, nil
			}
			items = append(items, decoded...)
		}
		if next == "" {
			return items, total, false, "", nil
		}
		if len(items) >= maxItems {
			return items, total, true, next, nil
		}
		if _, dup := seen[next]; dup {
			return nil, 0, false, "", fmt.Errorf("pagination cursor did not advance")
		}
		seen[next] = struct{}{}
		cursor = next
	}
	return nil, 0, false, "", fmt.Errorf("pagination exceeded page limit")
}
