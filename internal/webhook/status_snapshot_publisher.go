package webhook

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// StatusSnapshotEventType is the outbound webhook event type subscribed to on
// /v1/control/webhooks/out for pushing canonical fleet snapshots to
// chefgroep-status.
//
// Class A protocol constant.
// source: https://github.com/GroepOnline/chefgroep-status/blob/main/contracts/openapi.yaml
// checked: 2026-12-22
const StatusSnapshotEventType = "orchestra.status.snapshot"

// StatusProviderSlug is the canonical provider slug registered in
// chefgroep-status for Smart-load-orchestra snapshots.
//
// Class A protocol constant.
// source: https://github.com/GroepOnline/chefgroep-status/blob/main/contracts/openapi.yaml
// checked: 2026-12-22
const StatusProviderSlug = "orchestra"

// SnapshotDeliverer is the outbound delivery port satisfied by
// *SubscriptionDispatcher.
type SnapshotDeliverer interface {
	DeliverWithRetries(ctx context.Context, subID string, del Delivery, maxAttempts int) (Result, error)
}

// StatusSnapshotPublisherConfig configures a StatusSnapshotPublisher.
// Operational limits (ScanPageSize, MaxAttempts, FreshnessSeconds) are supplied
// by the caller so policy values never live as hardcoded package constants.
type StatusSnapshotPublisherConfig struct {
	ScopeKey         string
	ScanPageSize     int
	MaxAttempts      int
	FreshnessSeconds int
	InitialSequence  int64
	Now              func() time.Time
}

// StatusSnapshotEnvelope is the canonical push payload accepted by
// chefgroep-status POST /v1/projects/{projectId}/provider-snapshots.
type StatusSnapshotEnvelope struct {
	Provider         string         `json:"provider"`
	ScopeKey         string         `json:"scope_key"`
	ObservedAt       string         `json:"observed_at"`
	SequenceID       int64          `json:"sequence_id"`
	FreshnessSeconds int            `json:"freshness_seconds,omitempty"`
	Snapshot         StatusSnapshot `json:"snapshot"`
}

// StatusSnapshot summarizes runners, pools, and job queue depth.
type StatusSnapshot struct {
	Runners []StatusRunner `json:"runners"`
	Pools   []StatusPool   `json:"pools"`
	Queue   StatusQueue    `json:"queue"`
}

// StatusRunner is one Orchestra execution system projected for status reporting.
type StatusRunner struct {
	ID             string   `json:"id"`
	PoolID         string   `json:"pool_id"`
	Status         string   `json:"status"`
	Busy           bool     `json:"busy"`
	Labels         []string `json:"labels"`
	MaxConcurrency int64    `json:"max_concurrency"`
}

// StatusPool summarizes runner capacity per Orchestra pool.
type StatusPool struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	ActiveRunners int    `json:"active_runners"`
	TotalRunners  int    `json:"total_runners"`
}

// StatusQueue summarizes active job counts by lifecycle state.
type StatusQueue struct {
	Queued      int `json:"queued"`
	Dispatching int `json:"dispatching"`
	Running     int `json:"running"`
	Reconciling int `json:"reconciling"`
}

// StatusSnapshotPublisher builds canonical Orchestra runner/pool/queue
// snapshots from EntityStore and pushes them via Standard Webhooks v1 to all
// /v1/control/webhooks/out subscriptions subscribed to StatusSnapshotEventType.
type StatusSnapshotPublisher struct {
	cfg       StatusSnapshotPublisherConfig
	entities  domain.EntityStore
	deliverer SnapshotDeliverer
	now       func() time.Time
	seq       atomic.Int64
}

// NewStatusSnapshotPublisher validates configuration and constructs a
// StatusSnapshotPublisher.
func NewStatusSnapshotPublisher(cfg StatusSnapshotPublisherConfig, entities domain.EntityStore, deliverer SnapshotDeliverer) (*StatusSnapshotPublisher, error) {
	if strings.TrimSpace(cfg.ScopeKey) == "" {
		return nil, fmt.Errorf("webhook: status snapshot scope_key is required")
	}
	if cfg.ScanPageSize <= 0 {
		return nil, fmt.Errorf("webhook: status snapshot scan_page_size must be positive")
	}
	if cfg.MaxAttempts <= 0 {
		return nil, fmt.Errorf("webhook: status snapshot max_attempts must be positive")
	}
	if cfg.FreshnessSeconds < 0 {
		return nil, fmt.Errorf("webhook: status snapshot freshness_seconds must be non-negative")
	}
	if entities == nil {
		return nil, fmt.Errorf("webhook: entity store is required")
	}
	if deliverer == nil {
		return nil, fmt.Errorf("webhook: snapshot deliverer is required")
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	cfg.ScopeKey = strings.TrimSpace(cfg.ScopeKey)
	p := &StatusSnapshotPublisher{
		cfg:       cfg,
		entities:  entities,
		deliverer: deliverer,
		now:       nowFn,
	}
	if cfg.InitialSequence > 0 {
		p.seq.Store(cfg.InitialSequence)
	}
	return p, nil
}

// BuildEnvelope scans systems, pools, and jobs from EntityStore and builds a
// canonical StatusSnapshotEnvelope with a strictly increasing sequence_id.
func (p *StatusSnapshotPublisher) BuildEnvelope(ctx context.Context) (StatusSnapshotEnvelope, error) {
	systems, err := scanAllEntities[domain.System](ctx, p.entities, domain.KindSystem, p.cfg.ScanPageSize)
	if err != nil {
		return StatusSnapshotEnvelope{}, fmt.Errorf("webhook: scan systems: %w", err)
	}
	pools, err := scanAllEntities[domain.Pool](ctx, p.entities, domain.KindPool, p.cfg.ScanPageSize)
	if err != nil {
		return StatusSnapshotEnvelope{}, fmt.Errorf("webhook: scan pools: %w", err)
	}
	jobs, err := scanAllEntities[domain.Job](ctx, p.entities, domain.KindJob, p.cfg.ScanPageSize)
	if err != nil {
		return StatusSnapshotEnvelope{}, fmt.Errorf("webhook: scan jobs: %w", err)
	}

	runners, activeByPool, totalByPool := projectStatusRunners(systems)
	poolSummaries := projectStatusPools(pools, activeByPool, totalByPool)
	queue := projectStatusQueue(jobs)

	seq := p.seq.Add(1)
	return StatusSnapshotEnvelope{
		Provider:         StatusProviderSlug,
		ScopeKey:         p.cfg.ScopeKey,
		ObservedAt:       p.now().UTC().Format(time.RFC3339),
		SequenceID:       seq,
		FreshnessSeconds: p.cfg.FreshnessSeconds,
		Snapshot: StatusSnapshot{
			Runners: runners,
			Pools:   poolSummaries,
			Queue:   queue,
		},
	}, nil
}

// Publish builds the current snapshot envelope and delivers it to every
// outbound webhook destination subscribed to StatusSnapshotEventType.
func (p *StatusSnapshotPublisher) Publish(ctx context.Context) ([]Result, error) {
	subs, err := scanAllEntities[domain.WebhookDestination](ctx, p.entities, domain.KindWebhookDestination, p.cfg.ScanPageSize)
	if err != nil {
		return nil, fmt.Errorf("webhook: scan webhook destinations: %w", err)
	}
	targets := filterSnapshotSubscriptions(subs)
	if len(targets) == 0 {
		return nil, nil
	}

	env, err := p.BuildEnvelope(ctx)
	if err != nil {
		return nil, err
	}
	payload, err := json.Marshal(env)
	if err != nil {
		return nil, fmt.Errorf("webhook: marshal status snapshot: %w", err)
	}

	results := make([]Result, 0, len(targets))
	var firstErr error
	for _, sub := range targets {
		del := Delivery{
			ID:         fmt.Sprintf("snap_%s_%d", sub.ID, env.SequenceID),
			Endpoint:   sub.Endpoint,
			EventType:  StatusSnapshotEventType,
			Payload:    payload,
			SecretRefs: append([]string(nil), sub.SecretRefs...),
		}
		res, dlqErr := p.deliverer.DeliverWithRetries(ctx, sub.ID, del, p.cfg.MaxAttempts)
		results = append(results, res)
		if dlqErr != nil && firstErr == nil {
			firstErr = dlqErr
		}
	}
	return results, firstErr
}

func scanAllEntities[T any](ctx context.Context, store domain.EntityStore, kind domain.EntityKind, pageSize int) ([]T, error) {
	var out []T
	cursor := ""
	for {
		rawItems, next, err := store.Scan(ctx, kind, cursor, pageSize)
		if err != nil {
			return nil, err
		}
		for _, raw := range rawItems {
			var item T
			if err := json.Unmarshal(raw, &item); err != nil {
				return nil, fmt.Errorf("decode %s: %w", kind, err)
			}
			out = append(out, item)
		}
		if next == "" {
			break
		}
		if next == cursor {
			return nil, fmt.Errorf("scan %s stalled at cursor %q", kind, cursor)
		}
		cursor = next
	}
	return out, nil
}

func filterSnapshotSubscriptions(subs []domain.WebhookDestination) []domain.WebhookDestination {
	var matched []domain.WebhookDestination
	for _, sub := range subs {
		if slices.Contains(sub.EventTypes, StatusSnapshotEventType) {
			matched = append(matched, sub)
		}
	}
	sort.Slice(matched, func(i, j int) bool {
		return matched[i].ID < matched[j].ID
	})
	return matched
}

func projectStatusRunners(systems []domain.System) ([]StatusRunner, map[string]int, map[string]int) {
	runners := make([]StatusRunner, 0, len(systems))
	activeByPool := make(map[string]int)
	totalByPool := make(map[string]int)
	for _, sys := range systems {
		labels := make([]string, len(sys.Labels))
		copy(labels, sys.Labels)
		runners = append(runners, StatusRunner{
			ID:             sys.ID,
			PoolID:         sys.PoolID,
			Status:         string(sys.Status),
			Busy:           false,
			Labels:         labels,
			MaxConcurrency: sys.MaxConcurrency,
		})
		totalByPool[sys.PoolID]++
		if sys.Status == domain.SystemOnline {
			activeByPool[sys.PoolID]++
		}
	}
	sort.Slice(runners, func(i, j int) bool {
		return runners[i].ID < runners[j].ID
	})
	return runners, activeByPool, totalByPool
}

func projectStatusPools(pools []domain.Pool, activeByPool, totalByPool map[string]int) []StatusPool {
	out := make([]StatusPool, 0, len(pools))
	for _, pool := range pools {
		out = append(out, StatusPool{
			ID:            pool.ID,
			Name:          pool.Name,
			ActiveRunners: activeByPool[pool.ID],
			TotalRunners:  totalByPool[pool.ID],
		})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

func projectStatusQueue(jobs []domain.Job) StatusQueue {
	var q StatusQueue
	for _, job := range jobs {
		switch job.State {
		case domain.JobQueued:
			q.Queued++
		case domain.JobDispatching:
			q.Dispatching++
		case domain.JobRunning:
			q.Running++
		case domain.JobReconciling:
			q.Reconciling++
		}
	}
	return q
}
