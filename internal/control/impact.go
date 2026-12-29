package control

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type impactDedupeDecision struct {
	identitySHA256   string
	scanFresh        bool
	unknownChanges   bool
	reuseDecision    domain.ImpactReuseDecision
	reusedJobID      *string
	supersededJobIDs []string
	reason           string
}

func newImpactDedupeDecision(job domain.Job, now time.Time, policy domain.DedupePolicy) *impactDedupeDecision {
	if job.Impact == nil {
		return nil
	}
	decision := &impactDedupeDecision{
		identitySHA256:   job.ImpactIdentitySHA256(),
		scanFresh:        job.Impact.ScanFreshAt(now),
		unknownChanges:   job.Impact.UnknownChanges,
		reuseDecision:    domain.ImpactReuseNone,
		supersededJobIDs: []string{},
	}
	switch {
	case job.Impact.UnknownChanges:
		decision.reason = "unknown_changes"
	case !decision.scanFresh:
		decision.reason = "stale_scan"
	case policy == domain.DedupeNone:
		decision.reason = "dedupe_policy_none"
	default:
		decision.reason = "no_queued_match"
	}
	return decision
}

func (d *impactDedupeDecision) reusable() bool {
	return d != nil && d.scanFresh && !d.unknownChanges
}

func (d *impactDedupeDecision) matches(job, existing domain.Job) bool {
	if job.Impact == nil {
		return existing.Impact == nil && existing.IdempotencyKey == job.IdempotencyKey
	}
	if existing.Impact == nil || !d.reusable() {
		return false
	}
	return existing.ImpactIdentitySHA256() == d.identitySHA256
}

func (d *impactDedupeDecision) markDrop(jobID string) {
	id := jobID
	d.reuseDecision = domain.ImpactReuseDropQueued
	d.reusedJobID = &id
	d.supersededJobIDs = []string{}
	d.reason = "reused_queued_match"
}

func (d *impactDedupeDecision) markSuperseded(jobs []domain.Job) {
	if len(jobs) == 0 {
		return
	}
	ids := make([]string, 0, len(jobs))
	for _, job := range jobs {
		ids = append(ids, job.ID)
	}
	d.reuseDecision = domain.ImpactReuseSupersede
	d.supersededJobIDs = ids
	d.reason = "superseded_queued_matches"
}

func (d *impactDedupeDecision) traceImpact(job domain.Job) *domain.TraceImpact {
	if d == nil || job.Impact == nil {
		return nil
	}
	inputs := *job.Impact
	inputs.DependencyClosure = append([]domain.ImpactDependency{}, job.Impact.DependencyClosure...)
	var reused *string
	if d.reusedJobID != nil {
		id := *d.reusedJobID
		reused = &id
	}
	return &domain.TraceImpact{
		IdentitySHA256:   d.identitySHA256,
		Inputs:           inputs,
		ScanFresh:        d.scanFresh,
		ReuseDecision:    d.reuseDecision,
		ReusedJobID:      reused,
		SupersededJobIDs: append([]string{}, d.supersededJobIDs...),
		Reason:           d.reason,
	}
}

func impactAdmissionTraceID(jobID string) string {
	return deterministicEntityID(domain.KindDecisionTrace, "impact", "admission", jobID)
}

func (s *dispatchService) persistImpactAdmissionTrace(ctx context.Context, job domain.Job, decision *impactDedupeDecision) error {
	if decision == nil {
		return nil
	}
	now := s.svc.nowUTC()
	traceJobID := job.ID
	if decision.reusedJobID != nil {
		traceJobID = *decision.reusedJobID
	}
	trace := domain.DecisionTrace{
		Envelope: domain.Envelope{
			ID:            impactAdmissionTraceID(job.ID),
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		JobID:          traceJobID,
		FromSystemID:   nil,
		ToSystemID:     nil,
		Candidates:     []domain.TraceCandidate{},
		TierEscalation: false,
		Impact:         decision.traceImpact(job),
	}
	raw, err := json.Marshal(trace)
	if err != nil {
		return err
	}
	if err := s.svc.validateRawAndDomain(ctx, domain.KindDecisionTrace, raw, trace.Validate); err != nil {
		return err
	}
	if err := s.svc.deps.Entities.Create(ctx, domain.KindDecisionTrace, raw); err != nil && !errors.Is(err, redisstore.ErrAlreadyExists) {
		return translateError(err)
	}
	return s.svc.emitEventWithID(ctx, deterministicEventID("control-impact-admission-v1", trace.ID), "job.impact_decision", trace.ID, nil, nil, map[string]any{
		"trace_id":         trace.ID,
		"job_id":           traceJobID,
		"requested_job_id": job.ID,
		"reused_job_id":    decision.reusedJobID,
		"identity":         decision.identitySHA256,
		"reuse_decision":   decision.reuseDecision,
	})
}
