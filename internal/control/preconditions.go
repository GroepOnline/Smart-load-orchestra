package control

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type preconditionMode int

const (
	modeIfMatch preconditionMode = iota + 1
	modeIfNoneMatch
)

type parsedPrecondition struct {
	mode     preconditionMode
	revision int64
}

func parsePrecondition(p Precondition, allowIfNoneMatch bool) (parsedPrecondition, error) {
	hasMatch := p.IfMatch != nil
	hasNone := p.IfNoneMatch != nil
	if hasMatch && hasNone {
		return parsedPrecondition{}, badRequest("If-Match and If-None-Match cannot both be specified", nil)
	}
	if !hasMatch && !hasNone {
		return parsedPrecondition{}, preconditionRequired("If-Match precondition header is required", nil)
	}
	if hasNone {
		if !allowIfNoneMatch {
			return parsedPrecondition{}, badRequest("If-None-Match is not supported on this operation", nil)
		}
		if *p.IfNoneMatch != "*" {
			return parsedPrecondition{}, badRequest("If-None-Match must be '*'", nil)
		}
		return parsedPrecondition{mode: modeIfNoneMatch}, nil
	}
	rev, err := domain.ParseETag(*p.IfMatch)
	if err != nil {
		return parsedPrecondition{}, badRequest(err.Error(), err)
	}
	return parsedPrecondition{mode: modeIfMatch, revision: rev}, nil
}

func validateIdempotencyKey(key string) error {
	if strings.TrimSpace(key) == "" || len(key) > 256 || strings.ContainsAny(key, "\r\n") {
		return badRequest("invalid or missing Idempotency-Key", nil)
	}
	return nil
}

func normalizeIdempotencyObservationEvidence(op string, payload any) any {
	if op != "create:job" {
		return payload
	}
	job, ok := payload.(domain.Job)
	if !ok || job.Impact == nil {
		return payload
	}
	impact := *job.Impact
	impact.ScannedAt = time.Time{}
	impact.CurrentHeadSHA = ""
	impact.FreshnessRef = ""
	if impact.SourceEvent != nil {
		source := *impact.SourceEvent
		source.ClassificationObservedAt = time.Time{}
		impact.SourceEvent = &source
	}
	job.Impact = &impact
	return job
}

func canonicalRequestHash(op, target string, payload any) (string, error) {
	raw, err := json.Marshal(normalizeIdempotencyObservationEvidence(op, payload))
	if err != nil {
		return "", badRequest("failed to canonicalize request payload", err)
	}
	var normalized any
	if err := json.Unmarshal(raw, &normalized); err != nil {
		return "", badRequest("failed to normalize request payload", err)
	}
	canon, err := json.Marshal(normalized)
	if err != nil {
		return "", badRequest("failed to marshal canonical payload", err)
	}
	h := sha256.New()
	_, _ = h.Write([]byte(op))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(target))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(canon)
	return hex.EncodeToString(h.Sum(nil)), nil
}

func idempotencyTenant(opts MutateOptions) string {
	if opts.TenantID != "" {
		return opts.TenantID
	}
	return "default"
}

type idemOutcome[T any] struct {
	Value    T
	Revision int64
	Status   int
}

// sideEffectFreeError marks validation/precondition failures that happened
// before the operation crossed a store side-effect boundary. Only those errors
// may safely abort an inflight idempotency record.
type sideEffectFreeError struct{ err error }

func (e *sideEffectFreeError) Error() string { return e.err.Error() }
func (e *sideEffectFreeError) Unwrap() error { return e.err }

func beforeSideEffects(err error) error {
	if err == nil {
		return nil
	}
	return &sideEffectFreeError{err: err}
}

func runIdempotent[T any](
	ctx context.Context,
	s *Service,
	opts MutateOptions,
	op string,
	target string,
	reqPayload any,
	candidateID string,
	poolID string,
	fn func(ctx context.Context, assignedID string, recovering bool) (idemOutcome[T], error),
) (idemOutcome[T], error) {
	var zero idemOutcome[T]
	if err := validateIdempotencyKey(opts.IdempotencyKey); err != nil {
		return zero, err
	}
	reqHash, err := canonicalRequestHash(op, target, reqPayload)
	if err != nil {
		return zero, err
	}
	if opts.DryRun {
		return fn(ctx, candidateID, false)
	}

	tenant := idempotencyTenant(opts)
	scopedKey := op + ":" + target + ":" + opts.IdempotencyKey
	rec, err := s.deps.Idempotency.Begin(ctx, tenant, scopedKey, reqHash, candidateID, poolID, s.cfg.IdemInflightTTL)
	if err != nil {
		return zero, translateError(err)
	}
	if rec.Outcome == redisstore.IdemReplay {
		return replayOutcome[T](rec)
	}
	assignedID := rec.ResourceID
	if assignedID == "" {
		assignedID = candidateID
	}
	return executeIdempotent(ctx, s, tenant, scopedKey, reqHash, assignedID, rec.Outcome == redisstore.IdemRecover, fn)
}

func replayOutcome[T any](rec redisstore.IdempotencyRecord) (idemOutcome[T], error) {
	var val T
	if len(rec.Body) > 0 {
		if err := json.Unmarshal(rec.Body, &val); err != nil {
			return idemOutcome[T]{}, fmt.Errorf("control: decode replayed response: %w", err)
		}
	}
	var rev int64
	if rec.ETag != "" {
		if parsed, err := domain.ParseETag(rec.ETag); err == nil {
			rev = parsed
		}
	}
	return idemOutcome[T]{Value: val, Revision: rev, Status: rec.StatusCode}, nil
}

func executeIdempotent[T any](
	ctx context.Context,
	s *Service,
	tenant string,
	scopedKey string,
	reqHash string,
	assignedID string,
	recovering bool,
	fn func(ctx context.Context, assignedID string, recovering bool) (idemOutcome[T], error),
) (idemOutcome[T], error) {
	var zero idemOutcome[T]
	res, err := fn(ctx, assignedID, recovering)
	if err != nil {
		var ar *ApprovalRequiredError
		var sf *sideEffectFreeError
		if !recovering && (errors.As(err, &ar) || errors.As(err, &sf)) {
			if abortErr := s.deps.Idempotency.Abort(ctx, tenant, scopedKey, reqHash); abortErr != nil {
				return zero, translateError(abortErr)
			}
			return zero, err
		}
		// Once fn may have crossed a store side-effect boundary, aborting the
		// inflight record would make a retry mint a second side effect. Recovery
		// mode means an earlier attempt may already have crossed that boundary,
		// so even validation-looking failures keep the record for Phase 2 recovery.
		return zero, err
	}
	body, err := json.Marshal(res.Value)
	if err != nil {
		return zero, err
	}
	etag := ""
	if res.Revision >= 1 {
		etag = domain.ETag(res.Revision)
	}
	status := res.Status
	if status == 0 {
		status = 200
	}
	if err := s.deps.Idempotency.Commit(ctx, tenant, scopedKey, reqHash, status, etag, body, s.cfg.IdemDoneTTL); err != nil {
		return zero, translateError(err)
	}
	return res, nil
}
