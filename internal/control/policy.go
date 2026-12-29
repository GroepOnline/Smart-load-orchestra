package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// GetIdentity returns the caller's verified subject and scopes.
func (*configPolicyService) GetIdentity(_ context.Context, principal *auth.Principal) (IdentityInfo, error) {
	if principal == nil || principal.Subject == "" {
		return IdentityInfo{}, unauthorized("missing verified principal")
	}
	scopes := make([]string, len(principal.Scopes))
	copy(scopes, principal.Scopes)
	return IdentityInfo{Subject: principal.Subject, Scopes: scopes}, nil
}

// GetCapabilities reports schema count and active planes.
func (s *configPolicyService) GetCapabilities(_ context.Context) CapabilitiesInfo {
	planes := make([]string, len(s.svc.cfg.Planes))
	copy(planes, s.svc.cfg.Planes)
	return CapabilitiesInfo{SchemaCount: s.svc.cfg.SchemaCount, Planes: planes}
}

func (s *configPolicyService) loadActivePolicy(ctx context.Context) (domain.PlatformPolicy, int64, error) {
	raws, _, err := s.svc.deps.Entities.Scan(ctx, domain.KindPlatformPolicy, "", 1)
	if err != nil {
		return domain.PlatformPolicy{}, 0, translateError(err)
	}
	if len(raws) == 0 {
		return domain.PlatformPolicy{}, 0, notFound("platform policy not configured", redisstore.ErrNotFound)
	}
	var pol domain.PlatformPolicy
	if err := json.Unmarshal(raws[0], &pol); err != nil {
		return domain.PlatformPolicy{}, 0, fmt.Errorf("control: decode platform policy: %w", err)
	}
	return pol, pol.Revision, nil
}

// GetPlatformPolicy returns the singleton PlatformPolicy and its revision.
func (s *configPolicyService) GetPlatformPolicy(ctx context.Context) (domain.PlatformPolicy, int64, error) {
	return s.svc.loadActivePolicy(ctx)
}

// PutPlatformPolicy updates the singleton PlatformPolicy with If-Match CAS and
// supports ?dry_run=true without Valkey mutations.
func (s *configPolicyService) PutPlatformPolicy(ctx context.Context, opts MutateOptions, policy domain.PlatformPolicy) (domain.PlatformPolicy, int64, error) {
	var zero domain.PlatformPolicy
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return zero, 0, err
	}
	cur, curRev, err := s.svc.loadActivePolicy(ctx)
	if err != nil {
		return zero, 0, err
	}
	if curRev != pre.revision {
		return zero, 0, preconditionFailed(fmt.Sprintf("policy revision %d != %d", curRev, pre.revision), nil)
	}
	if policy.ID != "" && policy.ID != cur.ID {
		return zero, 0, badRequest(fmt.Sprintf("policy id %q does not match active policy %q", policy.ID, cur.ID), nil)
	}
	policy.ID = cur.ID
	policy.SchemaVersion = domain.SchemaV1
	policy.Revision = curRev + 1
	policy.CreatedAt = cur.CreatedAt
	policy.UpdatedAt = s.svc.nowUTC()

	raw, err := json.Marshal(policy)
	if err != nil {
		return zero, 0, err
	}
	if err := s.svc.validateRawAndDomain(ctx, domain.KindPlatformPolicy, raw, policy.Validate); err != nil {
		return zero, 0, err
	}
	if opts.DryRun {
		return policy, curRev + 1, nil
	}
	newRev, err := s.svc.deps.Entities.Save(ctx, domain.KindPlatformPolicy, raw, pre.revision)
	if err != nil {
		return zero, 0, translateError(err)
	}
	if err := s.svc.emitEvent(ctx, "platform_policy.updated", policy.ID, nil, nil, map[string]any{
		"id":            policy.ID,
		"revision":      newRev,
		"dispatch_mode": policy.DispatchMode,
		"dedupe_policy": policy.DedupePolicy,
	}); err != nil {
		return zero, 0, err
	}
	return policy, newRev, nil
}

// GetSchema returns the stored JSON Schema document and revision for kind.
func (s *configPolicyService) GetSchema(ctx context.Context, kind domain.EntityKind) (json.RawMessage, int64, error) {
	if !kind.Valid() {
		return nil, 0, badRequest(fmt.Sprintf("unknown schema kind %q", kind), domain.ErrUnknownEntityKind)
	}
	doc, rev, err := s.svc.deps.Aux.LoadSchema(ctx, kind)
	if err != nil {
		return nil, 0, translateError(err)
	}
	return doc, rev, nil
}

// PutSchema creates (If-None-Match: *) or updates (If-Match: "rev-<n>") a schema.
func (s *configPolicyService) PutSchema(ctx context.Context, kind domain.EntityKind, opts MutateOptions, doc json.RawMessage) (SchemaResult, error) {
	var zero SchemaResult
	if !kind.Valid() {
		return zero, badRequest(fmt.Sprintf("unknown schema kind %q", kind), domain.ErrUnknownEntityKind)
	}
	pre, err := parsePrecondition(opts.Precondition, true)
	if err != nil {
		return zero, err
	}
	var obj map[string]any
	if err := json.Unmarshal(doc, &obj); err != nil || obj == nil {
		return zero, unprocessable(ErrCodeUnprocessable, "schema body must be a valid JSON object", err)
	}
	if pre.mode == modeIfNoneMatch {
		return s.svc.createSchema(ctx, kind, opts.DryRun, doc)
	}
	return s.svc.updateSchema(ctx, kind, pre.revision, opts.DryRun, doc)
}

func (s *configPolicyService) createSchema(ctx context.Context, kind domain.EntityKind, dryRun bool, doc json.RawMessage) (SchemaResult, error) {
	_, _, err := s.svc.deps.Aux.LoadSchema(ctx, kind)
	if err == nil {
		return SchemaResult{}, preconditionFailed(fmt.Sprintf("schema %q already exists", kind), redisstore.ErrAlreadyExists)
	}
	if !errors.Is(err, redisstore.ErrNotFound) {
		return SchemaResult{}, translateError(err)
	}
	if dryRun {
		return SchemaResult{Document: doc, Revision: 1, Created: true}, nil
	}
	if err := s.svc.deps.Aux.CreateSchema(ctx, kind, doc); err != nil {
		return SchemaResult{}, translateError(err)
	}
	if err := s.svc.emitEvent(ctx, "schema.created", string(kind), nil, nil, map[string]any{"kind": string(kind), "revision": int64(1)}); err != nil {
		return SchemaResult{}, err
	}
	return SchemaResult{Document: doc, Revision: 1, Created: true}, nil
}

func (s *configPolicyService) updateSchema(ctx context.Context, kind domain.EntityKind, expectedRev int64, dryRun bool, doc json.RawMessage) (SchemaResult, error) {
	_, curRev, err := s.svc.deps.Aux.LoadSchema(ctx, kind)
	if err != nil {
		return SchemaResult{}, translateError(err)
	}
	if curRev != expectedRev {
		return SchemaResult{}, preconditionFailed(fmt.Sprintf("schema revision %d != %d", curRev, expectedRev), redisstore.ErrRevisionMismatch)
	}
	if dryRun {
		return SchemaResult{Document: doc, Revision: curRev + 1, Created: false}, nil
	}
	newRev, err := s.svc.deps.Aux.SaveSchema(ctx, kind, doc, expectedRev)
	if err != nil {
		return SchemaResult{}, translateError(err)
	}
	if err := s.svc.emitEvent(ctx, "schema.updated", string(kind), nil, nil, map[string]any{"kind": string(kind), "revision": newRev}); err != nil {
		return SchemaResult{}, err
	}
	return SchemaResult{Document: doc, Revision: newRev, Created: false}, nil
}

// DeleteSchema deletes a stored schema with If-Match CAS.
func (s *configPolicyService) DeleteSchema(ctx context.Context, kind domain.EntityKind, opts MutateOptions) error {
	if !kind.Valid() {
		return badRequest(fmt.Sprintf("unknown schema kind %q", kind), domain.ErrUnknownEntityKind)
	}
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return err
	}
	_, curRev, err := s.svc.deps.Aux.LoadSchema(ctx, kind)
	if err != nil {
		return translateError(err)
	}
	if curRev != pre.revision {
		return preconditionFailed(fmt.Sprintf("schema revision %d != %d", curRev, pre.revision), redisstore.ErrRevisionMismatch)
	}
	if opts.DryRun {
		return nil
	}
	if err := s.svc.deps.Aux.RemoveSchema(ctx, kind, pre.revision); err != nil {
		return translateError(err)
	}
	return s.svc.emitEvent(ctx, "schema.deleted", string(kind), nil, nil, map[string]any{"kind": string(kind)})
}

// GetAdapterType returns a registered AdapterType by ID (adt_...) or AdapterName.
func (s *configPolicyService) GetAdapterType(ctx context.Context, idOrName string) (domain.AdapterType, int64, error) {
	var zero domain.AdapterType
	if idOrName == "" {
		return zero, 0, badRequest("adapter type identifier is required", nil)
	}
	if err := domain.ValidateEntityID(domain.KindAdapterType, idOrName); err == nil {
		return getEntity[domain.AdapterType](ctx, s.svc, domain.KindAdapterType, idOrName)
	}
	if !domain.AdapterName(idOrName).Valid() {
		return zero, 0, notFound(fmt.Sprintf("unknown adapter type %q", idOrName), redisstore.ErrNotFound)
	}
	cursor := ""
	for {
		page, err := listEntities[domain.AdapterType](ctx, s.svc, domain.KindAdapterType, cursor, s.svc.cfg.MaxPageLimit)
		if err != nil {
			return zero, 0, err
		}
		for _, item := range page.Items {
			if string(item.Name) == idOrName {
				return item, item.Revision, nil
			}
		}
		if page.NextCursor == "" {
			return zero, 0, notFound(fmt.Sprintf("adapter type %q not found", idOrName), redisstore.ErrNotFound)
		}
		cursor = page.NextCursor
	}
}
