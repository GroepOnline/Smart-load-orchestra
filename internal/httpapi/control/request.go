package control

import (
	"context"
	"slices"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func mutationOptions(ctx context.Context, idempotencyKey string, dryRun *bool) controlsvc.MutateOptions {
	return mutationOptionsForTenant(ctx, idempotencyKey, dryRun, "")
}

func mutationOptionsForTenant(ctx context.Context, idempotencyKey string, dryRun *bool, tenantID string) controlsvc.MutateOptions {
	opts := controlsvc.MutateOptions{
		IdempotencyKey: idempotencyKey,
		DryRun:         dryRun != nil && *dryRun,
		TenantID:       tenantID,
	}
	if principal, ok := auth.PrincipalFromContext(ctx); ok && principal != nil {
		opts.Reviewer = principal.Subject
		opts.Scopes = slices.Clone(principal.Scopes)
	}
	return opts
}

func conditionalMutationOptions(ctx context.Context, ifMatch string, dryRun *bool) controlsvc.MutateOptions {
	return conditionalMutationOptionsWithKey(ctx, "", ifMatch, dryRun)
}

func conditionalMutationOptionsWithKey(ctx context.Context, idempotencyKey, ifMatch string, dryRun *bool) controlsvc.MutateOptions {
	opts := mutationOptions(ctx, idempotencyKey, dryRun)
	if ifMatch != "" {
		opts.Precondition.IfMatch = &ifMatch
	}
	return opts
}

func listCursor(cursor *string) string {
	if cursor == nil {
		return ""
	}
	return *cursor
}

func listJobFilterAndLimit(params ListJobParams, defaultLimit int) (controlsvc.JobListFilter, int, error) {
	var filter controlsvc.JobListFilter
	if params.State != nil {
		state := domain.JobState(string(*params.State))
		filter.State = &state
	}
	if params.TenantId != nil {
		tenantID := *params.TenantId
		filter.TenantID = &tenantID
	}
	if params.RepositoryId != nil {
		repoID := *params.RepositoryId
		filter.RepositoryID = &repoID
	}
	if params.PoolId != nil {
		poolID := *params.PoolId
		filter.PoolID = &poolID
	}
	limit := defaultLimit
	if params.Limit != nil {
		if *params.Limit < 1 {
			return controlsvc.JobListFilter{}, 0, transportBadRequest("limit must be a positive integer")
		}
		limit = *params.Limit
	}
	return filter, limit, nil
}

func listRegistrationFilterAndLimit(params ListRegistrationParams, defaultLimit int) (*domain.RegistrationStatus, int, error) {
	var status *domain.RegistrationStatus
	if params.Status != nil {
		s := domain.RegistrationStatus(string(*params.Status))
		if !s.Valid() {
			return nil, 0, transportBadRequest("invalid registration status")
		}
		status = &s
	}
	limit := defaultLimit
	if params.Limit != nil {
		if *params.Limit < 1 {
			return nil, 0, transportBadRequest("limit must be a positive integer")
		}
		limit = *params.Limit
	}
	return status, limit, nil
}
