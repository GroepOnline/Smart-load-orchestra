package control

import (
	"context"
	"slices"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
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
