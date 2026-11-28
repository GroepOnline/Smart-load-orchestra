package control

import controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"

func mutationOptions(idempotencyKey string, dryRun *bool) controlsvc.MutateOptions {
	return mutationOptionsForTenant(idempotencyKey, dryRun, "")
}

func mutationOptionsForTenant(idempotencyKey string, dryRun *bool, tenantID string) controlsvc.MutateOptions {
	return controlsvc.MutateOptions{
		IdempotencyKey: idempotencyKey,
		DryRun:         dryRun != nil && *dryRun,
		TenantID:       tenantID,
	}
}

func conditionalMutationOptions(ifMatch string, dryRun *bool) controlsvc.MutateOptions {
	opts := mutationOptions("", dryRun)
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
