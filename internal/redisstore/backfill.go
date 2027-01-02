package redisstore

import "context"

// BackfillControlPlaneSecondaryIndexes populates all control-plane secondary
// indexes in bounded scan batches.
func (s *EntityStore) BackfillControlPlaneSecondaryIndexes(ctx context.Context, batchSize int) error {
	steps := []func() error{
		func() error { _, err := s.BackfillJobSecondaryIndexes(ctx, batchSize); return err },
		func() error { _, err := s.BackfillRegistrationStatusIndexes(ctx, batchSize); return err },
		func() error { _, err := s.BackfillPoolIndexes(ctx, batchSize); return err },
		func() error { _, err := s.BackfillSystemDrainingIndex(ctx, batchSize); return err },
		func() error { return s.BackfillAllPoolSystemLeases(ctx, batchSize) },
		func() error { _, err := s.BackfillApprovalSecondaryIndexes(ctx, batchSize); return err },
		func() error { _, err := s.BackfillTenantQuotaIndexes(ctx, batchSize); return err },
		func() error { _, err := s.BackfillEventSecondaryIndexes(ctx, batchSize); return err },
		func() error { _, err := s.BackfillEventTriggerIndexes(ctx, batchSize); return err },
		func() error { _, err := s.BackfillAttemptJobIndexes(ctx, batchSize); return err },
		func() error { _, err := s.BackfillAttemptActiveIndex(ctx, batchSize); return err },
		func() error { _, err := s.BackfillAttemptCacheTelemetryRollup(ctx, batchSize); return err },
		func() error { _, err := s.BackfillDecisionTraceCreatedIndex(ctx, batchSize); return err },
	}
	for _, step := range steps {
		if err := step(); err != nil {
			return err
		}
	}
	return nil
}
