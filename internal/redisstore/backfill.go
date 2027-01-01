package redisstore

import "context"

// BackfillControlPlaneSecondaryIndexes populates all control-plane secondary
// indexes in bounded scan batches.
func (s *EntityStore) BackfillControlPlaneSecondaryIndexes(ctx context.Context, batchSize int) error {
	if _, err := s.BackfillJobSecondaryIndexes(ctx, batchSize); err != nil {
		return err
	}
	if _, err := s.BackfillRegistrationStatusIndexes(ctx, batchSize); err != nil {
		return err
	}
	if _, err := s.BackfillPoolIndexes(ctx, batchSize); err != nil {
		return err
	}
	if _, err := s.BackfillSystemDrainingIndex(ctx, batchSize); err != nil {
		return err
	}
	if err := s.BackfillAllPoolSystemLeases(ctx, batchSize); err != nil {
		return err
	}
	if _, err := s.BackfillApprovalSecondaryIndexes(ctx, batchSize); err != nil {
		return err
	}
	if _, err := s.BackfillTenantQuotaIndexes(ctx, batchSize); err != nil {
		return err
	}
	if _, err := s.BackfillEventSecondaryIndexes(ctx, batchSize); err != nil {
		return err
	}
	if _, err := s.BackfillEventTriggerIndexes(ctx, batchSize); err != nil {
		return err
	}
	if _, err := s.BackfillAttemptJobIndexes(ctx, batchSize); err != nil {
		return err
	}
	if _, err := s.BackfillAttemptActiveIndex(ctx, batchSize); err != nil {
		return err
	}
	if _, err := s.BackfillDecisionTraceCreatedIndex(ctx, batchSize); err != nil {
		return err
	}
	return nil
}
