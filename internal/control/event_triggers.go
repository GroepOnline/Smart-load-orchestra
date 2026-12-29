package control

import (
	"context"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// ListEventTriggers lists EventTrigger records with cursor pagination.
func (s *Service) ListEventTriggers(ctx context.Context, cursor string, limit int) (ListPage[domain.EventTrigger], error) {
	return listEntities[domain.EventTrigger](ctx, s, domain.KindEventTrigger, cursor, limit)
}

// GetEventTrigger loads an EventTrigger by ID.
func (s *Service) GetEventTrigger(ctx context.Context, id string) (domain.EventTrigger, int64, error) {
	return getEntity[domain.EventTrigger](ctx, s, domain.KindEventTrigger, id)
}

// CreateEventTrigger validates and persists an EventTrigger, enforcing
// Source.cron_priority_cap and workflow step count bounds.
func (s *Service) CreateEventTrigger(ctx context.Context, opts MutateOptions, trigger domain.EventTrigger) (domain.EventTrigger, int64, error) {
	guard := func(ctx context.Context) error {
		return s.enforceTemplateConstraintsWithPrefetch(ctx, trigger.JobTemplate, trigger.WorkflowTemplate, nil)
	}
	return createEntity(ctx, s, domain.KindEventTrigger, opts, trigger,
		func(v *domain.EventTrigger) *domain.Envelope { return &v.Envelope },
		nil,
		guard,
	)
}

// PutEventTrigger updates an EventTrigger with If-Match CAS, enforcing
// Source.cron_priority_cap and workflow step count bounds.
func (s *Service) PutEventTrigger(ctx context.Context, id string, opts MutateOptions, trigger domain.EventTrigger) (domain.EventTrigger, int64, error) {
	guard := func(ctx context.Context) error {
		return s.enforceTemplateConstraintsWithPrefetch(ctx, trigger.JobTemplate, trigger.WorkflowTemplate, nil)
	}
	return putEntity(ctx, s, domain.KindEventTrigger, id, opts, trigger,
		func(v *domain.EventTrigger) *domain.Envelope { return &v.Envelope },
		nil,
		guard,
	)
}

// DeleteEventTrigger deletes an EventTrigger with If-Match CAS.
func (s *Service) DeleteEventTrigger(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s, domain.KindEventTrigger, id, opts, nil)
}
