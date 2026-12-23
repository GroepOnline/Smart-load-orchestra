package control

import (
	"context"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func (s *Service) immutableSystemPoolGuard(id, nextPoolID string) func(context.Context) error {
	return func(ctx context.Context) error {
		cur, _, err := getEntity[domain.System](ctx, s, domain.KindSystem, id)
		if err != nil {
			return err
		}
		if nextPoolID != cur.PoolID {
			return unprocessable(ErrCodeUnprocessable, "system pool_id is immutable", nil)
		}
		return nil
	}
}
