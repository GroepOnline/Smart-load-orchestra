package nodeapi

import (
	"context"
	"encoding/json"
	"fmt"
	"math"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func (s *Service) validateLogBatch(offset int64, messages []string) error {
	if offset < 0 || len(messages) == 0 {
		return fmt.Errorf("%w: offset must be >= 0 and messages non-empty", ErrUnprocessable)
	}
	if len(messages) > s.cfg.MaxLogMessages {
		return fmt.Errorf("%w: too many log messages", ErrUnprocessable)
	}
	for _, msg := range messages {
		if int64(len(msg)) > s.cfg.MaxLogMessageBytes {
			return fmt.Errorf("%w: log message exceeds max bytes", ErrUnprocessable)
		}
	}
	if offset > math.MaxInt64-int64(len(messages)) {
		return fmt.Errorf("%w: log offset overflow", ErrUnprocessable)
	}
	return nil
}

// AppendAttemptLogs validates the live lease and appends the bounded log
// batch atomically in the pool slot. The append is keyed monotonically by the
// runner-supplied offset, making exact replays converge on the same fields.
func (s *Service) AppendAttemptLogs(ctx context.Context, sysID, attemptID string, fence, offset int64, messages []string, idemKey string, rawBody []byte) error {
	if err := s.validateLogBatch(offset, messages); err != nil {
		return err
	}
	rec, err := s.beginIdem(ctx, "logs/"+attemptID, idemKey, rawBody)
	if err != nil {
		return err
	}
	replay := rec.Outcome == redisstore.IdemReplay
	sys, err := s.systemAndPool(ctx, sysID)
	if err != nil {
		if !replay {
			s.abortIdem(ctx, "logs/"+attemptID, idemKey, rawBody)
		}
		return err
	}
	if replay {
		before, err := s.readAttempt(ctx, sys.PoolID, attemptID)
		if err != nil {
			return err
		}
		return validateAttemptHolderFence(before, sysID, &fence)
	}
	if err := s.deps.Store.AppendAttemptLogs(ctx, sys.PoolID, sysID, attemptID, fence, offset, messages, s.cfg.MaxStoredLogLines, s.cfg.LogRetentionTTL, s.cfg.WritePin); err != nil {
		return s.translateLeaseFailure(ctx, "logs/"+attemptID, idemKey, rawBody, err)
	}
	body, _ := json.Marshal(map[string]string{"id": attemptID, "state": "accepted"})
	return s.commitIdem(ctx, "logs/"+attemptID, idemKey, rawBody, 202, body)
}
