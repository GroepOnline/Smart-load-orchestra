package nodeapi

import (
	"context"
	"encoding/json"
	"fmt"
	"math"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func (s *attemptLifecycleService) validateLogBatch(offset int64, messages []string) error {
	if offset < 0 || len(messages) == 0 {
		return fmt.Errorf("%w: offset must be >= 0 and messages non-empty", ErrUnprocessable)
	}
	if len(messages) > s.svc.cfg.MaxLogMessages {
		return fmt.Errorf("%w: too many log messages", ErrUnprocessable)
	}
	for _, msg := range messages {
		if int64(len(msg)) > s.svc.cfg.MaxLogMessageBytes {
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
func (s *attemptLifecycleService) AppendAttemptLogs(ctx context.Context, sysID, attemptID string, fence, offset int64, messages []string, idemKey string, rawBody []byte) error {
	if err := s.svc.validateLogBatch(offset, messages); err != nil {
		return err
	}
	rec, err := s.svc.beginIdem(ctx, "logs/"+attemptID, idemKey, rawBody)
	if err != nil {
		return err
	}
	replay := rec.Outcome == redisstore.IdemReplay
	sys, err := s.svc.systemAndPool(ctx, sysID)
	if err != nil {
		if !replay {
			s.svc.abortIdem(ctx, "logs/"+attemptID, idemKey, rawBody)
		}
		return err
	}
	if replay {
		before, err := s.svc.readAttempt(ctx, sys.PoolID, attemptID)
		if err != nil {
			return err
		}
		return validateAttemptHolderFence(before, sysID, &fence)
	}
	redactedMessages := redact.DefaultPatternRedactor().RedactBatch(messages, s.svc.cfg.MaxLogMessageBytes)
	if err := s.svc.deps.Store.AppendAttemptLogs(ctx, sys.PoolID, sysID, attemptID, fence, offset, redactedMessages, s.svc.cfg.MaxStoredLogLines, s.svc.cfg.LogRetentionTTL, s.svc.cfg.WritePin); err != nil {
		return s.svc.translateLeaseFailure(ctx, "logs/"+attemptID, idemKey, rawBody, err)
	}
	body, _ := json.Marshal(map[string]string{"id": attemptID, "state": "accepted"})
	return s.svc.commitIdem(ctx, "logs/"+attemptID, idemKey, rawBody, 202, body)
}
