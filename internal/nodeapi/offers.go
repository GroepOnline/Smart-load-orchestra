package nodeapi

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/redis/go-redis/v9"
)

func decodeAttemptFields(poolID, attemptID string, fields map[string]string) (Attempt, error) {
	if len(fields) == 0 || fields["state"] == "" {
		return Attempt{}, fmt.Errorf("%w: attempt %q", ErrNotFound, attemptID)
	}
	out := Attempt{
		SchemaVersion:    string(domain.SchemaV1),
		ID:               attemptID,
		budgetAction:     fields["budget_action"],
		claimedAtMs:      parseInt(fields["claimed_ms"]),
		renewedAtMs:      parseInt(fields["renewed_ms"]),
		reconciledAtMs:   parseInt(fields["reconciled_ms"]),
		PoolID:           poolID,
		JobID:            fields["job"],
		SystemID:         fields["sys"],
		FenceToken:       parseInt(fields["fence"]),
		LeaseExpiresAtMs: parseInt(fields["lease_exp"]),
		HandoffMode:      domain.HandoffMode(fields["kind"]),
		IsolationClass:   fields["isolation"],
		EstimatedUnits:   parseInt(fields["estimated_units"]),
		State:            domain.AttemptState(fields["state"]),
		Revision:         parseInt(fields["revision"]),
		CreatedAt:        msTime(parseInt(fields["created_ms"])),
		UpdatedAt:        msTime(parseInt(fields["updated_ms"])),
	}
	return out, applyAttemptOptionalEvidence(fields, attemptID, &out)
}

// ResolveSystemPool loads the system entity and returns its assigned pool ID.
// Long-lived WebSocket channels call this once on connect and re-check on error.
func (s *Service) ResolveSystemPool(ctx context.Context, sysID string) (string, error) {
	sys, err := s.systemAndPool(ctx, sysID)
	if err != nil {
		return "", err
	}
	return sys.PoolID, nil
}

// OfferedAttempts reads the active unexpired pool offer projection for work
// assigned to this system. The canonical entity record is dispatch evidence,
// not the live lease state; using it here would re-offer terminal attempts forever.
func (s *Service) OfferedAttempts(ctx context.Context, sysID string) ([]Attempt, error) {
	poolID, err := s.ResolveSystemPool(ctx, sysID)
	if err != nil {
		return nil, err
	}
	return s.OfferedAttemptsInPool(ctx, poolID, sysID)
}

// OfferedAttemptsInPool queries the runner's per-system offer index
// {pool:<pid>}:sys:<sysId>:offers for unexpired entries (score > nowMs), fetches
// candidate attempt hashes in a single Valkey pipeline, verifies ownership and
// offered state, and prunes any stale non-offered entries.
func (s *Service) OfferedAttemptsInPool(ctx context.Context, poolID, sysID string) ([]Attempt, error) {
	offersKey, err := redisstore.PoolSystemOffersKey(poolID, sysID)
	if err != nil {
		return nil, err
	}
	c, err := s.cmd(ctx, offersKey)
	if err != nil {
		return nil, err
	}
	out := make([]Attempt, 0)
	var staleIDs []any
	offset := int64(0)
	nowMs := s.deps.Store.NowMs()
	for len(out) < s.cfg.ChannelPageLimit {
		ids, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
			Key:     offersKey,
			Start:   "(" + strconv.FormatInt(nowMs, 10),
			Stop:    "+inf",
			ByScore: true,
			Offset:  offset,
			Count:   int64(s.cfg.ChannelPageLimit),
		}).Result()
		if err != nil {
			return nil, fmt.Errorf("nodeapi: scan runner offers: %w", err)
		}
		if len(ids) == 0 {
			break
		}
		offset += int64(len(ids))
		page, stale, err := s.readOfferedAttemptsPage(ctx, c, poolID, sysID, ids, s.cfg.ChannelPageLimit-len(out))
		if err != nil {
			return nil, err
		}
		out = append(out, page...)
		staleIDs = append(staleIDs, stale...)
		if len(ids) < s.cfg.ChannelPageLimit {
			break
		}
	}
	if len(staleIDs) > 0 {
		_ = c.ZRem(ctx, offersKey, staleIDs...).Err()
	}
	return out, nil
}

func (s *Service) readOfferedAttemptsPage(ctx context.Context, c redis.Cmdable, poolID, sysID string, ids []string, limit int) ([]Attempt, []any, error) {
	pipe := c.Pipeline()
	cmds := make([]*redis.MapStringStringCmd, len(ids))
	var stale []any
	queued := 0
	for i, attemptID := range ids {
		attKey, err := redisstore.PoolAttemptKey(poolID, attemptID)
		if err != nil {
			stale = append(stale, attemptID)
			continue
		}
		cmds[i] = pipe.HGetAll(ctx, attKey)
		queued++
	}
	if queued > 0 {
		if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
			return nil, nil, fmt.Errorf("nodeapi: pipeline read offered attempts: %w", err)
		}
	}
	page := make([]Attempt, 0, min(queued, limit))
	for i, attemptID := range ids {
		if cmds[i] == nil {
			continue
		}
		fields, err := cmds[i].Result()
		if err != nil {
			return nil, nil, fmt.Errorf("nodeapi: read offered attempt %q: %w", attemptID, err)
		}
		projection, err := decodeAttemptFields(poolID, attemptID, fields)
		if errors.Is(err, ErrNotFound) {
			stale = append(stale, attemptID)
			continue
		}
		if err != nil {
			return nil, nil, err
		}
		if projection.SystemID != sysID || projection.State != domain.AttemptOffered {
			stale = append(stale, attemptID)
			continue
		}
		if len(page) < limit {
			page = append(page, projection)
		}
	}
	return page, stale, nil
}

func (s *Service) pruneReapedOffer(ctx context.Context, poolID string, att Attempt) {
	if att.SystemID == "" {
		return
	}
	offersKey, err := redisstore.PoolSystemOffersKey(poolID, att.SystemID)
	if err != nil {
		return
	}
	c, err := s.cmd(ctx, offersKey)
	if err != nil {
		return
	}
	_ = c.ZRem(ctx, offersKey, att.ID).Err()
}
