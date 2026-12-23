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

// ErrSystemDecommissioned signals that a system is decommissioned and can no
// longer receive offers on a live node channel.
var ErrSystemDecommissioned = fmt.Errorf("%w: system is decommissioned", ErrConflict)

// ResolveSystemPool loads the system entity and returns its assigned pool ID.
// Long-lived WebSocket channels call this on connect and on a bounded periodic
// interval to detect missing, decommissioned, or re-bound systems.
func (s *Service) ResolveSystemPool(ctx context.Context, sysID string) (string, error) {
	sys, err := s.systemAndPool(ctx, sysID)
	if err != nil {
		return "", err
	}
	if sys.Status == domain.SystemDecommissioned {
		return "", ErrSystemDecommissioned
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

type offerPageCursor struct {
	minScore  int64
	exclusive bool
	seenAtMin map[string]struct{}
	tieOffset int64
}

func newOfferPageCursor(nowMs int64) *offerPageCursor {
	return &offerPageCursor{
		minScore:  nowMs,
		exclusive: true,
		seenAtMin: make(map[string]struct{}),
	}
}

func (c *offerPageCursor) start() string {
	s := strconv.FormatInt(c.minScore, 10)
	if c.exclusive {
		return "(" + s
	}
	return s
}

func (c *offerPageCursor) fetchCount(pageLimit int) int64 {
	if c.tieOffset == 0 && len(c.seenAtMin) > 0 {
		return int64(pageLimit + len(c.seenAtMin))
	}
	return int64(pageLimit)
}

func (c *offerPageCursor) filterUnseen(entries []redis.Z) []string {
	ids := make([]string, 0, len(entries))
	for _, entry := range entries {
		id, ok := entry.Member.(string)
		if !ok {
			continue
		}
		if !c.exclusive && int64(entry.Score) == c.minScore {
			if _, seen := c.seenAtMin[id]; seen {
				continue
			}
		}
		ids = append(ids, id)
	}
	return ids
}

func (c *offerPageCursor) advance(entries []redis.Z) {
	maxScore := int64(entries[len(entries)-1].Score)
	if c.exclusive || maxScore > c.minScore {
		c.minScore = maxScore
		c.exclusive = false
		clear(c.seenAtMin)
		c.tieOffset = 0
		for _, entry := range entries {
			if int64(entry.Score) == maxScore {
				if id, ok := entry.Member.(string); ok {
					c.seenAtMin[id] = struct{}{}
				}
			}
		}
		return
	}
	for _, entry := range entries {
		if id, ok := entry.Member.(string); ok {
			c.seenAtMin[id] = struct{}{}
		}
	}
	c.tieOffset += int64(len(entries))
}

// OfferedAttemptsInPool queries the runner's per-system offer index
// {pool:<pid>}:sys:<sysId>:offers for unexpired entries (score > nowMs) using
// mutation-tolerant score-cursor pagination, fetches candidate attempt hashes
// in a single Valkey pipeline, verifies ownership and offered state, and prunes
// any stale non-offered entries.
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
	cursor := newOfferPageCursor(s.deps.Store.NowMs())
	for len(out) < s.cfg.ChannelPageLimit {
		fetchCount := cursor.fetchCount(s.cfg.ChannelPageLimit)
		entries, err := c.ZRangeArgsWithScores(ctx, redis.ZRangeArgs{
			Key:     offersKey,
			Start:   cursor.start(),
			Stop:    "+inf",
			ByScore: true,
			Offset:  cursor.tieOffset,
			Count:   fetchCount,
		}).Result()
		if err != nil {
			return nil, fmt.Errorf("nodeapi: scan runner offers: %w", err)
		}
		if len(entries) == 0 {
			break
		}
		if ids := cursor.filterUnseen(entries); len(ids) > 0 {
			page, stale, err := s.readOfferedAttemptsPage(ctx, c, poolID, sysID, ids, s.cfg.ChannelPageLimit-len(out))
			if err != nil {
				return nil, err
			}
			out = append(out, page...)
			staleIDs = append(staleIDs, stale...)
		}
		if len(out) >= s.cfg.ChannelPageLimit || int64(len(entries)) < fetchCount {
			break
		}
		cursor.advance(entries)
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
