package nodeapi

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi/ilbexec"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/redis/go-redis/v9"
)

func decodeAttemptFields(poolID, attemptID string, fields map[string]string) (Attempt, error) {
	if len(fields) == 0 || fields["state"] == "" {
		return Attempt{}, fmt.Errorf("%w: attempt %q", ErrNotFound, attemptID)
	}
	out := Attempt{
		SchemaVersion:      string(domain.SchemaV1),
		ID:                 attemptID,
		budgetAction:       fields["budget_action"],
		claimedAtMs:        parseInt(fields["claimed_ms"]),
		renewedAtMs:        parseInt(fields["renewed_ms"]),
		reconciledAtMs:     parseInt(fields["reconciled_ms"]),
		policyMeta:         ilbexec.DecodePolicyMeta(fields),
		PoolID:             poolID,
		JobID:              fields["job"],
		SystemID:           fields["sys"],
		FenceToken:         parseInt(fields["fence"]),
		LeaseExpiresAtMs:   parseInt(fields["lease_exp"]),
		HandoffMode:        domain.HandoffMode(fields["kind"]),
		IsolationClass:     fields["isolation"],
		EstimatedUnits:     parseInt(fields["estimated_units"]),
		State:              domain.AttemptState(fields["state"]),
		Revision:           parseInt(fields["revision"]),
		CreatedAt:          msTime(parseInt(fields["created_ms"])),
		UpdatedAt:          msTime(parseInt(fields["updated_ms"])),
		drainReaped:        fields["drain_reaped"] == "1",
		MeasuredUsage:      parseOptionalInt(fields["measured_usage"]),
		MeasuredDurationMS: parseOptionalInt(fields["measured_duration_ms"]),
	}
	return out, applyAttemptOptionalEvidence(fields, attemptID, &out)
}

func parseOptionalInt(v string) *int64 {
	if v == "" {
		return nil
	}
	n := parseInt(v)
	return &n
}

// ResolveSystemPool loads the system entity and returns its assigned pool ID.
// Long-lived WebSocket channels call this on connect and refresh it when the
// cached pool projection is decommissioned or an offer query fails.
func (s *attemptLifecycleService) ResolveSystemPool(ctx context.Context, sysID string) (string, error) {
	sys, err := s.svc.systemAndPool(ctx, sysID)
	if err != nil {
		return "", err
	}
	return sys.PoolID, nil
}

// OfferedAttempts reads the active unexpired pool offer projection for work
// assigned to this system. The canonical entity record is dispatch evidence,
// not the live lease state; using it here would re-offer terminal attempts forever.
func (s *attemptLifecycleService) OfferedAttempts(ctx context.Context, sysID string) ([]Attempt, error) {
	poolID, err := s.svc.ResolveSystemPool(ctx, sysID)
	if err != nil {
		return nil, err
	}
	return s.svc.OfferedAttemptsInPool(ctx, poolID, sysID)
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
func (s *attemptLifecycleService) OfferedAttemptsInPool(ctx context.Context, poolID, sysID string) ([]Attempt, error) {
	out, _, err := s.svc.offeredAttemptsInPool(ctx, poolID, sysID, false)
	return out, err
}

func (s *attemptLifecycleService) pollOfferedAttemptsInPool(ctx context.Context, poolID, sysID string) ([]Attempt, bool, error) {
	return s.svc.offeredAttemptsInPool(ctx, poolID, sysID, true)
}

func fetchOfferIndexPage(ctx context.Context, c redis.Cmdable, sysKey, offersKey string, cursor *offerPageCursor, fetchCount int64, checkStatus bool) ([]redis.Z, bool, error) {
	args := redis.ZRangeArgs{
		Key:     offersKey,
		Start:   cursor.start(),
		Stop:    "+inf",
		ByScore: true,
		Offset:  cursor.tieOffset,
		Count:   fetchCount,
	}
	if !checkStatus {
		entries, err := c.ZRangeArgsWithScores(ctx, args).Result()
		if err != nil {
			return nil, false, fmt.Errorf("nodeapi: scan runner offers: %w", err)
		}
		return entries, false, nil
	}
	pipe := c.Pipeline()
	statusCmd := pipe.HGet(ctx, sysKey, "status")
	rangeCmd := pipe.ZRangeArgsWithScores(ctx, args)
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, false, fmt.Errorf("nodeapi: scan runner offers: %w", err)
	}
	status, err := statusCmd.Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, false, fmt.Errorf("nodeapi: read pool system status: %w", err)
	}
	entries, err := rangeCmd.Result()
	if err != nil {
		return nil, false, fmt.Errorf("nodeapi: scan runner offers: %w", err)
	}
	return entries, status == string(domain.SystemDecommissioned), nil
}

func (s *attemptLifecycleService) offeredAttemptsInPool(ctx context.Context, poolID, sysID string, checkStatus bool) ([]Attempt, bool, error) {
	offersKey, err := redisstore.PoolSystemOffersKey(poolID, sysID)
	if err != nil {
		return nil, false, err
	}
	sysKey, err := redisstore.PoolSystemKey(poolID, sysID)
	if err != nil {
		return nil, false, err
	}
	c, err := s.svc.cmd(ctx, offersKey)
	if err != nil {
		return nil, false, err
	}
	out := make([]Attempt, 0)
	var staleIDs []any
	decommissioned := false
	cursor := newOfferPageCursor(s.svc.deps.Store.NowMs())
	for pageNum := 0; len(out) < s.svc.cfg.ChannelPageLimit; pageNum++ {
		fetchCount := cursor.fetchCount(s.svc.cfg.ChannelPageLimit)
		entries, pageDecommissioned, err := fetchOfferIndexPage(ctx, c, sysKey, offersKey, cursor, fetchCount, checkStatus && pageNum == 0)
		if err != nil {
			return nil, false, err
		}
		if pageDecommissioned {
			decommissioned = true
		}
		if len(entries) == 0 {
			break
		}
		if ids := cursor.filterUnseen(entries); len(ids) > 0 {
			page, stale, err := s.svc.readOfferedAttemptsPage(ctx, c, poolID, sysID, ids, s.svc.cfg.ChannelPageLimit-len(out))
			if err != nil {
				return nil, false, err
			}
			out = append(out, page...)
			staleIDs = append(staleIDs, stale...)
		}
		if len(out) >= s.svc.cfg.ChannelPageLimit || int64(len(entries)) < fetchCount {
			break
		}
		cursor.advance(entries)
	}
	if len(staleIDs) > 0 {
		_ = c.ZRem(ctx, offersKey, staleIDs...).Err()
	}
	return out, decommissioned, nil
}

func (s *attemptLifecycleService) readOfferedAttemptsPage(ctx context.Context, c redis.Cmdable, poolID, sysID string, ids []string, limit int) ([]Attempt, []any, error) {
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

func (s *attemptLifecycleService) pruneReapedOffer(ctx context.Context, poolID string, att Attempt) {
	if att.SystemID == "" {
		return
	}
	offersKey, err := redisstore.PoolSystemOffersKey(poolID, att.SystemID)
	if err != nil {
		return
	}
	c, err := s.svc.cmd(ctx, offersKey)
	if err != nil {
		return
	}
	_ = c.ZRem(ctx, offersKey, att.ID).Err()
}
