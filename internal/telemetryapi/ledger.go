package telemetryapi

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// SettledEntry represents one settled reservation returned by LedgerReader.SettledPage.
type SettledEntry struct {
	Member     string
	ItemID     string
	Units      int
	OccurredAt *time.Time
}

type ledgerCursor struct {
	BudgetID string `json:"b"`
	Member   string `json:"m,omitempty"`
}

func encodeLedgerCursor(c ledgerCursor) string {
	raw, err := json.Marshal(c)
	if err != nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(raw)
}

func decodeLedgerCursor(raw string) (ledgerCursor, error) {
	decoded, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil || len(decoded) == 0 {
		return ledgerCursor{}, fmt.Errorf("%w: invalid ledger cursor", ErrBadRequest)
	}
	var c ledgerCursor
	dec := json.NewDecoder(bytes.NewReader(decoded))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return ledgerCursor{}, fmt.Errorf("%w: invalid ledger cursor", ErrBadRequest)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return ledgerCursor{}, fmt.Errorf("%w: invalid ledger cursor", ErrBadRequest)
	}
	if _, err := redisstore.BudgetKey(c.BudgetID); err != nil {
		return ledgerCursor{}, fmt.Errorf("%w: invalid ledger cursor budget id", ErrBadRequest)
	}
	return c, nil
}

func parseSettledIndexMember(member string) (string, *time.Time, bool) {
	tsRaw, resvID, ok := strings.Cut(member, ":")
	if !ok || resvID == "" {
		return "", nil, false
	}
	tsMs, err := strconv.ParseInt(tsRaw, 10, 64)
	if err != nil || tsMs < 0 {
		return "", nil, false
	}
	t := time.UnixMilli(tsMs).UTC()
	return resvID, &t, true
}

const legacySettledCursorPrefix = "legacy:"

func paginateLegacySettled(settled map[string]string, indexedIDs map[string]struct{}, afterID string, limit int) ([]SettledEntry, bool) {
	if limit <= 0 || len(settled) == 0 {
		return []SettledEntry{}, false
	}
	all := make([]SettledEntry, 0, len(settled))
	for id, raw := range settled {
		if _, indexed := indexedIDs[id]; indexed {
			continue
		}
		if afterID != "" && id <= afterID {
			continue
		}
		units, err := strconv.Atoi(raw)
		if err != nil {
			continue
		}
		all = append(all, SettledEntry{
			Member: legacySettledCursorPrefix + id,
			ItemID: id,
			Units:  units,
		})
	}
	slices.SortFunc(all, func(a, b SettledEntry) int {
		return strings.Compare(a.ItemID, b.ItemID)
	})
	if len(all) > limit {
		return all[:limit], true
	}
	return all, false
}

func (r redisReadModel) settledLegacyFallback(ctx context.Context, c redis.Cmdable, idxKey, settledKey, afterID string, limit int) ([]SettledEntry, bool, error) {
	if limit <= 0 {
		return []SettledEntry{}, false, nil
	}
	idxCount, err := c.ZCard(ctx, idxKey).Result()
	if err != nil {
		return nil, false, err
	}
	total, err := c.HLen(ctx, settledKey).Result()
	if err != nil {
		return nil, false, err
	}
	if total == 0 || (idxCount > 0 && total <= idxCount) {
		return []SettledEntry{}, false, nil
	}
	var indexedIDs map[string]struct{}
	if idxCount > 0 {
		idxMembers, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
			Key:   idxKey,
			Start: "-",
			Stop:  "+",
			ByLex: true,
		}).Result()
		if err != nil {
			return nil, false, err
		}
		indexedIDs = make(map[string]struct{}, len(idxMembers))
		for _, m := range idxMembers {
			if itemID, _, ok := parseSettledIndexMember(m); ok {
				indexedIDs[itemID] = struct{}{}
			}
		}
	}
	all, err := c.HGetAll(ctx, settledKey).Result()
	if err != nil {
		return nil, false, err
	}
	paged, hasMore := paginateLegacySettled(all, indexedIDs, afterID, limit)
	return paged, hasMore, nil
}

func (r redisReadModel) SettledPage(ctx context.Context, budgetID, afterMember string, limit int) ([]SettledEntry, bool, error) {
	if limit <= 0 {
		return []SettledEntry{}, false, nil
	}
	settledKey, err := redisstore.BudgetSettledKey(budgetID)
	if err != nil {
		return nil, false, err
	}
	idxKey, err := redisstore.BudgetSettledIndexKey(budgetID)
	if err != nil {
		return nil, false, err
	}
	c, err := r.slots.Cmdable(ctx, idxKey)
	if err != nil {
		return nil, false, err
	}
	if legacyAfter, isLegacy := strings.CutPrefix(afterMember, legacySettledCursorPrefix); isLegacy {
		return r.settledLegacyFallback(ctx, c, idxKey, settledKey, legacyAfter, limit)
	}
	entries, hasMore, err := settledIndexedPage(ctx, c, idxKey, settledKey, afterMember, limit)
	if err != nil {
		return nil, false, err
	}
	if hasMore {
		return entries, true, nil
	}
	return r.settledTailLegacy(ctx, c, idxKey, settledKey, afterMember, entries, limit)
}

func settledIndexedPage(ctx context.Context, c redis.Cmdable, idxKey, settledKey, afterMember string, limit int) ([]SettledEntry, bool, error) {
	entries := make([]SettledEntry, 0, limit)
	cur := afterMember
	for len(entries) < limit {
		need := limit - len(entries)
		start := "-"
		if cur != "" {
			start = "(" + cur
		}
		members, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
			Key:    idxKey,
			Start:  start,
			Stop:   "+",
			ByLex:  true,
			Offset: 0,
			Count:  int64(need) + 1,
		}).Result()
		if err != nil {
			return nil, false, err
		}
		if len(members) == 0 {
			break
		}
		hasMore := len(members) > need
		if hasMore {
			members = members[:need]
		}
		batchEntries, err := fetchSettledEntries(ctx, c, settledKey, members)
		if err != nil {
			return nil, false, err
		}
		entries = append(entries, batchEntries...)
		if hasMore && len(entries) >= limit {
			return entries, true, nil
		}
		if !hasMore {
			break
		}
		cur = members[len(members)-1]
	}
	return entries, false, nil
}

func (r redisReadModel) settledTailLegacy(
	ctx context.Context,
	c redis.Cmdable,
	idxKey, settledKey, afterMember string,
	entries []SettledEntry,
	limit int,
) ([]SettledEntry, bool, error) {
	legacyAfter := ""
	if afterMember != "" && len(entries) == 0 {
		if _, _, isIdx := parseSettledIndexMember(afterMember); !isIdx {
			legacyAfter = afterMember
		}
	}
	remaining := limit - len(entries)
	if remaining > 0 {
		legacyEntries, legacyHasMore, err := r.settledLegacyFallback(ctx, c, idxKey, settledKey, legacyAfter, remaining)
		if err != nil {
			return nil, false, err
		}
		entries = append(entries, legacyEntries...)
		return entries, legacyHasMore, nil
	}
	probe, _, err := r.settledLegacyFallback(ctx, c, idxKey, settledKey, legacyAfter, 1)
	if err != nil {
		return nil, false, err
	}
	return entries, len(probe) > 0, nil
}

func fetchSettledEntries(ctx context.Context, c redis.Cmdable, settledKey string, members []string) ([]SettledEntry, error) {
	type parsedMember struct {
		member     string
		itemID     string
		occurredAt *time.Time
	}
	parsed := make([]parsedMember, 0, len(members))
	fields := make([]string, 0, len(members))
	for _, m := range members {
		itemID, occurredAt, ok := parseSettledIndexMember(m)
		if !ok {
			continue
		}
		parsed = append(parsed, parsedMember{member: m, itemID: itemID, occurredAt: occurredAt})
		fields = append(fields, itemID)
	}
	if len(fields) == 0 {
		return nil, nil
	}
	vals, err := c.HMGet(ctx, settledKey, fields...).Result()
	if err != nil {
		return nil, err
	}
	entries := make([]SettledEntry, 0, len(parsed))
	for i, p := range parsed {
		if i >= len(vals) || vals[i] == nil {
			continue
		}
		raw, ok := vals[i].(string)
		if !ok {
			raw = fmt.Sprint(vals[i])
		}
		units, err := strconv.Atoi(raw)
		if err != nil {
			continue
		}
		entries = append(entries, SettledEntry{
			Member:     p.member,
			ItemID:     p.itemID,
			Units:      units,
			OccurredAt: p.occurredAt,
		})
	}
	return entries, nil
}

func appendLedgerRecords(items []telemetryhttp.LedgerRecord, budget domain.Budget, entries []SettledEntry) []telemetryhttp.LedgerRecord {
	for _, entry := range entries {
		occurredAt := budget.UpdatedAt
		if entry.OccurredAt != nil {
			occurredAt = *entry.OccurredAt
		}
		items = append(items, telemetryhttp.LedgerRecord{
			BudgetId:   budget.ID,
			ItemId:     entry.ItemID,
			Units:      entry.Units,
			OccurredAt: occurredAt,
		})
	}
	return items
}

func (s *Service) resumeBudgetLedger(ctx context.Context, cur ledgerCursor, items []telemetryhttp.LedgerRecord) ([]telemetryhttp.LedgerRecord, *string, bool, error) {
	raw, _, err := s.deps.Entities.Load(ctx, domain.KindBudget, cur.BudgetID)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			return items, nil, false, nil
		}
		return nil, nil, false, translateError(err)
	}
	var budget domain.Budget
	if err := json.Unmarshal(raw, &budget); err != nil {
		return nil, nil, false, fmt.Errorf("telemetryapi: decode budget: %w", err)
	}
	entries, hasMore, err := s.deps.Ledger.SettledPage(ctx, budget.ID, cur.Member, s.cfg.PageLimit-len(items))
	if err != nil {
		return nil, nil, false, fmt.Errorf("telemetryapi: read ledger: %w", err)
	}
	items = appendLedgerRecords(items, budget, entries)
	if len(items) < s.cfg.PageLimit {
		return items, nil, false, nil
	}
	if hasMore {
		tok := encodeLedgerCursor(ledgerCursor{BudgetID: budget.ID, Member: entries[len(entries)-1].Member})
		return items, &tok, true, nil
	}
	moreBudgets, _, err := s.deps.Entities.Scan(ctx, domain.KindBudget, budget.ID, 1)
	if err != nil {
		return nil, nil, false, translateError(err)
	}
	if len(moreBudgets) > 0 {
		tok := encodeLedgerCursor(ledgerCursor{BudgetID: budget.ID})
		return items, &tok, true, nil
	}
	return items, nil, true, nil
}

func (s *Service) scanBudgetLedgerBatch(
	ctx context.Context,
	raws []json.RawMessage,
	nextBudgetCursor string,
	items []telemetryhttp.LedgerRecord,
) ([]telemetryhttp.LedgerRecord, *string, bool, error) {
	for i, raw := range raws {
		var budget domain.Budget
		if err := json.Unmarshal(raw, &budget); err != nil {
			return nil, nil, false, fmt.Errorf("telemetryapi: decode budget: %w", err)
		}
		entries, hasMore, err := s.deps.Ledger.SettledPage(ctx, budget.ID, "", s.cfg.PageLimit-len(items))
		if err != nil {
			return nil, nil, false, fmt.Errorf("telemetryapi: read ledger: %w", err)
		}
		items = appendLedgerRecords(items, budget, entries)
		if len(items) < s.cfg.PageLimit {
			continue
		}
		if hasMore {
			tok := encodeLedgerCursor(ledgerCursor{BudgetID: budget.ID, Member: entries[len(entries)-1].Member})
			return items, &tok, true, nil
		}
		if i+1 < len(raws) || nextBudgetCursor != "" {
			tok := encodeLedgerCursor(ledgerCursor{BudgetID: budget.ID})
			return items, &tok, true, nil
		}
		return items, nil, true, nil
	}
	return items, nil, false, nil
}

func (s *Service) listLedger(ctx context.Context, cursor *string) (page[telemetryhttp.LedgerRecord], error) {
	var cur ledgerCursor
	if cursor != nil && *cursor != "" {
		decoded, err := decodeLedgerCursor(*cursor)
		if err != nil {
			return page[telemetryhttp.LedgerRecord]{}, err
		}
		cur = decoded
	}
	items := make([]telemetryhttp.LedgerRecord, 0, s.cfg.PageLimit)
	if cur.BudgetID != "" && cur.Member != "" {
		var next *string
		var done bool
		var err error
		items, next, done, err = s.resumeBudgetLedger(ctx, cur, items)
		if err != nil {
			return page[telemetryhttp.LedgerRecord]{}, err
		}
		if done {
			return page[telemetryhttp.LedgerRecord]{Items: items, Next: next}, nil
		}
	}
	budgetScanCursor := cur.BudgetID
	for len(items) < s.cfg.PageLimit {
		raws, nextBudgetCursor, err := s.deps.Entities.Scan(ctx, domain.KindBudget, budgetScanCursor, s.cfg.PageLimit)
		if err != nil {
			return page[telemetryhttp.LedgerRecord]{}, translateError(err)
		}
		if len(raws) == 0 {
			return page[telemetryhttp.LedgerRecord]{Items: items}, nil
		}
		var next *string
		var done bool
		items, next, done, err = s.scanBudgetLedgerBatch(ctx, raws, nextBudgetCursor, items)
		if err != nil {
			return page[telemetryhttp.LedgerRecord]{}, err
		}
		if done {
			return page[telemetryhttp.LedgerRecord]{Items: items, Next: next}, nil
		}
		if nextBudgetCursor == "" {
			return page[telemetryhttp.LedgerRecord]{Items: items}, nil
		}
		budgetScanCursor = nextBudgetCursor
	}
	return page[telemetryhttp.LedgerRecord]{Items: items}, nil
}
