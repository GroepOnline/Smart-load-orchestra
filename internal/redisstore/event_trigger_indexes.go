package redisstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const eventTriggerIndexBackfillMarkerVersion = "1"

// EventTriggerEnabledIndexKey returns the same-slot sorted set
// "{tenant:ctl-event-trigger}:idx:enabled:<sha256>" tracking enabled
// EventTrigger IDs for one exact (event_source, tenant_id).
func EventTriggerEnabledIndexKey(source domain.EventTriggerSource, tenantID string) (string, error) {
	if !source.Valid() {
		return "", fmt.Errorf("%w: invalid event_trigger source %q", ErrKey, source)
	}
	if tenantID == "" {
		return "", fmt.Errorf("%w: empty tenant_id for event_trigger enabled index", ErrKey)
	}
	base, err := TenantKey("ctl-" + string(domain.KindEventTrigger))
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte("event-trigger-enabled\x00" + string(source) + "\x00" + tenantID))
	return base + ":idx:enabled:" + hex.EncodeToString(sum[:]), nil
}

// EventTriggerEnabledNoopIndexKey returns the sentinel key passed when an
// EventTrigger has no valid enabled secondary index bucket.
func EventTriggerEnabledNoopIndexKey() string {
	return "{tenant:ctl-event-trigger}:idx:enabled:none"
}

// EventTriggerEnabledIndexBackfillCompleteKey returns the same-slot durable
// completion marker for the one-time EventTrigger secondary index backfill.
func EventTriggerEnabledIndexBackfillCompleteKey() string {
	return "{tenant:ctl-event-trigger}:idx-enabled-backfill-complete"
}

// EventTriggerIndexMigrationReport summarizes one idempotent backfill pass for
// the same-slot EventTrigger enabled secondary index.
type EventTriggerIndexMigrationReport struct {
	Scanned          int
	Indexed          int
	Skipped          int
	AlreadyCompleted bool
}

type eventTriggerIndexSpec struct {
	enabledKey    string
	isEnabledFlag string
}

func eventTriggerIndexSpecFromTrigger(t domain.EventTrigger) (eventTriggerIndexSpec, error) {
	enabledKey := EventTriggerEnabledNoopIndexKey()
	if t.EventSource.Valid() && t.TenantID != "" {
		var err error
		enabledKey, err = EventTriggerEnabledIndexKey(t.EventSource, t.TenantID)
		if err != nil {
			return eventTriggerIndexSpec{}, err
		}
	}
	isEnabledFlag := "0"
	if t.Enabled && enabledKey != EventTriggerEnabledNoopIndexKey() {
		isEnabledFlag = "1"
	}
	return eventTriggerIndexSpec{
		enabledKey:    enabledKey,
		isEnabledFlag: isEnabledFlag,
	}, nil
}

func eventTriggerIndexSpecFromPayload(payload json.RawMessage) (eventTriggerIndexSpec, error) {
	var t domain.EventTrigger
	if err := json.Unmarshal(payload, &t); err != nil {
		return eventTriggerIndexSpec{}, fmt.Errorf("%w: decode event_trigger secondary index payload: %w", ErrBadInput, err)
	}
	return eventTriggerIndexSpecFromTrigger(t)
}

func (s *eventTriggerIndexStore) eventTriggerExistingEnabledKey(ctx context.Context, entKey string) (string, error) {
	payload, _, err := s.store.loadDoc(ctx, entKey)
	if err != nil {
		return "", err
	}
	spec, err := eventTriggerIndexSpecFromPayload(payload)
	if err != nil {
		return EventTriggerEnabledNoopIndexKey(), nil //nolint:nilerr // fallback to no-op index key for invalid payload
	}
	return spec.enabledKey, nil
}

func (s *eventTriggerIndexStore) createEventTriggerDoc(ctx context.Context, entKey, idxKey, lifeKey, id string, payload json.RawMessage) error {
	spec, err := eventTriggerIndexSpecFromPayload(payload)
	if err != nil {
		return err
	}
	_, err = s.store.pin.Run(ctx, ControlEventTriggerCreateLifecycle,
		[]string{entKey, idxKey, lifeKey, spec.enabledKey},
		[]any{s.store.nowMs(), id, string(payload), spec.isEnabledFlag},
		s.store.writePin)
	return translateControl(err)
}

func (s *eventTriggerIndexStore) saveEventTriggerDoc(ctx context.Context, entKey, idxKey, id string, ifMatch int64, payload json.RawMessage) (int64, error) {
	newSpec, err := eventTriggerIndexSpecFromPayload(payload)
	if err != nil {
		return 0, err
	}
	oldEnabledKey, err := s.eventTriggerExistingEnabledKey(ctx, entKey)
	if err != nil {
		return 0, err
	}
	reply, err := s.store.pin.Run(ctx, ControlEventTriggerSave,
		[]string{entKey, idxKey, oldEnabledKey, newSpec.enabledKey},
		[]any{s.store.nowMs(), id, ifMatch, string(payload), newSpec.isEnabledFlag},
		s.store.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	return int64Reply(reply)
}

func (s *eventTriggerIndexStore) removeEventTriggerDoc(ctx context.Context, entKey, idxKey, id string, ifMatch int64) error {
	enabledKey, err := s.eventTriggerExistingEnabledKey(ctx, entKey)
	if err != nil {
		return err
	}
	_, err = s.store.pin.Run(ctx, ControlEventTriggerRemove,
		[]string{entKey, idxKey, enabledKey},
		[]any{id, ifMatch},
		s.store.writePin)
	return translateControl(err)
}

func (s *eventTriggerIndexStore) saveEventTriggerDocWithJournal(
	ctx context.Context,
	entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, id string,
	ifMatch int64,
	payload json.RawMessage,
	mutationID string,
	journal json.RawMessage,
	journalTTL time.Duration,
	lifecycle string,
) (int64, error) {
	newSpec, err := eventTriggerIndexSpecFromPayload(payload)
	if err != nil {
		return 0, err
	}
	oldEnabledKey, err := s.eventTriggerExistingEnabledKey(ctx, entKey)
	if err != nil {
		return 0, err
	}
	reply, err := s.store.pin.Run(ctx, ControlEventTriggerSaveJournal,
		[]string{entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, oldEnabledKey, newSpec.enabledKey},
		[]any{s.store.nowMs(), id, ifMatch, string(payload), mutationID, string(journal), journalTTL.Milliseconds(), lifecycle, newSpec.isEnabledFlag},
		s.store.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	return int64Reply(reply)
}

func (s *eventTriggerIndexStore) removeEventTriggerDocWithJournal(
	ctx context.Context,
	entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, id string,
	ifMatch int64,
	mutationID string,
	journal json.RawMessage,
	journalTTL time.Duration,
	lifecycle string,
) error {
	enabledKey, err := s.eventTriggerExistingEnabledKey(ctx, entKey)
	if err != nil {
		return err
	}
	_, err = s.store.pin.Run(ctx, ControlEventTriggerRemoveJournal,
		[]string{entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, enabledKey},
		[]any{id, ifMatch, s.store.nowMs(), mutationID, string(journal), journalTTL.Milliseconds(), lifecycle},
		s.store.writePin)
	return translateControl(err)
}

// ListEnabledEventTriggerIDs returns up to limit enabled EventTrigger IDs for
// (source, tenantID) ordered lexicographically after cursor.
func (s *eventTriggerIndexStore) ListEnabledEventTriggerIDs(
	ctx context.Context,
	source domain.EventTriggerSource,
	tenantID, cursor string,
	limit int,
) ([]string, string, error) {
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	idxKey, err := EventTriggerEnabledIndexKey(source, tenantID)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.store.scanLexMembers(ctx, idxKey, cursor, limit)
}

// LoadEventTriggersBatch loads payload and revision for every EventTrigger ID
// in ids using same-slot pipelined HMGet commands bounded by maxJobBatchLoadChunk.
func (s *eventTriggerIndexStore) LoadEventTriggersBatch(ctx context.Context, ids []string) ([]LoadedEntity, error) {
	return s.store.loadEntitiesBatch(ctx, domain.KindEventTrigger, ids)
}

// PruneEnabledEventTriggerIDs atomically removes stale EventTrigger IDs from
// {tenant:ctl-event-trigger}:idx:enabled:<sha256>, skipping any trigger whose
// live record is still enabled for (source, tenantID).
func (s *eventTriggerIndexStore) PruneEnabledEventTriggerIDs(
	ctx context.Context,
	source domain.EventTriggerSource,
	tenantID string,
	triggerIDs ...string,
) error {
	if len(triggerIDs) == 0 {
		return nil
	}
	idxKey, err := EventTriggerEnabledIndexKey(source, tenantID)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.store.pruneTwoArgSecondaryIndex(
		ctx,
		domain.KindEventTrigger,
		ControlEventTriggerEnabledIndexPrune,
		idxKey,
		string(source),
		tenantID,
		triggerIDs,
	)
}

func (s *EntityStore) pruneTwoArgSecondaryIndex(
	ctx context.Context,
	kind domain.EntityKind,
	script *Script,
	idxKey, arg1, arg2 string,
	ids []string,
) error {
	for start := 0; start < len(ids); start += maxJobBatchLoadChunk {
		end := min(start+maxJobBatchLoadChunk, len(ids))
		chunk := ids[start:end]
		keys := make([]string, 0, 1+len(chunk))
		args := make([]any, 0, 2+len(chunk))
		keys = append(keys, idxKey)
		args = append(args, arg1, arg2)
		for _, id := range chunk {
			entKey, keyErr := EntitySlotKey(kind, id)
			if keyErr != nil {
				return fmt.Errorf("%w: %w", ErrBadInput, keyErr)
			}
			keys = append(keys, entKey)
			args = append(args, id)
		}
		if _, err := s.pin.Run(ctx, script, keys, args, s.writePin); err != nil {
			return translateControl(err)
		}
	}
	return nil
}

// EventTriggerEnabledIndexBackfillCompleted reports whether the durable
// completion marker {tenant:ctl-event-trigger}:idx-enabled-backfill-complete
// has been recorded.
func (s *eventTriggerIndexStore) EventTriggerEnabledIndexBackfillCompleted(ctx context.Context) (bool, error) {
	key := EventTriggerEnabledIndexBackfillCompleteKey()
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return false, err
	}
	raw, err := c.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("redisstore: read event_trigger index backfill completion %q: %w", key, err)
	}
	if raw == eventTriggerIndexBackfillMarkerVersion {
		return true, nil
	}
	return false, fmt.Errorf("%w: malformed event_trigger index backfill completion marker %q", ErrBadInput, key)
}

const (
	eventTriggerBackfillUnindexed int64 = 0
	eventTriggerBackfillIndexed   int64 = 1
	eventTriggerBackfillRetry     int64 = 2
	eventTriggerBackfillSkipped   int64 = 3
)

type eventTriggerBackfillTarget struct {
	id       string
	source   domain.EventTriggerSource
	tenantID string
	enabled  bool
	entKey   string
	idxKey   string
}

func resolveEventTriggerBackfillTarget(raw json.RawMessage) (eventTriggerBackfillTarget, bool) {
	var rec struct {
		ID          string                    `json:"id"`
		TenantID    string                    `json:"tenant_id"`
		Enabled     bool                      `json:"enabled"`
		EventSource domain.EventTriggerSource `json:"event_source"`
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		return eventTriggerBackfillTarget{}, false
	}
	if rec.ID == "" || rec.TenantID == "" || !rec.EventSource.Valid() {
		return eventTriggerBackfillTarget{}, false
	}
	if !rec.Enabled {
		return eventTriggerBackfillTarget{id: rec.ID, enabled: false}, true
	}
	entKey, err := EntitySlotKey(domain.KindEventTrigger, rec.ID)
	if err != nil {
		return eventTriggerBackfillTarget{}, false
	}
	idxKey, err := EventTriggerEnabledIndexKey(rec.EventSource, rec.TenantID)
	if err != nil {
		return eventTriggerBackfillTarget{}, false
	}
	return eventTriggerBackfillTarget{
		id:       rec.ID,
		source:   rec.EventSource,
		tenantID: rec.TenantID,
		enabled:  true,
		entKey:   entKey,
		idxKey:   idxKey,
	}, true
}

func (s *eventTriggerIndexStore) backfillOneEventTriggerIndexEntry(
	ctx context.Context,
	raw json.RawMessage,
) (indexed, skipped bool, err error) {
	curRaw := raw
	const maxAttempts = 3
	var lastID string
	for attempt := range maxAttempts {
		target, ok := resolveEventTriggerBackfillTarget(curRaw)
		if !ok {
			return false, true, nil
		}
		if !target.enabled {
			return false, false, nil
		}
		lastID = target.id
		reply, runErr := s.store.pin.Run(
			ctx,
			ControlEventTriggerIndexBackfillEntry,
			[]string{target.entKey, target.idxKey},
			[]any{target.id, string(target.source), target.tenantID},
			s.store.writePin,
		)
		if runErr != nil {
			return false, false, translateControl(runErr)
		}
		code, ok := reply.(int64)
		if !ok {
			return false, false, fmt.Errorf("redisstore: malformed event_trigger index backfill reply %T", reply)
		}
		switch code {
		case eventTriggerBackfillUnindexed:
			return false, false, nil
		case eventTriggerBackfillIndexed:
			return true, false, nil
		case eventTriggerBackfillSkipped:
			return false, true, nil
		case eventTriggerBackfillRetry:
			if attempt+1 == maxAttempts {
				return false, false, fmt.Errorf("%w: event_trigger %s changed concurrently during index backfill after %d attempts", ErrRevisionMismatch, lastID, maxAttempts)
			}
			reloaded, _, loadErr := s.store.Load(ctx, domain.KindEventTrigger, target.id)
			if errors.Is(loadErr, ErrNotFound) {
				return false, false, nil
			}
			if loadErr != nil {
				return false, false, loadErr
			}
			curRaw = reloaded
		default:
			return false, false, fmt.Errorf("redisstore: unexpected event_trigger index backfill reply code %d", code)
		}
	}
	return false, false, fmt.Errorf("%w: event_trigger %s changed concurrently during index backfill after %d attempts", ErrRevisionMismatch, lastID, maxAttempts)
}

// BackfillEventTriggerIndexes performs a one-time idempotent startup backfill
// populating {tenant:ctl-event-trigger}:idx:enabled:<sha256> from pre-existing
// enabled EventTrigger entities and records a durable completion marker.
func (s *eventTriggerIndexStore) BackfillEventTriggerIndexes(ctx context.Context, scanLimit int) (EventTriggerIndexMigrationReport, error) {
	var report EventTriggerIndexMigrationReport
	if scanLimit < 1 {
		return report, ErrBadInput
	}
	completed, err := s.EventTriggerEnabledIndexBackfillCompleted(ctx)
	if err != nil {
		return report, err
	}
	if completed {
		report.AlreadyCompleted = true
		return report, nil
	}
	cursor := ""
	for {
		raws, next, scanErr := s.store.Scan(ctx, domain.KindEventTrigger, cursor, scanLimit)
		if scanErr != nil {
			return report, scanErr
		}
		for _, raw := range raws {
			report.Scanned++
			didIndex, didSkip, entryErr := s.backfillOneEventTriggerIndexEntry(ctx, raw)
			if entryErr != nil {
				return report, entryErr
			}
			if didIndex {
				report.Indexed++
			}
			if didSkip {
				report.Skipped++
			}
		}
		if next == "" {
			break
		}
		cursor = next
	}
	completeKey := EventTriggerEnabledIndexBackfillCompleteKey()
	if _, err := s.store.pin.Run(ctx, ControlEventTriggerIndexBackfillComplete, []string{completeKey}, nil, s.store.writePin); err != nil {
		return report, translateControl(err)
	}
	return report, nil
}
