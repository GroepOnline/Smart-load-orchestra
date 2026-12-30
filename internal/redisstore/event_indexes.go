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

const eventSecondaryIndexBackfillMarkerVersion = "1"

// EventFilterIndexKind selects which same-slot secondary index backs a filtered
// telemetry event scan.
type EventFilterIndexKind string

const (
	EventFilterType EventFilterIndexKind = "type"
	EventFilterJob  EventFilterIndexKind = "job_id"
)

// EventFilterIndex identifies one same-slot Valkey secondary index key for
// telemetry event filtering.
type EventFilterIndex struct {
	Kind      EventFilterIndexKind
	EventType string
	JobID     string
}

// EventSecondaryIndexMigrationReport summarizes one startup backfill pass for
// the same-slot event secondary indexes.
type EventSecondaryIndexMigrationReport struct {
	ScannedEvents    int
	IndexedTypeCount int
	IndexedJobCount  int
	AlreadyCompleted bool
}

type eventSecondaryIndexKeys struct {
	typeKey string
	jobKey  string
}

// EventTypeIndexKey returns the same-slot per-type sorted set
// "{tenant:ctl-event}:idx:type:<sha256>".
func EventTypeIndexKey(eventType string) (string, error) {
	if eventType == "" {
		return "", fmt.Errorf("%w: empty event type for event filter index", ErrKey)
	}
	base, err := TenantKey("ctl-" + string(domain.KindEvent))
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte("type\x00" + eventType))
	return base + ":idx:type:" + hex.EncodeToString(sum[:]), nil
}

// EventTypeNoopIndexKey returns the sentinel key passed when an event has no type index.
func EventTypeNoopIndexKey() string { return "{tenant:ctl-event}:idx:type:none" }

// EventJobIndexKey returns the same-slot per-job sorted set
// "{tenant:ctl-event}:idx:job:<sha256>".
func EventJobIndexKey(jobID string) (string, error) {
	if jobID == "" {
		return "", fmt.Errorf("%w: empty job id for event filter index", ErrKey)
	}
	base, err := TenantKey("ctl-" + string(domain.KindEvent))
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte("job\x00" + jobID))
	return base + ":idx:job:" + hex.EncodeToString(sum[:]), nil
}

// EventJobNoopIndexKey returns the sentinel key passed when an event has no job_id index.
func EventJobNoopIndexKey() string { return "{tenant:ctl-event}:idx:job:none" }

// EventSecondaryIndexBackfillCompleteKey returns the same-slot durable
// completion marker for the one-time event secondary index startup backfill.
func EventSecondaryIndexBackfillCompleteKey() string {
	return "{tenant:ctl-event}:idx-backfill-complete"
}

func eventSecondaryIndexKeysFromPayload(payload json.RawMessage) (eventSecondaryIndexKeys, error) {
	var ev struct {
		Type string         `json:"type"`
		Data map[string]any `json:"data"`
	}
	if err := json.Unmarshal(payload, &ev); err != nil {
		return eventSecondaryIndexKeys{}, fmt.Errorf("%w: decode event secondary index payload: %v", ErrBadInput, err)
	}
	keys := eventSecondaryIndexKeys{
		typeKey: EventTypeNoopIndexKey(),
		jobKey:  EventJobNoopIndexKey(),
	}
	if ev.Type != "" {
		typeKey, err := EventTypeIndexKey(ev.Type)
		if err != nil {
			return eventSecondaryIndexKeys{}, err
		}
		keys.typeKey = typeKey
	}
	if ev.Data != nil {
		if jobID, ok := ev.Data["job_id"].(string); ok && jobID != "" {
			jobKey, err := EventJobIndexKey(jobID)
			if err != nil {
				return eventSecondaryIndexKeys{}, err
			}
			keys.jobKey = jobKey
		}
	}
	return keys, nil
}

func (s *eventIndexStore) createEventDoc(ctx context.Context, entKey, idxKey, lifeKey, id string, payload json.RawMessage) error {
	secKeys, err := eventSecondaryIndexKeysFromPayload(payload)
	if err != nil {
		return err
	}
	_, err = s.store.pin.Run(ctx, ControlEventCreateLifecycle,
		[]string{entKey, idxKey, lifeKey, secKeys.typeKey, secKeys.jobKey, EventArrivalIndexKey(), EventArrivalMetaKey()},
		[]any{s.store.nowMs(), id, string(payload)},
		s.store.writePin)
	if err != nil {
		return translateControl(err)
	}
	publishEventNotifyBestEffort(ctx, s.store.push.Get(), id)
	return nil
}

func (s *eventIndexStore) saveEventDoc(ctx context.Context, entKey, idxKey, id string, ifMatch int64, payload json.RawMessage) (int64, error) {
	curRaw, curRev, err := s.store.loadDoc(ctx, entKey)
	if err != nil {
		return 0, err
	}
	if curRev != ifMatch {
		return 0, ErrRevisionMismatch
	}
	oldKeys, err := eventSecondaryIndexKeysFromPayload(curRaw)
	if err != nil {
		return 0, err
	}
	newKeys, err := eventSecondaryIndexKeysFromPayload(payload)
	if err != nil {
		return 0, err
	}
	reply, err := s.store.pin.Run(ctx, ControlEventSave,
		[]string{entKey, idxKey, oldKeys.typeKey, oldKeys.jobKey, newKeys.typeKey, newKeys.jobKey},
		[]any{s.store.nowMs(), id, ifMatch, string(payload)},
		s.store.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	rev, err := int64Reply(reply)
	if err != nil {
		return 0, err
	}
	publishEventNotifyBestEffort(ctx, s.store.push.Get(), id)
	return rev, nil
}

func (s *eventIndexStore) removeEventDoc(ctx context.Context, entKey, idxKey, id string, ifMatch int64) error {
	curRaw, curRev, err := s.store.loadDoc(ctx, entKey)
	if err != nil {
		return err
	}
	if curRev != ifMatch {
		return ErrRevisionMismatch
	}
	oldKeys, err := eventSecondaryIndexKeysFromPayload(curRaw)
	if err != nil {
		return err
	}
	_, err = s.store.pin.Run(ctx, ControlEventRemove,
		[]string{entKey, idxKey, oldKeys.typeKey, oldKeys.jobKey, EventArrivalIndexKey()},
		[]any{id, ifMatch},
		s.store.writePin)
	return translateControl(err)
}

func (s *eventIndexStore) saveEventDocWithJournal(
	ctx context.Context,
	entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, id string,
	ifMatch int64,
	payload json.RawMessage,
	mutationID string,
	journal json.RawMessage,
	journalTTL time.Duration,
	lifecycle string,
) (int64, error) {
	curRaw, curRev, err := s.store.loadDoc(ctx, entKey)
	if err != nil {
		return 0, err
	}
	if curRev != ifMatch {
		return 0, ErrRevisionMismatch
	}
	oldKeys, err := eventSecondaryIndexKeysFromPayload(curRaw)
	if err != nil {
		return 0, err
	}
	newKeys, err := eventSecondaryIndexKeysFromPayload(payload)
	if err != nil {
		return 0, err
	}
	reply, err := s.store.pin.Run(ctx, ControlEventSaveJournal,
		[]string{entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, oldKeys.typeKey, oldKeys.jobKey, newKeys.typeKey, newKeys.jobKey},
		[]any{s.store.nowMs(), id, ifMatch, string(payload), mutationID, string(journal), journalTTL.Milliseconds(), lifecycle},
		s.store.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	return int64Reply(reply)
}

func (s *eventIndexStore) removeEventDocWithJournal(
	ctx context.Context,
	entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, id string,
	ifMatch int64,
	mutationID string,
	journal json.RawMessage,
	journalTTL time.Duration,
	lifecycle string,
) error {
	curRaw, curRev, err := s.store.loadDoc(ctx, entKey)
	if err != nil {
		return err
	}
	if curRev != ifMatch {
		return ErrRevisionMismatch
	}
	oldKeys, err := eventSecondaryIndexKeysFromPayload(curRaw)
	if err != nil {
		return err
	}
	_, err = s.store.pin.Run(ctx, ControlEventRemoveJournal,
		[]string{entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, oldKeys.typeKey, oldKeys.jobKey, EventArrivalIndexKey()},
		[]any{id, ifMatch, s.store.nowMs(), mutationID, string(journal), journalTTL.Milliseconds(), lifecycle},
		s.store.writePin)
	return translateControl(err)
}

func resolveEventFilterIndexKey(idx EventFilterIndex) (string, error) {
	switch idx.Kind {
	case EventFilterType:
		key, err := EventTypeIndexKey(idx.EventType)
		if err != nil {
			return "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
		return key, nil
	case EventFilterJob:
		key, err := EventJobIndexKey(idx.JobID)
		if err != nil {
			return "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
		return key, nil
	default:
		return "", fmt.Errorf("%w: unknown event filter index kind %q", ErrBadInput, idx.Kind)
	}
}

// EventSecondaryIndexBackfillCompleted reports whether the durable event
// secondary-index startup backfill completion marker is present and valid.
func (s *eventIndexStore) EventSecondaryIndexBackfillCompleted(ctx context.Context) (bool, error) {
	key := EventSecondaryIndexBackfillCompleteKey()
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return false, err
	}
	raw, err := c.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("redisstore: read event secondary index backfill completion: %w", err)
	}
	if raw == eventSecondaryIndexBackfillMarkerVersion {
		return true, nil
	}
	return false, fmt.Errorf("%w: malformed event secondary index backfill completion marker", ErrBadInput)
}

// ListEventFilterIDs returns up to limit event IDs from one same-slot filter
// secondary index (type or job_id) ordered lexicographically after cursor.
func (s *eventIndexStore) ListEventFilterIDs(ctx context.Context, idx EventFilterIndex, cursor string, limit int) ([]string, string, error) {
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	idxKey, err := resolveEventFilterIndexKey(idx)
	if err != nil {
		return nil, "", err
	}
	return s.store.scanLexMembers(ctx, idxKey, cursor, limit)
}

func resolveEventFilterIndexValue(idx EventFilterIndex) (string, error) {
	switch idx.Kind {
	case EventFilterType:
		if idx.EventType == "" {
			return "", fmt.Errorf("%w: empty event type for event filter index", ErrBadInput)
		}
		return idx.EventType, nil
	case EventFilterJob:
		if idx.JobID == "" {
			return "", fmt.Errorf("%w: empty job id for event filter index", ErrBadInput)
		}
		return idx.JobID, nil
	default:
		return "", fmt.Errorf("%w: unknown event filter index kind %q", ErrBadInput, idx.Kind)
	}
}

// PruneEventFilterIDs atomically removes stale event IDs from one same-slot
// filter secondary index, skipping any event whose live record still matches idx.
func (s *eventIndexStore) PruneEventFilterIDs(ctx context.Context, idx EventFilterIndex, eventIDs ...string) error {
	if len(eventIDs) == 0 {
		return nil
	}
	idxKey, err := resolveEventFilterIndexKey(idx)
	if err != nil {
		return err
	}
	filterValue, err := resolveEventFilterIndexValue(idx)
	if err != nil {
		return err
	}
	for start := 0; start < len(eventIDs); start += maxJobBatchLoadChunk {
		end := min(start+maxJobBatchLoadChunk, len(eventIDs))
		chunk := eventIDs[start:end]
		keys := make([]string, 0, 1+len(chunk))
		args := make([]any, 0, 2+len(chunk))
		keys = append(keys, idxKey)
		args = append(args, string(idx.Kind), filterValue)
		for _, id := range chunk {
			entKey, keyErr := EntitySlotKey(domain.KindEvent, id)
			if keyErr != nil {
				return fmt.Errorf("%w: %w", ErrBadInput, keyErr)
			}
			keys = append(keys, entKey)
			args = append(args, id)
		}
		if _, err := s.store.pin.Run(ctx, ControlEventFilterIndexPrune, keys, args, s.store.writePin); err != nil {
			return translateControl(err)
		}
	}
	return nil
}

// LoadEventsBatch loads payload and revision for every event ID in ids using
// same-slot pipelined HMGet commands, preserving positional order. Missing
// hashes are returned with Found=false instead of aborting the batch.
func (s *eventIndexStore) LoadEventsBatch(ctx context.Context, ids []string) ([]LoadedEntity, error) {
	return s.store.loadEntitiesBatch(ctx, domain.KindEvent, ids)
}

func parseEventBackfillEntryReply(reply any) (typeIndexed, jobIndexed bool, err error) {
	items, ok := reply.([]any)
	if !ok || len(items) != 2 {
		return false, false, fmt.Errorf("redisstore: malformed event secondary index backfill reply %T", reply)
	}
	var flags [2]bool
	for i, item := range items {
		n, ok := item.(int64)
		if !ok || (n != 0 && n != 1) {
			return false, false, fmt.Errorf("redisstore: malformed event secondary index backfill reply element %d: %T", i, item)
		}
		flags[i] = n == 1
	}
	return flags[0], flags[1], nil
}

func (s *eventIndexStore) backfillOneEventSecondaryIndex(ctx context.Context, raw json.RawMessage, report *EventSecondaryIndexMigrationReport) error {
	id, err := extractPayloadID(raw)
	if err != nil {
		return err
	}
	secKeys, err := eventSecondaryIndexKeysFromPayload(raw)
	if err != nil {
		return err
	}
	entKey, err := EntitySlotKey(domain.KindEvent, id)
	if err != nil {
		return err
	}
	reply, err := s.store.pin.Run(ctx, ControlEventIndexBackfillEntry,
		[]string{entKey, secKeys.typeKey, secKeys.jobKey},
		[]any{id},
		s.store.writePin)
	if err != nil {
		return translateControl(err)
	}
	typeIndexed, jobIndexed, err := parseEventBackfillEntryReply(reply)
	if err != nil {
		return err
	}
	if typeIndexed {
		report.IndexedTypeCount++
	}
	if jobIndexed {
		report.IndexedJobCount++
	}
	return nil
}

// BackfillEventSecondaryIndexes performs a one-time idempotent startup backfill
// populating {tenant:ctl-event}:idx:type:<sha256> and
// {tenant:ctl-event}:idx:job:<sha256> from pre-existing events, then writes the
// versioned completion marker in the same slot.
func (s *eventIndexStore) BackfillEventSecondaryIndexes(ctx context.Context, scanLimit int) (EventSecondaryIndexMigrationReport, error) {
	var report EventSecondaryIndexMigrationReport
	if scanLimit < 1 {
		return report, ErrBadInput
	}
	completed, err := s.store.EventSecondaryIndexBackfillCompleted(ctx)
	if err != nil {
		return report, err
	}
	if completed {
		arrivalReport, err := s.store.BackfillEventArrivalIndex(ctx, scanLimit)
		if err != nil {
			return report, err
		}
		report.AlreadyCompleted = arrivalReport.AlreadyCompleted
		return report, nil
	}
	cursor := ""
	for {
		raws, next, err := s.store.Scan(ctx, domain.KindEvent, cursor, scanLimit)
		if err != nil {
			return report, err
		}
		for _, raw := range raws {
			report.ScannedEvents++
			if err := s.store.backfillOneEventSecondaryIndex(ctx, raw, &report); err != nil {
				return report, err
			}
		}
		if next == "" {
			break
		}
		cursor = next
	}
	completeKey := EventSecondaryIndexBackfillCompleteKey()
	if _, err := s.store.pin.Run(ctx, ControlEventIndexBackfillComplete, []string{completeKey}, nil, s.store.writePin); err != nil {
		return report, translateControl(err)
	}
	if _, err := s.store.BackfillEventArrivalIndex(ctx, scanLimit); err != nil {
		return report, err
	}
	return report, nil
}
