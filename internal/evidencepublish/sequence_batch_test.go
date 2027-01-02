package evidencepublish

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
)

type seqEntry struct {
	seq   int64
	event domain.Event
}

type mockSequenceSource struct {
	entries   []seqEntry
	pageLimit int
	queries   []EventQuery
}

func (m *mockSequenceSource) ListEvents(context.Context, string) (EventPage, error) {
	return EventPage{}, fmt.Errorf("unexpected lex ListEvents call")
}

func (m *mockSequenceSource) ListEventsFiltered(_ context.Context, query EventQuery) (EventPage, error) {
	m.queries = append(m.queries, query)
	if query.Order != EventOrderSeq {
		return EventPage{}, fmt.Errorf("expected order=seq, got %q", query.Order)
	}
	afterSeq := int64(0)
	if query.Cursor != "" {
		parsed, err := parseSequenceCursor(query.Cursor)
		if err != nil {
			return EventPage{}, err
		}
		afterSeq = parsed
	}
	limit := m.pageLimit
	if limit < 1 {
		limit = 100
	}
	if query.Limit > 0 && query.Limit < limit {
		limit = query.Limit
	}
	items := make([]domain.Event, 0, limit)
	watermark := afterSeq
	hasMore := false
	for _, entry := range m.entries {
		if entry.seq <= afterSeq {
			continue
		}
		if query.Type != "" && entry.event.Type != query.Type {
			watermark = entry.seq
			continue
		}
		if len(items) == limit {
			hasMore = true
			break
		}
		items = append(items, entry.event)
		watermark = entry.seq
	}
	seqCur := fmt.Sprintf("seq:%d", watermark)
	page := EventPage{Items: items, SequenceCursor: &seqCur}
	if hasMore {
		next := seqCur
		page.NextCursor = &next
	}
	return page, nil
}

type fastUniqueChecks struct {
	byExternalID map[string]int64
	byRef        map[string][]githubbridge.CheckRun
	creates      int
	updates      int
}

func newFastUniqueChecks() *fastUniqueChecks {
	return &fastUniqueChecks{
		byExternalID: map[string]int64{},
		byRef:        map[string][]githubbridge.CheckRun{},
	}
}

func (f *fastUniqueChecks) ListCheckRunsForRef(_ context.Context, _, _, ref string) ([]githubbridge.CheckRun, error) {
	return append([]githubbridge.CheckRun(nil), f.byRef[ref]...), nil
}

func (f *fastUniqueChecks) CreateCheckRun(_ context.Context, _, _ string, in githubbridge.CreateCheckRunInput) (int64, error) {
	if _, exists := f.byExternalID[in.ExternalID]; exists {
		return 0, fmt.Errorf("duplicate check run created for %s", in.ExternalID)
	}
	f.creates++
	id := int64(f.creates)
	f.byExternalID[in.ExternalID] = id
	f.byRef[in.HeadSHA] = append(f.byRef[in.HeadSHA], githubbridge.CheckRun{
		ID:         id,
		Name:       in.Name,
		HeadSHA:    in.HeadSHA,
		ExternalID: in.ExternalID,
	})
	return id, nil
}

func (f *fastUniqueChecks) UpdateCheckRun(_ context.Context, _, _ string, _ int64, _ githubbridge.UpdateCheckRunInput) error {
	f.updates++
	return nil
}

type perJobControl struct {
	base domain.Job
}

func (p perJobControl) GetJob(_ context.Context, jobID string) (domain.Job, error) {
	job := p.base
	job.ID = jobID
	impact := *p.base.Impact
	// Derive a deterministic unique 40-hex HeadSHA per job so ListCheckRunsForRef stays O(1).
	impact.HeadSHA = fmt.Sprintf("%040x", hashString(jobID))
	job.Impact = &impact
	return job, nil
}

func (p perJobControl) GetAttempt(_ context.Context, _ string) (domain.Attempt, error) {
	return domain.Attempt{}, nil
}

func hashString(s string) uint64 {
	var h uint64 = 14695981039346656037
	for i := range len(s) {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

func TestProcessBatchPublishesOver10kCompletionsWithConstantCursorSize(t *testing.T) {
	const totalCompletions = 10500
	const batchLimit = 500
	baseTime := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)

	entries := make([]seqEntry, 0, totalCompletions)
	for i := range totalCompletions {
		evID := domain.DeterministicEntityID(domain.KindEvent, "over-10k-evt", strconv.Itoa(i))
		attID := domain.DeterministicEntityID(domain.KindAttempt, "over-10k-att", strconv.Itoa(i))
		jobID := domain.DeterministicEntityID(domain.KindJob, "over-10k-job", strconv.Itoa(i))
		ev := completionEventWith(evID, attID, baseTime.Add(time.Duration(i)*time.Millisecond))
		ev.Data["job_id"] = jobID
		entries = append(entries, seqEntry{
			seq:   int64(i + 1),
			event: ev,
		})
	}

	source := &mockSequenceSource{entries: entries, pageLimit: 250}
	checks := newFastUniqueChecks()
	publisher := &Publisher{Control: perJobControl{base: testJob()}, Checks: checks, DetailsBaseURL: "https://telemetry.example.test/"}

	cursor := ""
	totalPublished := 0
	batches := 0
	var maxCursorBytes int
	for {
		result, err := ProcessBatch(context.Background(), source, publisher, cursor, batchLimit, func(next string) error {
			cursor = next
			return nil
		})
		if err != nil {
			t.Fatalf("batch %d failed: %v (result=%+v)", batches+1, err, result)
		}
		if result.TerminalError {
			t.Fatalf("batch %d returned TerminalError: %+v", batches+1, result)
		}
		if len(cursor) > maxCursorBytes {
			maxCursorBytes = len(cursor)
		}
		totalPublished += result.Published
		if result.Scanned == 0 {
			break
		}
		batches++
		if batches > 30 {
			t.Fatalf("too many batches (%d), cursor=%q", batches, cursor)
		}
	}

	if totalPublished != totalCompletions {
		t.Fatalf("totalPublished=%d, want %d", totalPublished, totalCompletions)
	}
	if checks.creates != totalCompletions {
		t.Fatalf("checks.creates=%d, want %d", checks.creates, totalCompletions)
	}
	if batches != totalCompletions/batchLimit {
		t.Fatalf("batches=%d, want %d", batches, totalCompletions/batchLimit)
	}
	// Constant-size version 2 sequence cursor must stay tiny (< 64 bytes) even past 10,500 events.
	if maxCursorBytes > 64 {
		t.Fatalf("maxCursorBytes=%d, want <= 64 bytes (cursor=%q)", maxCursorBytes, cursor)
	}
	state, err := decodeEvidenceCursor(cursor)
	if err != nil || state.Version != 2 || state.SequenceCursor != "seq:10500" {
		t.Fatalf("final cursor=%q state=%+v err=%v", cursor, state, err)
	}
}

func TestProcessBatchMigratesV1CursorToV2WithoutDuplicateChecks(t *testing.T) {
	baseTime := time.Date(2026, 12, 25, 1, 0, 0, 0, time.UTC)
	ev1 := completionEventWith("evt_7"+strings.Repeat("Z", 25), "att_01ARZ3NDEKTSV4RRFFQ69G5FAV", baseTime)
	ev2 := completionEventWith("evt_0"+strings.Repeat("0", 25), "att_01ARZ3NDEKTSV4RRFFQ69G5FAW", baseTime.Add(time.Second))

	v1Raw, err := json.Marshal(map[string]any{
		"version":             1,
		"processed_event_ids": []string{ev1.ID},
	})
	if err != nil {
		t.Fatal(err)
	}

	source := &mockSequenceSource{
		entries: []seqEntry{
			{seq: 1, event: ev1},
			{seq: 2, event: ev2},
		},
		pageLimit: 100,
	}
	checks := &fakeChecks{}
	publisher := newTestPublisher(fakeControl{job: testJob()}, checks)

	var persisted string
	res, err := ProcessBatch(context.Background(), source, publisher, string(v1Raw), 500, func(next string) error {
		persisted = next
		return nil
	})
	if err != nil {
		t.Fatalf("v1->v2 migration failed: %v", err)
	}
	if res.Scanned != 2 || res.Published != 1 || len(checks.calls) != 1 {
		t.Fatalf("res=%+v calls=%d, want Scanned=2 Published=1 calls=1 (no duplicate for ev1)", res, len(checks.calls))
	}
	state, err := decodeEvidenceCursor(persisted)
	if err != nil || state.Version != 2 || state.SequenceCursor != "seq:2" {
		t.Fatalf("migrated cursor=%q state=%+v err=%v", persisted, state, err)
	}
}

func TestProcessBatchFailsClosedOnInvalidOrRegressingSequenceCursors(t *testing.T) {
	ev := testCompletionEvent()
	publisher := newTestPublisher(fakeControl{job: testJob()}, &fakeChecks{})
	save := func(string) error { return nil }

	cases := []struct {
		name   string
		cursor string
		page   EventPage
	}{
		{
			name:   "missing_sequence_cursor",
			cursor: "",
			page:   EventPage{Items: []domain.Event{ev}},
		},
		{
			name:   "invalid_sequence_cursor_format",
			cursor: "",
			page:   EventPage{Items: []domain.Event{ev}, SequenceCursor: new("evt_123")},
		},
		{
			name:   "regressing_sequence_cursor",
			cursor: `{"version":2,"sequence_cursor":"seq:5"}`,
			page:   EventPage{Items: []domain.Event{ev}, SequenceCursor: new("seq:4")},
		},
		{
			name:   "non_advancing_non_empty_page",
			cursor: `{"version":2,"sequence_cursor":"seq:5"}`,
			page:   EventPage{Items: []domain.Event{ev}, SequenceCursor: new("seq:5")},
		},
		{
			name:   "next_cursor_disagrees_with_sequence_cursor",
			cursor: `{"version":2,"sequence_cursor":"seq:1"}`,
			page:   EventPage{Items: []domain.Event{ev}, NextCursor: new("seq:3"), SequenceCursor: new("seq:2")},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			src := &fakeSource{pages: []EventPage{tc.page}}
			res, err := ProcessBatch(context.Background(), src, publisher, tc.cursor, 10, save)
			if err == nil || !res.TerminalError {
				t.Fatalf("case %s: res=%+v err=%v, want fail-closed TerminalError", tc.name, res, err)
			}
		})
	}
}

type badRequestWithoutMaxSource struct {
	queries []EventQuery
	events  []domain.Event
}

func (b *badRequestWithoutMaxSource) ListEvents(context.Context, string) (EventPage, error) {
	return EventPage{}, fmt.Errorf("unexpected lex ListEvents call")
}

func (b *badRequestWithoutMaxSource) ListEventsFiltered(_ context.Context, query EventQuery) (EventPage, error) {
	b.queries = append(b.queries, query)
	if query.Limit > 0 {
		return EventPage{}, &StatusError{
			Status: http.StatusBadRequest,
			Body:   `{"detail":"bad request without usable page limit"}`,
		}
	}
	// Simulate server default page size larger than caller's remaining bound when limit is omitted.
	seqCur := fmt.Sprintf("seq:%d", len(b.events))
	return EventPage{Items: b.events, SequenceCursor: &seqCur}, nil
}

func TestListSequenceEventBatchDoesNotRetryUnboundedOn400WithoutServerMax(t *testing.T) {
	baseTime := time.Date(2026, 12, 25, 2, 0, 0, 0, time.UTC)
	ev1 := completionEventWith("evt_01ARZ3NDEKTSV4RRFFQ69G5FA1", "att_01ARZ3NDEKTSV4RRFFQ69G5FA1", baseTime)
	ev2 := completionEventWith("evt_01ARZ3NDEKTSV4RRFFQ69G5FA2", "att_01ARZ3NDEKTSV4RRFFQ69G5FA2", baseTime.Add(time.Second))
	ev3 := completionEventWith("evt_01ARZ3NDEKTSV4RRFFQ69G5FA3", "att_01ARZ3NDEKTSV4RRFFQ69G5FA3", baseTime.Add(2*time.Second))

	src := &badRequestWithoutMaxSource{events: []domain.Event{ev1, ev2, ev3}}
	_, _, err := listSequenceEventBatch(context.Background(), src, "", CompletionEventType, 2)
	if err == nil {
		t.Fatal("expected 400 StatusError, got nil")
	}
	var statusErr *StatusError
	if !errors.As(err, &statusErr) || statusErr.Status != http.StatusBadRequest {
		t.Fatalf("err=%v, want *StatusError(400) rather than batch-bound failure from unbounded retry", err)
	}
	if len(src.queries) != 1 || src.queries[0].Limit != 2 {
		t.Fatalf("queries=%+v, want single bounded query with Limit=2 (no unbounded retry with Limit=0)", src.queries)
	}
}
