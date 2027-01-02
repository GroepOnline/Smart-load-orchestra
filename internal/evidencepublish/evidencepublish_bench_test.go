package evidencepublish

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

type benchStaticDoer struct {
	status  int
	headers http.Header
	body    []byte
}

func (d *benchStaticDoer) Do(*http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: d.status,
		Header:     d.headers,
		Body:       io.NopCloser(bytes.NewReader(d.body)),
	}, nil
}

type benchNoopChecks struct {
	existing []githubbridge.CheckRun
}

func (c *benchNoopChecks) ListCheckRunsForRef(context.Context, string, string, string) ([]githubbridge.CheckRun, error) {
	return c.existing, nil
}

func (c *benchNoopChecks) CreateCheckRun(context.Context, string, string, githubbridge.CreateCheckRunInput) (int64, error) {
	return 123, nil
}

func (c *benchNoopChecks) UpdateCheckRun(context.Context, string, string, int64, githubbridge.UpdateCheckRunInput) error {
	return nil
}

type benchNoopLeaseClient struct {
	lease domain.ExclusiveLease
	etag  string
}

func (c *benchNoopLeaseClient) AcquireExclusiveLease(context.Context, string, string, int64) (domain.ExclusiveLease, string, error) {
	return c.lease, c.etag, nil
}

func (c *benchNoopLeaseClient) RenewExclusiveLease(_ context.Context, _ string, ttlMS int64, _ string) (domain.ExclusiveLease, string, error) {
	c.lease.Revision++
	c.lease.ExpiresAt = c.lease.ExpiresAt.Add(time.Duration(ttlMS) * time.Millisecond)
	return c.lease, c.etag, nil
}

func (c *benchNoopLeaseClient) ReleaseExclusiveLease(context.Context, string, string) error {
	return nil
}

func benchSyntheticToken() string {
	return strings.Join([]string{"bench", "ep", "token", "0001"}, "-")
}

func BenchmarkDecodeCompletionEvidence(b *testing.B) {
	event := testCompletionEvent()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		ev, err := DecodeCompletionEvidence(event)
		if err != nil || ev.AttemptID == "" {
			b.Fatalf("DecodeCompletionEvidence: %v", err)
		}
	}
}

func BenchmarkValidateJobEvidence(b *testing.B) {
	event := testCompletionEvent()
	ev, err := DecodeCompletionEvidence(event)
	if err != nil {
		b.Fatal(err)
	}
	job := testJob()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := ValidateJobEvidence(ev, job); err != nil {
			b.Fatalf("ValidateJobEvidence: %v", err)
		}
	}
}

func BenchmarkCheckOutput(b *testing.B) {
	event := testCompletionEvent()
	ev, err := DecodeCompletionEvidence(event)
	if err != nil {
		b.Fatal(err)
	}
	job := testJob()
	timeout := int64(600)
	job.Impact.ExecutionTimeoutSec = &timeout
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		out := checkOutput(ev, job, domain.Attempt{}, "success")
		if out == nil || out.Text == "" {
			b.Fatal("empty check output")
		}
	}
}

func BenchmarkPublishCompletionUpdate(b *testing.B) {
	event := testCompletionEvent()
	job := testJob()
	extID := externalIDPrefix + job.ID + ":" + event.Data["attempt_id"].(string)
	checks := &benchNoopChecks{
		existing: []githubbridge.CheckRun{
			{ID: 10, Name: "other/check", HeadSHA: job.Impact.HeadSHA, ExternalID: "other:1"},
			{ID: 99, Name: CheckName, HeadSHA: job.Impact.HeadSHA, ExternalID: extID},
		},
	}
	publisher := &Publisher{
		Control:        fakeControl{job: job},
		Checks:         checks,
		DetailsBaseURL: "https://telemetry.example.test/",
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := publisher.PublishCompletion(ctx, event); err != nil {
			b.Fatalf("PublishCompletion: %v", err)
		}
	}
}

func BenchmarkDecodeEvidenceCursorV2(b *testing.B) {
	raw := `{"version":2,"sequence_cursor":"seq:1048576"}`
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		state, err := decodeEvidenceCursor(raw)
		if err != nil || state.Version != 2 {
			b.Fatalf("decodeEvidenceCursor: %v", err)
		}
	}
}

func BenchmarkEncodeEvidenceCursor(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		raw, err := encodeEvidenceCursor("seq:1048576")
		if err != nil || raw == "" {
			b.Fatalf("encodeEvidenceCursor: %v", err)
		}
	}
}

func BenchmarkParseSequenceCursor(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		seq, err := parseSequenceCursor("seq:1048576")
		if err != nil || seq != 1048576 {
			b.Fatalf("parseSequenceCursor: %d, %v", seq, err)
		}
	}
}

func BenchmarkProcessBatchSequence100(b *testing.B) {
	const batchSize = 100
	baseTime := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	events := make([]domain.Event, 0, batchSize)
	job := testJob()
	existing := make([]githubbridge.CheckRun, 0, batchSize)
	for i := range batchSize {
		evID := domain.DeterministicEntityID(domain.KindEvent, "bench-seq-evt", strconv.Itoa(i))
		attID := domain.DeterministicEntityID(domain.KindAttempt, "bench-seq-att", strconv.Itoa(i))
		ev := completionEventWith(evID, attID, baseTime.Add(time.Duration(i)*time.Millisecond))
		events = append(events, ev)
		existing = append(existing, githubbridge.CheckRun{
			ID:         int64(i + 1),
			Name:       CheckName,
			HeadSHA:    job.Impact.HeadSHA,
			ExternalID: externalIDPrefix + job.ID + ":" + attID,
		})
	}
	seqCur := "seq:100"
	page := EventPage{Items: events, SequenceCursor: &seqCur}
	checks := &benchNoopChecks{existing: existing}
	publisher := &Publisher{
		Control:        fakeControl{job: job},
		Checks:         checks,
		DetailsBaseURL: "https://telemetry.example.test/",
	}
	ctx := context.Background()
	save := func(string) error { return nil }
	source := &benchRepeatSource{page: page}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		res, err := ProcessBatch(ctx, source, publisher, "", batchSize, save)
		if err != nil || res.Scanned != batchSize {
			b.Fatalf("ProcessBatch: res=%+v err=%v", res, err)
		}
	}
}

type benchRepeatSource struct {
	page EventPage
}

func (s *benchRepeatSource) ListEvents(context.Context, string) (EventPage, error) {
	return s.page, nil
}

func (s *benchRepeatSource) ListEventsFiltered(context.Context, EventQuery) (EventPage, error) {
	return s.page, nil
}

func BenchmarkListEventsFilteredClient(b *testing.B) {
	seqCur := "seq:50"
	nextCur := "seq:50"
	page := EventPage{
		Items:          []domain.Event{testCompletionEvent()},
		SequenceCursor: &seqCur,
		NextCursor:     &nextCur,
	}
	raw, err := json.Marshal(page)
	if err != nil {
		b.Fatal(err)
	}
	client := &APIClient{
		base:   "https://telemetry.example.test",
		tokens: auth.NewStaticTokenSource(benchSyntheticToken()),
		client: &benchStaticDoer{
			status:  http.StatusOK,
			headers: http.Header{"Content-Type": {"application/json"}},
			body:    raw,
		},
	}
	query := EventQuery{
		Cursor: "seq:25",
		Type:   CompletionEventType,
		JobID:  "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Limit:  100,
		Order:  EventOrderSeq,
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		got, err := client.ListEventsFiltered(ctx, query)
		if err != nil || len(got.Items) != 1 {
			b.Fatalf("ListEventsFiltered: %v", err)
		}
	}
}

func BenchmarkExclusiveLeaseRenewClient(b *testing.B) {
	lease := domain.ExclusiveLease{
		ID:            "exl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		SchemaVersion: domain.SchemaV1,
		Revision:      2,
		Key:           "worker:smart-ci-evidence:projection",
		HolderID:      "projector-1",
		FenceToken:    1,
		ExpiresAt:     time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC),
	}
	raw, err := json.Marshal(lease)
	if err != nil {
		b.Fatal(err)
	}
	hdr := make(http.Header)
	hdr.Set("Content-Type", "application/json")
	hdr.Set("ETag", `"rev-2"`)
	client := &APIClient{
		base:   "https://control.example.test",
		tokens: auth.NewStaticTokenSource(benchSyntheticToken()),
		client: &benchStaticDoer{
			status:  http.StatusOK,
			headers: hdr,
			body:    raw,
		},
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		updated, etag, err := client.RenewExclusiveLease(ctx, lease.ID, 2000, `"rev-1"`)
		if err != nil || updated.Revision != 2 || etag != `"rev-2"` {
			b.Fatalf("RenewExclusiveLease: %v", err)
		}
	}
}

func BenchmarkSingletonLeaseRenewAttempt(b *testing.B) {
	now := time.Now().UTC()
	leaseClient := &benchNoopLeaseClient{
		lease: domain.ExclusiveLease{
			ID:            "exl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			Key:           "worker:smart-ci-evidence:projection",
			HolderID:      "projector-1",
			FenceToken:    1,
			ExpiresAt:     now.Add(10 * time.Second),
		},
		etag: `"rev-1"`,
	}
	guard, err := AcquireSingletonLease(context.Background(), leaseClient, SingletonLeaseConfig{
		Key:           "worker:smart-ci-evidence:projection",
		HolderID:      "projector-1",
		TTL:           2 * time.Second,
		RenewInterval: 500 * time.Millisecond,
	})
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := guard.renewAttempt(ctx); err != nil {
			b.Fatalf("renewAttempt: %v", err)
		}
	}
}
