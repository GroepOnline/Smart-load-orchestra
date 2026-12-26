package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/evidencepublish"
)

func TestCollectParityCandidateGroupsSendsCompletionTypeFilterAndBoundedLimit(t *testing.T) {
	var gotQuery url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/telemetry/events" {
			http.NotFound(w, r)
			return
		}
		gotQuery = r.URL.Query()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(evidencepublish.EventPage{Items: []domain.Event{}})
	}))
	defer srv.Close()

	client, err := evidencepublish.NewAPIClient(srv.URL, "token", "test-version", time.Second)
	if err != nil {
		t.Fatalf("NewAPIClient: %v", err)
	}
	report := &parityProjectionReport{SkipReasons: map[string]int{}}
	_, err = collectParityCandidateGroups(
		context.Background(),
		client,
		client,
		parityCohort{},
		parityProjectionOptions{
			maxEvents:   10000,
			windowStart: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
			windowEnd:   time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC),
		},
		report,
	)
	if err != nil {
		t.Fatalf("collectParityCandidateGroups: %v", err)
	}
	if gotQuery.Get("type") != evidencepublish.CompletionEventType {
		t.Fatalf("query type=%q, want %q", gotQuery.Get("type"), evidencepublish.CompletionEventType)
	}
	if gotQuery.Get("limit") != strconv.Itoa(evidencepublish.DefaultEventPageLimit) {
		t.Fatalf("query limit=%q, want %d", gotQuery.Get("limit"), evidencepublish.DefaultEventPageLimit)
	}
}
