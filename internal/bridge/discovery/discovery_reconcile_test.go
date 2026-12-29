package discovery

import (
	"context"
	"encoding/json"
	bridgedirect "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/direct"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func reconciliationBool(value bool) *bool {
	return &value
}

func reconciliationPullCandidate(pullNumber int, draft bool) sourceDiscoveryCandidate {
	return sourceDiscoveryCandidate{
		SourceType:             "pull_request",
		Ref:                    "feature",
		HeadSHA:                testDiscoveryPRHeadSHA,
		TreeSHA:                testDiscoveryPRTreeSHA,
		TreeResolution:         "RESOLVED_AUTHENTICATED_READ",
		AdmissionReady:         false,
		FreshnessCheck:         "REQUIRED_BEFORE_EXECUTION",
		EventDedupe:            "REQUIRED_BY_CONSUMER",
		WorkloadClassification: "REQUIRED_BEFORE_EXECUTION",
		PullNumber:             pullNumber,
		Draft:                  reconciliationBool(draft),
		SameRepository:         reconciliationBool(true),
		RepositoryID:           1001,
		HeadRepo:               "org/repo",
		HeadRepoID:             1001,
		BaseRepo:               "org/repo",
		BaseRepoID:             1001,
		BaseRepositoryExact:    reconciliationBool(true),
		BaseRef:                "main",
		BaseSHA:                testDirectBeforeSHA,
	}
}

func reconciliationDiscoveryReport(candidates ...sourceDiscoveryCandidate) *sourceDiscoveryReport {
	repositoriesTotal := 1
	sourceCandidates := len(candidates)
	return &sourceDiscoveryReport{
		SchemaVersion:        ciRunnersDiscoverySchemaVersion,
		Mode:                 ciRunnersDiscoveryMode,
		ObservedAt:           testDiscoveryObservedAt,
		RepositoriesTotal:    &repositoriesTotal,
		RepositoriesByStatus: map[string]int{"OBSERVED": 1},
		SourceCandidates:     &sourceCandidates,
		RequiredControls:     append([]string(nil), requiredDiscoveryControls...),
		Repositories: []sourceDiscoveryRepository{{
			Repository:   "org/repo",
			RepositoryID: 1001,
			Visibility:   "private",
			Private:      reconciliationBool(true),
			Status:       "OBSERVED",
			Errors:       []string{},
			Candidates:   candidates,
		}},
	}
}

func reconciliationTestJob(t *testing.T, idSuffix string, state domain.JobState, pullNumber int) domain.Job {
	t.Helper()
	job := cancellationTestJob(t, idSuffix, state, pullNumber)
	job.Impact.RepositoryID = 1001
	if err := job.Validate(); err != nil {
		t.Fatalf("test job invalid: %v", err)
	}
	return job
}

func runDiscoveryReconciliation(t *testing.T, report *sourceDiscoveryReport, serverURL string) (discoveryReconciliationReport, error) {
	t.Helper()
	return reconcileDiscoveryPullRequestJobs(context.Background(), "poll-discovery", report, serverURL+"/v1/control/jobs", testControlClient(t, 5*time.Second), io.Discard)
}

func TestDiscoveryReconciliationCancelsAbsentExactPullRequestJob(t *testing.T) {
	matching := reconciliationTestJob(t, "KA", domain.JobQueued, 7)
	otherPull := reconciliationTestJob(t, "KB", domain.JobQueued, 8)
	terminal := reconciliationTestJob(t, "KC", domain.JobSucceeded, 7)
	server, control := newCancellationControlServer(t, matching, otherPull, terminal)
	defer server.Close()

	report, err := runDiscoveryReconciliation(t, reconciliationDiscoveryReport(), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if report.Scanned != 3 || report.Considered != 2 || report.Matched != 2 || report.Cancelled != 2 || len(report.JobIDs) != 2 || len(report.Items) != 2 {
		t.Fatalf("report=%+v", report)
	}
	for _, item := range report.Items {
		if item.Reason != "absent_from_complete_discovery" || item.Result != "cancelled" || item.RepositoryID != 1001 || item.PullNumber <= 0 {
			t.Fatalf("item=%+v", item)
		}
	}
	if control.jobs[matching.ID].State != domain.JobCancelled || control.jobs[otherPull.ID].State != domain.JobCancelled {
		t.Fatalf("jobs=%+v", control.jobs)
	}
	if control.jobs[terminal.ID].State != domain.JobSucceeded {
		t.Fatal("terminal job was cancelled")
	}
	if len(control.puts) != 0 || len(control.orderingPosts) != 2 {
		t.Fatalf("puts=%+v orderingPosts=%+v", control.puts, control.orderingPosts)
	}
}

func TestDiscoveryReconciliationCancelsDraftExactPullRequestJob(t *testing.T) {
	matching := reconciliationTestJob(t, "KA", domain.JobRunning, 7)
	server, control := newCancellationControlServer(t, matching)
	defer server.Close()

	report, err := runDiscoveryReconciliation(t, reconciliationDiscoveryReport(reconciliationPullCandidate(7, true)), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if report.Matched != 1 || report.Cancelled != 1 || len(report.Items) != 1 {
		t.Fatalf("report=%+v", report)
	}
	if report.Items[0].Reason != "draft_in_complete_discovery" || report.Items[0].Result != "cancelled" || report.Items[0].PullNumber != 7 {
		t.Fatalf("item=%+v", report.Items[0])
	}
	if control.jobs[matching.ID].State != domain.JobCancelled {
		t.Fatalf("job=%+v", control.jobs[matching.ID])
	}
}

func TestDiscoveryReconciliationKeepsPresentNonDraftPullRequestJob(t *testing.T) {
	matching := reconciliationTestJob(t, "KA", domain.JobQueued, 7)
	server, control := newCancellationControlServer(t, matching)
	defer server.Close()

	report, err := runDiscoveryReconciliation(t, reconciliationDiscoveryReport(reconciliationPullCandidate(7, false)), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if report.Considered != 1 || report.Matched != 0 || report.Cancelled != 0 {
		t.Fatalf("report=%+v", report)
	}
	if control.jobs[matching.ID].State != domain.JobQueued || len(control.puts) != 0 {
		t.Fatalf("job=%+v puts=%+v", control.jobs[matching.ID], control.puts)
	}
}

func TestDiscoveryReconciliationDoesNotCancelAmbiguousRepositoryIdentity(t *testing.T) {
	t.Run("same name with contradictory repository id", func(t *testing.T) {
		job := reconciliationTestJob(t, "KA", domain.JobQueued, 7)
		job.Impact.RepositoryID = 2002
		server, control := newCancellationControlServer(t, job)
		defer server.Close()

		report, err := runDiscoveryReconciliation(t, reconciliationDiscoveryReport(), server.URL)
		if err != nil {
			t.Fatal(err)
		}
		if report.Ambiguous != 1 || len(report.AmbiguousJobIDs) != 1 || report.Matched != 0 || len(control.puts) != 0 {
			t.Fatalf("report=%+v puts=%+v", report, control.puts)
		}
	})
	t.Run("legacy missing repository id", func(t *testing.T) {
		job := reconciliationTestJob(t, "KA", domain.JobQueued, 7)
		job.Impact.RepositoryID = 0
		server, control := newCancellationControlServer(t, job)
		defer server.Close()

		report, err := runDiscoveryReconciliation(t, reconciliationDiscoveryReport(), server.URL)
		if err != nil {
			t.Fatal(err)
		}
		if report.Ambiguous != 1 || len(report.AmbiguousJobIDs) != 1 || report.Matched != 0 || len(control.puts) != 0 {
			t.Fatalf("report=%+v puts=%+v", report, control.puts)
		}
	})
}

func TestDiscoveryReconciliationSkipsRepositoriesOutsideCoverage(t *testing.T) {
	job := reconciliationTestJob(t, "KA", domain.JobQueued, 7)
	job.Impact.Repo = "org/other"
	job.Impact.RepositoryID = 2002
	server, control := newCancellationControlServer(t, job)
	defer server.Close()

	report, err := runDiscoveryReconciliation(t, reconciliationDiscoveryReport(), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if report.Considered != 0 || report.Ambiguous != 0 || report.Matched != 0 || len(control.puts) != 0 {
		t.Fatalf("report=%+v puts=%+v", report, control.puts)
	}
}

func TestDiscoveryReconciliationOrdersCancellationAgainstLateAdmission(t *testing.T) {
	initial := reconciliationTestJob(t, "KA", domain.JobQueued, 7)
	late := reconciliationTestJob(t, "KB", domain.JobQueued, 7)
	jobs := map[string]domain.Job{initial.ID: initial}
	orderingCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/jobs":
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []domain.Job{initial}})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/control/pull-request-cancellations":
			orderingCalls++
			jobs[late.ID] = late
			ids := make([]string, 0, len(jobs))
			for id := range jobs {
				ids = append(ids, id)
			}
			slices.Sort(ids)
			cancelled := make([]string, 0, len(ids))
			for _, id := range ids {
				job := jobs[id]
				if bridgedirect.DirectJobCancellationActive(job.State) {
					job.State = domain.JobCancelled
					job.Revision++
					jobs[id] = job
					cancelled = append(cancelled, id)
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"scanned": len(ids), "matched": len(cancelled), "cancelled": len(cancelled), "already_inactive": 0, "job_ids": cancelled})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	report, err := runDiscoveryReconciliation(t, reconciliationDiscoveryReport(), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if orderingCalls != 1 {
		t.Fatalf("orderingCalls=%d", orderingCalls)
	}
	if jobs[initial.ID].State != domain.JobCancelled || jobs[late.ID].State != domain.JobCancelled {
		t.Fatalf("jobs=%+v", jobs)
	}
	if report.Cancelled != 2 || len(report.JobIDs) != 2 || len(report.Items) != 2 {
		t.Fatalf("late admission escaped reconciliation ordering: report=%+v", report)
	}
}

func TestDiscoveryCancellationIdempotencyKeyBindsExactReportContent(t *testing.T) {
	base := reconciliationDiscoveryReport(reconciliationPullCandidate(7, false))
	base.ObservedAt = "2026-12-10T22:00:00Z"
	first, err := discoveryCancellationIdempotencyKey("poll-github-private-internal", base)
	if err != nil {
		t.Fatal(err)
	}
	again, err := discoveryCancellationIdempotencyKey("poll-github-private-internal", base)
	if err != nil {
		t.Fatal(err)
	}
	if first != again {
		t.Fatalf("same report key changed: %q vs %q", first, again)
	}
	changed := reconciliationDiscoveryReport(reconciliationPullCandidate(7, false))
	changed.ObservedAt = "2026-12-10T22:00:00Z"
	changed.Repositories[0].Candidates[0].HeadSHA = testDirectTreeSHA
	different, err := discoveryCancellationIdempotencyKey("poll-github-private-internal", changed)
	if err != nil {
		t.Fatal(err)
	}
	if different == first {
		t.Fatal("changed discovery report reused the same cancellation idempotency key")
	}
}
