package ilb

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestILBAutoresearchSubcommandDryRunAndLive(t *testing.T) {
	var seenMethod, seenURL, seenIfMatch string
	var seenDryRun bool

	apiDo := func(_ context.Context, method, rawurl string, _ []byte, headers http.Header, dryRun bool) (*http.Response, error) {
		seenMethod = method
		seenURL = rawurl
		seenIfMatch = headers.Get("If-Match")
		seenDryRun = dryRun
		if method == http.MethodGet && strings.HasSuffix(rawurl, PolicyStatusPath) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Status:     "200 OK",
				Header:     http.Header{"ETag": {`"rev-5"`}},
				Body: io.NopCloser(strings.NewReader(`{
					"policy_revision":5,"active_revision":5,"active_digest":"abcdef1234567890",
					"has_previous":false,"has_shadow":false,"canary_weight_pct":0,
					"slo_guardrails":{"enabled":false},"sync_status":{"state_revision":2,"pubsub_connected":true},
					"autoresearch_status":{
						"last_run_at":"2027-01-01T12:00:00Z",
						"trigger_source":"scheduled",
						"outcome":"skipped",
						"exported_records":12,
						"iterations_run":8,
						"baseline_score":1.5,
						"best_score":1.5,
						"skipped_reason":"no candidate improved objective"
					}
				}`)),
			}, nil
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Status:     "200 OK",
			Header:     http.Header{"ETag": {`"rev-6"`}},
			Body: io.NopCloser(strings.NewReader(`{
				"dry_run":true,"trigger_source":"manual","outcome":"dry_run",
				"exported_records":15,"iterations_run":8,"kept_count":2,
				"baseline_score":2.5,"best_score":1.9,"score_delta":-0.6,
				"staged":false,"candidate_digest":"fedcba9876543210",
				"completed_at":"2027-01-01T12:05:00Z","policy_revision":5
			}`)),
		}, nil
	}

	cmd := Command(func(flagVal string) (string, error) {
		if flagVal != "" {
			return flagVal, nil
		}
		return "https://control.example", nil
	}, apiDo)

	// 1. Dry-run does not require --if-match or --yes and renders table cleanly.
	var stdout, stderr bytes.Buffer
	if err := cmd(context.Background(), []string{"autoresearch", "--dry-run", "--table"}, strings.NewReader(""), &stdout, &stderr); err != nil {
		t.Fatalf("ilb autoresearch --dry-run --table: %v", err)
	}
	if seenMethod != http.MethodPost || seenURL != "https://control.example/v1/control/policy/ilb/autoresearch?dry_run=true" || seenIfMatch != "" || !seenDryRun {
		t.Fatalf("unexpected dry-run call: method=%s url=%s ifMatch=%q dryRun=%v", seenMethod, seenURL, seenIfMatch, seenDryRun)
	}
	out := stdout.String()
	for _, want := range []string{"outcome", "dry_run", "candidate_digest", "fedcba987654", "score_delta", "-0.6000"} {
		if !strings.Contains(out, want) {
			t.Fatalf("autoresearch table missing %q:\n%s", want, out)
		}
	}

	// 2. Live run auto-fetches ETag and requires confirmation (bypassed with --yes).
	stdout.Reset()
	stderr.Reset()
	if err := cmd(context.Background(), []string{"autoresearch", "--yes", "--json"}, strings.NewReader(""), &stdout, &stderr); err != nil {
		t.Fatalf("ilb autoresearch --yes --json: %v", err)
	}
	if seenMethod != http.MethodPost || seenURL != "https://control.example/v1/control/policy/ilb/autoresearch" || seenIfMatch != `"rev-5"` || seenDryRun {
		t.Fatalf("unexpected live call: method=%s url=%s ifMatch=%q dryRun=%v", seenMethod, seenURL, seenIfMatch, seenDryRun)
	}

	// 3. `chef-cli ilb status --table` displays persisted autoresearch_status fields.
	stdout.Reset()
	stderr.Reset()
	if err := cmd(context.Background(), []string{"status", "--table"}, strings.NewReader(""), &stdout, &stderr); err != nil {
		t.Fatalf("ilb status --table: %v", err)
	}
	statusOut := stdout.String()
	for _, want := range []string{
		"autoresearch_last_run_at",
		"autoresearch_trigger_source",
		"scheduled",
		"autoresearch_outcome",
		"skipped",
		"autoresearch_skipped_reason",
		"no candidate improved objective",
	} {
		if !strings.Contains(statusOut, want) {
			t.Fatalf("ilb status table missing %q:\n%s", want, statusOut)
		}
	}
}
