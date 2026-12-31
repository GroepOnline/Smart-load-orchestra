package ilb

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func sampleStatus() PolicyStatus {
	now := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	return PolicyStatus{
		PolicyRevision:  5,
		ActiveRevision:  4,
		ActiveDigest:    "abcdef1234567890",
		ActivePolicy:    json.RawMessage(`{"Weights":{"Latency":1}}`),
		HasPrevious:     true,
		PreviousDigest:  "prev1234567890",
		HasShadow:       true,
		ShadowRevision:  5,
		ShadowDigest:    "shadow1234567890",
		CanaryWeightPct: 10,
		ShadowStats: &ShadowStats{
			Observations:          25,
			Divergences:           2,
			StagedAt:              now,
			MinObservations:       20,
			MinObservationWindowS: 60,
			ReadyToPromote:        true,
		},
		CanaryStats: &CanaryStats{
			Observations:    12,
			ErrorRatePct:    0.5,
			FailoverRatePct: 1.0,
		},
		ActiveStats: &CanaryStats{
			Observations: 100,
			ErrorRatePct: 0.1,
		},
		SLOGuardrails: SLOGuardrails{
			Enabled:            true,
			MaxErrorRatePct:    5,
			MaxFailoverRatePct: 10,
			MaxErrors:          3,
			MaxPSIBreaches:     2,
			MinSamples:         20,
			SoakWindowSec:      120,
		},
		LastRollbackReason: "error rate spike",
		SyncStatus: SyncStatus{
			StateRevision:   5,
			LastSyncedAt:    &now,
			SyncSource:      "pubsub",
			PubSubConnected: true,
		},
	}
}

type recordedReq struct {
	method  string
	path    string
	rawQ    string
	ifMatch string
	body    string
}

func newTestRunner(t *testing.T, handler http.HandlerFunc) (func(context.Context, []string, *strings.Reader, *bytes.Buffer, *bytes.Buffer) error, *httptest.Server) {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	cmd := Command(
		func(flagVal string) (string, error) {
			if strings.TrimSpace(flagVal) != "" {
				return strings.TrimRight(flagVal, "/"), nil
			}
			return srv.URL, nil
		},
		func(ctx context.Context, method, rawurl string, body []byte, headers http.Header, _ bool) (*http.Response, error) {
			req, err := http.NewRequestWithContext(ctx, method, rawurl, bytes.NewReader(body))
			if err != nil {
				return nil, err
			}
			for k, vals := range headers {
				for _, v := range vals {
					req.Header.Add(k, v)
				}
			}
			return srv.Client().Do(req)
		},
	)
	return func(ctx context.Context, args []string, stdin *strings.Reader, stdout, stderr *bytes.Buffer) error {
		return cmd(ctx, args, stdin, stdout, stderr)
	}, srv
}

func TestILBStatusShadowCanaryPromoteRollback(t *testing.T) {
	var seen []recordedReq
	st := sampleStatus()
	execCmd, _ := newTestRunner(t, func(w http.ResponseWriter, r *http.Request) {
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(r.Body)
		seen = append(seen, recordedReq{r.Method, r.URL.Path, r.URL.RawQuery, r.Header.Get("If-Match"), buf.String()})
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("ETag", `"rev-5"`)
		_ = json.NewEncoder(w).Encode(st)
	})

	ctx := context.Background()
	var out, errBuf bytes.Buffer

	// status --table and --json
	if err := execCmd(ctx, []string{"status", "--table"}, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("status --table: %v", err)
	}
	for _, want := range []string{"ready_to_promote", "true", "shadow_divergences", "sync_pubsub_connected", "last_rollback_reason"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("missing %q in table output:\n%s", want, out.String())
		}
	}
	out.Reset()
	if err := execCmd(ctx, []string{"status", "--json"}, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("status --json: %v", err)
	}
	var got PolicyStatus
	if err := json.Unmarshal(out.Bytes(), &got); err != nil || got.PolicyRevision != 5 {
		t.Fatalf("invalid json output: err=%v got=%+v", err, got)
	}

	// shadow with --dry-run (skips confirmation)
	polPath := filepath.Join(t.TempDir(), "policy.json")
	if err := os.WriteFile(polPath, []byte(`{"Weights":{"Latency":1}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	seen = nil
	out.Reset()
	if err := execCmd(ctx, []string{"shadow", "--file", polPath, "--min-observations", "15", "--min-window-sec", "30", "--dry-run"}, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("shadow --dry-run: %v", err)
	}
	if len(seen) != 2 || seen[1].path != PolicyShadowPath || seen[1].rawQ != "dry_run=true" || seen[1].ifMatch != `"rev-5"` {
		t.Fatalf("unexpected shadow requests: %+v", seen)
	}

	// canary with --yes
	seen = nil
	out.Reset()
	if err := execCmd(ctx, []string{"canary", "--weight", "10", "--if-match", "rev-5", "--yes", "--table"}, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("canary --yes: %v", err)
	}
	if len(seen) != 1 || seen[0].path != PolicyCanaryPath || !strings.Contains(seen[0].body, `"canary_weight_pct":10`) {
		t.Fatalf("unexpected canary request: %+v", seen)
	}

	// promote with --yes
	seen = nil
	out.Reset()
	if err := execCmd(ctx, []string{"promote", "--yes", "--min-observations", "30"}, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("promote --yes: %v", err)
	}
	if len(seen) != 2 || seen[1].path != PolicyPromotePath || seen[1].method != http.MethodPost {
		t.Fatalf("unexpected promote requests: %+v", seen)
	}

	// rollback confirmation abort and --yes
	seen = nil
	if err := execCmd(ctx, []string{"rollback", "--if-match", "rev-5"}, strings.NewReader("n\n"), &out, &errBuf); err == nil || !strings.Contains(err.Error(), "aborted") {
		t.Fatalf("expected rollback abort, got %v", err)
	}
	if len(seen) != 0 {
		t.Fatalf("aborted rollback must not call server, got %+v", seen)
	}
	if err := execCmd(ctx, []string{"rollback", "--if-match", "rev-5", "--yes"}, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("rollback --yes: %v", err)
	}
	if len(seen) != 1 || seen[0].path != PolicyRollbackPath {
		t.Fatalf("unexpected rollback request: %+v", seen)
	}
}

func TestILBConfirmationConsistentAcrossAllMutations(t *testing.T) {
	var mutations int
	st := sampleStatus()
	execCmd, _ := newTestRunner(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			mutations++
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("ETag", `"rev-5"`)
		_ = json.NewEncoder(w).Encode(st)
	})

	polPath := filepath.Join(t.TempDir(), "policy.json")
	if err := os.WriteFile(polPath, []byte(`{"Weights":{"Latency":1}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// shadow, canary, and guardrails must prompt and abort on "n\n" when --yes is omitted.
	for _, tc := range []struct {
		name string
		args []string
	}{
		{name: "shadow", args: []string{"shadow", "--file", polPath, "--if-match", "rev-5"}},
		{name: "canary", args: []string{"canary", "--weight", "15", "--if-match", "rev-5"}},
		{name: "guardrails", args: []string{"guardrails", "--max-error-rate-pct", "2.5", "--if-match", "rev-5"}},
	} {
		var out, errBuf bytes.Buffer
		err := execCmd(ctx, tc.args, strings.NewReader("n\n"), &out, &errBuf)
		if err == nil || !strings.Contains(err.Error(), "aborted") {
			t.Fatalf("%s: expected abort without --yes, got err=%v", tc.name, err)
		}
		if !strings.Contains(errBuf.String(), "Confirm ILB "+tc.name) {
			t.Fatalf("%s: expected confirmation prompt on stderr, got %q", tc.name, errBuf.String())
		}
	}
	if mutations != 0 {
		t.Fatalf("aborted mutations sent %d HTTP writes, want 0", mutations)
	}

	// Piped stdin (--file -) without --yes or --dry-run must fail closed with clear guidance.
	var out, errBuf bytes.Buffer
	err := execCmd(ctx, []string{"shadow", "--file", "-", "--if-match", "rev-5"}, strings.NewReader(`{"Weights":{"Latency":1}}`), &out, &errBuf)
	if err == nil || !strings.Contains(err.Error(), "requires --yes or --dry-run") {
		t.Fatalf("expected --file - confirmation error, got %v", err)
	}

	// Confirming interactively with "y\n" proceeds.
	if err := execCmd(ctx, []string{"canary", "--weight", "15", "--if-match", "rev-5"}, strings.NewReader("y\n"), &out, &errBuf); err != nil {
		t.Fatalf("canary confirmed with y: %v", err)
	}
	if mutations != 1 {
		t.Fatalf("expected 1 confirmed mutation, got %d", mutations)
	}
}

func TestILBGuardrailsMergesWithStoredSettings(t *testing.T) {
	var seen []recordedReq
	st := sampleStatus()
	execCmd, _ := newTestRunner(t, func(w http.ResponseWriter, r *http.Request) {
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(r.Body)
		seen = append(seen, recordedReq{r.Method, r.URL.Path, r.URL.RawQuery, r.Header.Get("If-Match"), buf.String()})
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("ETag", `"rev-5"`)
		_ = json.NewEncoder(w).Encode(st)
	})

	var out, errBuf bytes.Buffer
	// Only update --max-error-rate-pct; stored enabled=true and other thresholds must be preserved.
	if err := execCmd(context.Background(), []string{"guardrails", "--max-error-rate-pct", "2.5", "--yes"}, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("guardrails partial update: %v", err)
	}
	if len(seen) != 2 || seen[0].method != http.MethodGet || seen[1].method != http.MethodPut || seen[1].path != PolicyGuardrailsPath {
		t.Fatalf("expected GET then PUT, got %+v", seen)
	}
	var req UpdateSLOGuardrailsRequest
	if err := json.Unmarshal([]byte(seen[1].body), &req); err != nil {
		t.Fatalf("unmarshal PUT body: %v", err)
	}
	g := req.SLOGuardrails
	if !g.Enabled || g.MaxErrorRatePct != 2.5 || g.MaxFailoverRatePct != 10 || g.MaxErrors != 3 || g.MaxPSIBreaches != 2 || g.MinSamples != 20 || g.SoakWindowSec != 120 {
		t.Fatalf("partial guardrails update clobbered stored fields: %+v", g)
	}
}

func TestILBHelpAndErrors(t *testing.T) {
	execCmd, _ := newTestRunner(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(http.StatusPreconditionFailed)
		_, _ = w.Write([]byte(`{"title":"Precondition Failed","status":412}`))
	})
	ctx := context.Background()
	var out, errBuf bytes.Buffer

	if err := execCmd(ctx, []string{"--help"}, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("--help: %v", err)
	}
	help := out.String()
	if strings.Contains(help, `\n`) {
		t.Fatalf("help output contains literal escaped newline: %q", help)
	}
	if strings.Count(help, "\n") < 7 {
		t.Fatalf("expected multiline usage output, got:\n%s", help)
	}

	if err := execCmd(ctx, []string{"rollback", "--if-match", "rev-5", "--yes"}, strings.NewReader(""), &out, &errBuf); err == nil || !strings.Contains(err.Error(), "412") || !strings.Contains(err.Error(), "chef-cli ilb status") {
		t.Fatalf("expected 412 guidance, got %v", err)
	}
	if err := execCmd(ctx, []string{"status", "--json", "--table"}, strings.NewReader(""), &out, &errBuf); err == nil {
		t.Fatal("expected error for --json + --table")
	}
	if err := execCmd(ctx, []string{"canary", "--weight", "101"}, strings.NewReader(""), &out, &errBuf); err == nil {
		t.Fatal("expected error for --weight > 100")
	}
	if err := execCmd(ctx, []string{"shadow"}, strings.NewReader(""), &out, &errBuf); err == nil {
		t.Fatal("expected error for missing --file")
	}
	if err := execCmd(ctx, []string{"bogus"}, strings.NewReader(""), &out, &errBuf); err == nil {
		t.Fatal("expected error for unknown subcommand")
	}
	if err := execCmd(ctx, nil, strings.NewReader(""), &out, &errBuf); err == nil {
		t.Fatal("expected error for missing subcommand")
	}
	if err := execCmd(ctx, []string{"canary", "--weight", "10", "--if-match", "bad", "--yes"}, strings.NewReader(""), &out, &errBuf); err == nil {
		t.Fatal("expected error for invalid --if-match")
	}
	if err := execCmd(ctx, []string{"promote", "--min-observations", "-1", "--if-match", "rev-5", "--yes"}, strings.NewReader(""), &out, &errBuf); err == nil {
		t.Fatal("expected error for negative --min-observations")
	}
	if shortDigest("") != "-" || shortDigest("abc") != "abc" {
		t.Fatal("unexpected shortDigest results")
	}
}

func TestILBFilesEnvelopesAndAllGuardrailFlags(t *testing.T) {
	var seen []recordedReq
	st := sampleStatus()
	execCmd, _ := newTestRunner(t, func(w http.ResponseWriter, r *http.Request) {
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(r.Body)
		seen = append(seen, recordedReq{r.Method, r.URL.Path, r.URL.RawQuery, r.Header.Get("If-Match"), buf.String()})
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("ETag", `"rev-5"`)
		_ = json.NewEncoder(w).Encode(st)
	})
	ctx := context.Background()
	tmp := t.TempDir()

	// Shadow with {"policy": ...} envelope
	envPath := filepath.Join(tmp, "shadow_env.json")
	if err := os.WriteFile(envPath, []byte(`{"policy":{"Weights":{"Latency":2}},"min_observations":10}`), 0o600); err != nil {
		t.Fatal(err)
	}
	var out, errBuf bytes.Buffer
	if err := execCmd(ctx, []string{"--endpoint", "", "shadow", "--file", envPath, "--if-match", "rev-5", "--yes"}, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("shadow envelope: %v", err)
	}

	// Canary with --file guardrails envelope
	gEnvPath := filepath.Join(tmp, "guardrails_env.json")
	if err := os.WriteFile(gEnvPath, []byte(`{"slo_guardrails":{"enabled":true,"max_errors":4}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := execCmd(ctx, []string{"canary", "--weight", "25", "--file", gEnvPath, "--if-match", "rev-5", "--yes"}, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("canary with guardrails envelope: %v", err)
	}

	// Guardrails with raw JSON file + all override flags
	gRawPath := filepath.Join(tmp, "guardrails_raw.json")
	if err := os.WriteFile(gRawPath, []byte(`{"enabled":false,"max_errors":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	seen = nil
	if err := execCmd(ctx, []string{
		"guardrails", "--file", gRawPath, "--enabled",
		"--max-error-rate-pct", "3.5", "--max-failover-rate-pct", "7.5",
		"--max-errors", "9", "--max-psi-breaches", "4",
		"--min-samples", "50", "--soak-window-sec", "300",
		"--yes",
	}, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("guardrails raw + all flags: %v", err)
	}
	if len(seen) != 2 || !strings.Contains(seen[1].body, `"max_psi_breaches":4`) || !strings.Contains(seen[1].body, `"soak_window_sec":300`) {
		t.Fatalf("unexpected guardrails file+flags requests: %+v", seen)
	}

	// Promote with no body overrides
	seen = nil
	if err := execCmd(ctx, []string{"promote", "--if-match", "rev-5", "--yes"}, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("promote empty body: %v", err)
	}
	if len(seen) != 1 || seen[0].body != "" {
		t.Fatalf("expected empty promote body, got %+v", seen)
	}

	// Subcommand --help returns nil cleanly
	for _, sub := range []string{"status", "shadow", "canary", "guardrails", "promote", "rollback"} {
		if err := execCmd(ctx, []string{sub, "--help"}, strings.NewReader(""), &out, &errBuf); err != nil {
			t.Fatalf("%s --help: %v", sub, err)
		}
	}
}
