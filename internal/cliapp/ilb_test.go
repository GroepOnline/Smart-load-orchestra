package cliapp

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cliilb "github.com/GroepOnline/Smart-load-orchestra/internal/cli/ilb"
)

func sampleILBStatusPayload() cliilb.PolicyStatus {
	now := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	return cliilb.PolicyStatus{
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
		ShadowStats: &cliilb.ShadowStats{
			Observations:          25,
			Divergences:           2,
			StagedAt:              now,
			MinObservations:       20,
			MinObservationWindowS: 60,
			ReadyToPromote:        true,
		},
		CanaryStats: &cliilb.CanaryStats{
			Observations:    12,
			ErrorRatePct:    0.5,
			FailoverRatePct: 1.0,
		},
		ActiveStats: &cliilb.CanaryStats{
			Observations: 100,
			ErrorRatePct: 0.1,
		},
		SLOGuardrails: cliilb.SLOGuardrails{
			Enabled:            true,
			MaxErrorRatePct:    5,
			MaxFailoverRatePct: 10,
		},
		LastRollbackReason: "error rate spike",
		SyncStatus: cliilb.SyncStatus{
			StateRevision:   5,
			LastSyncedAt:    &now,
			SyncSource:      "pubsub",
			PubSubConnected: true,
		},
	}
}

type recordedILBReq struct {
	method  string
	path    string
	rawQ    string
	ifMatch string
	body    string
}

func startILBTestServer(t *testing.T, statusPayload cliilb.PolicyStatus) (*httptest.Server, *[]recordedILBReq) {
	t.Helper()
	var seen []recordedILBReq
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(r.Body)
		seen = append(seen, recordedILBReq{r.Method, r.URL.Path, r.URL.RawQuery, r.Header.Get("If-Match"), buf.String()})
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("ETag", `"rev-5"`)
		_ = json.NewEncoder(w).Encode(statusPayload)
	}))
	t.Cleanup(srv.Close)
	t.Setenv(envControlEndpoint, srv.URL)
	t.Setenv(envAuthToken, "tok-test")
	return srv, &seen
}

func TestILBCLIStatusAndShadow(t *testing.T) {
	_, seen := startILBTestServer(t, sampleILBStatusPayload())

	// 1. status --table
	var out, errBuf bytes.Buffer
	if err := run([]string{"ilb", "status", "--table"}, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("ilb status --table: %v", err)
	}
	for _, want := range []string{"ready_to_promote", "true", "shadow_divergences", "sync_pubsub_connected", "last_rollback_reason"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("expected %q in table output:\n%s", want, out.String())
		}
	}

	// 2. status --json
	out.Reset()
	if err := run([]string{"ilb", "status", "--json"}, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("ilb status --json: %v", err)
	}
	var gotStatus cliilb.PolicyStatus
	if err := json.Unmarshal(out.Bytes(), &gotStatus); err != nil || gotStatus.PolicyRevision != 5 {
		t.Fatalf("invalid json output: err=%v status=%+v", err, gotStatus)
	}

	// 3. shadow --file --dry-run (auto ETag lookup)
	polPath := filepath.Join(t.TempDir(), "policy.json")
	if err := os.WriteFile(polPath, []byte(`{"Weights":{"Latency":1}}`), 0o600); err != nil {
		t.Fatalf("write policy file: %v", err)
	}
	*seen = nil
	out.Reset()
	if err := run([]string{"ilb", "shadow", "--file", polPath, "--min-observations", "15", "--min-window-sec", "30", "--dry-run"}, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("ilb shadow: %v", err)
	}
	reqs := *seen
	if len(reqs) != 2 || reqs[0].method != http.MethodGet || reqs[1].method != http.MethodPut ||
		reqs[1].path != cliilb.PolicyShadowPath || reqs[1].rawQ != "dry_run=true" || reqs[1].ifMatch != `"rev-5"` {
		t.Fatalf("unexpected shadow requests: %+v", reqs)
	}
}

func TestILBCLICanaryGuardrailsPromoteRollback(t *testing.T) {
	_, seen := startILBTestServer(t, sampleILBStatusPayload())
	var out, errBuf bytes.Buffer

	// 1. canary --weight 10 --if-match rev-5 --yes
	if err := run([]string{"ilb", "canary", "--weight", "10", "--if-match", "rev-5", "--yes", "--table"}, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("ilb canary: %v", err)
	}
	reqs := *seen
	if len(reqs) != 1 || reqs[0].path != cliilb.PolicyCanaryPath || reqs[0].ifMatch != `"rev-5"` || !strings.Contains(reqs[0].body, `"canary_weight_pct":10`) {
		t.Fatalf("unexpected canary request: %+v", reqs)
	}

	// 2. guardrails partial update preserves stored enabled=true and max_failover_rate_pct=10
	*seen = nil
	out.Reset()
	if err := run([]string{"ilb", "guardrails", "--max-error-rate-pct", "2.5", "--yes"}, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("ilb guardrails: %v", err)
	}
	reqs = *seen
	if len(reqs) != 2 || reqs[1].path != cliilb.PolicyGuardrailsPath || reqs[1].ifMatch != `"rev-5"` ||
		!strings.Contains(reqs[1].body, `"enabled":true`) || !strings.Contains(reqs[1].body, `"max_error_rate_pct":2.5`) || !strings.Contains(reqs[1].body, `"max_failover_rate_pct":10`) {
		t.Fatalf("unexpected guardrails requests: %+v", reqs)
	}

	// 3. promote --yes with min-observations
	*seen = nil
	out.Reset()
	if err := run([]string{"ilb", "promote", "--yes", "--min-observations", "30"}, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("ilb promote: %v", err)
	}
	reqs = *seen
	if len(reqs) != 2 || reqs[1].method != http.MethodPost || reqs[1].path != cliilb.PolicyPromotePath || reqs[1].ifMatch != `"rev-5"` {
		t.Fatalf("unexpected promote requests: %+v", reqs)
	}

	// 4. rollback interactive confirmation abort and --yes success
	*seen = nil
	errBuf.Reset()
	if err := run([]string{"ilb", "rollback", "--if-match", "rev-5"}, strings.NewReader("n\n"), &out, &errBuf); err == nil || !strings.Contains(err.Error(), "aborted") {
		t.Fatalf("expected rollback abort without --yes, got err=%v", err)
	}
	if len(*seen) != 0 {
		t.Fatalf("aborted rollback should not send POST, got %+v", *seen)
	}
	if err := run([]string{"ilb", "rollback", "--if-match", "rev-5", "--yes"}, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("ilb rollback --yes: %v", err)
	}
	reqs = *seen
	if len(reqs) != 1 || reqs[0].method != http.MethodPost || reqs[0].path != cliilb.PolicyRollbackPath || reqs[0].ifMatch != `"rev-5"` {
		t.Fatalf("unexpected rollback request: %+v", reqs)
	}
}

func TestILBCLIPreconditionFailedAndApplyDryRun(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && r.URL.RawQuery == "dry_run=true" && strings.HasPrefix(r.URL.Path, "/v1/control/policy/ilb/") {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"policy_revision":6}`))
			return
		}
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(http.StatusPreconditionFailed)
		_, _ = w.Write([]byte(`{"title":"Precondition Failed","status":412,"code":"ERR_PRECONDITION_FAILED","detail":"policy revision 6 != 5"}`))
	}))
	defer srv.Close()

	t.Setenv(envControlEndpoint, srv.URL)
	t.Setenv(envAuthToken, "tok-test")

	// Verify 412 Precondition Failed error handling.
	var out, errBuf bytes.Buffer
	err := run([]string{"ilb", "rollback", "--if-match", "rev-5", "--yes"}, strings.NewReader(""), &out, &errBuf)
	if err == nil || !strings.Contains(err.Error(), "412") || !strings.Contains(err.Error(), "chef-cli ilb status") {
		t.Fatalf("expected 412 guidance error, got %v", err)
	}

	// Verify chef-cli apply --dry-run succeeds for all three ILB PUT paths.
	docPath := filepath.Join(t.TempDir(), "doc.json")
	if err := os.WriteFile(docPath, []byte(`{"canary_weight_pct":10}`), 0o600); err != nil {
		t.Fatalf("write doc: %v", err)
	}
	for _, path := range []string{cliilb.PolicyShadowPath, cliilb.PolicyCanaryPath, cliilb.PolicyGuardrailsPath} {
		out.Reset()
		errBuf.Reset()
		if err := run([]string{"apply", "--file", docPath, "--if-match", "rev-5", "--dry-run", path}, strings.NewReader(""), &out, &errBuf); err != nil {
			t.Fatalf("apply --dry-run %s failed: %v", path, err)
		}
		if !strings.Contains(out.String(), `"policy_revision":6`) {
			t.Fatalf("unexpected apply --dry-run output for %s: %s", path, out.String())
		}
	}
}

func TestILBCLIHelpAndFlagValidation(t *testing.T) {
	var out, errBuf bytes.Buffer
	if err := run([]string{"ilb", "--help"}, strings.NewReader(""), &out, &errBuf); err != nil {
		t.Fatalf("ilb --help: %v", err)
	}
	if !strings.Contains(out.String(), "chef-cli ilb status") || strings.Contains(out.String(), `\n`) || strings.Count(out.String(), "\n") < 7 {
		t.Fatalf("unexpected help output: %q", out.String())
	}
	if err := run([]string{"ilb", "status", "--json", "--table"}, strings.NewReader(""), &out, &errBuf); err == nil {
		t.Fatal("expected error when both --json and --table are set")
	}
	if err := run([]string{"ilb", "canary", "--weight", "101"}, strings.NewReader(""), &out, &errBuf); err == nil {
		t.Fatal("expected error for --weight > 100")
	}
	if err := run([]string{"ilb", "shadow"}, strings.NewReader(""), &out, &errBuf); err == nil {
		t.Fatal("expected error for missing --file")
	}
	if err := run([]string{"ilb", "bogus"}, strings.NewReader(""), &out, &errBuf); err == nil {
		t.Fatal("expected error for unknown ilb subcommand")
	}
}
