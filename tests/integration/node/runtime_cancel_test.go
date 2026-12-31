//go:build integration

package node

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	runtimeclient "github.com/GroepOnline/Smart-load-orchestra/internal/runtime"

	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

func cancelRuntimeJob(t *testing.T, base, operator, jobID string) {
	t.Helper()
	for range 5 {
		status, body, headers := harness.Request(t, http.MethodGet, base+"/v1/control/jobs/"+jobID, operator, "", nil)
		if status != http.StatusOK {
			t.Fatalf("load job %q for cancellation status=%d body=%s", jobID, status, body)
		}
		etag := headers.Get("ETag")
		if etag == "" {
			t.Fatalf("job %q cancellation load has no ETag", jobID)
		}
		var payload map[string]any
		if err := json.Unmarshal(body, &payload); err != nil {
			t.Fatal(err)
		}
		payload["state"] = "cancelled"
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		status, putBody, _ := harness.Request(t, http.MethodPut, base+"/v1/control/jobs/"+jobID, operator, string(raw), http.Header{"If-Match": {etag}})
		if status == http.StatusOK {
			return
		}
		if status != http.StatusPreconditionFailed {
			t.Fatalf("cancel job %q status=%d body=%s", jobID, status, putBody)
		}
	}
	t.Fatalf("cancel job %q remained revision-contended", jobID)
}

func waitForRuntimeAttemptState(t *testing.T, base, operator, attemptID string, want domain.AttemptState) map[string]any {
	t.Helper()
	deadline := harness.TestDeadline(5 * time.Second)
	var lastStatus int
	var lastBody []byte
	for {
		status, body, _ := harness.Request(t, http.MethodGet, base+"/v1/telemetry/attempts/"+attemptID, operator, "", nil)
		lastStatus, lastBody = status, body
		if status == http.StatusOK {
			var attempt map[string]any
			if err := json.Unmarshal(body, &attempt); err == nil && attempt["state"] == string(want) {
				return attempt
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("attempt %q did not reach %s; last status=%d body=%s", attemptID, want, lastStatus, lastBody)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func TestM4RunnerCooperativeCancellationEvidence(t *testing.T) {
	runnerBin := harness.BuildRunner(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, systemID, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	budgetID := seedRuntimeBudget(t, valkeyAddr)
	base := harness.StartControlPlanesWithEnv(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control,node,telemetry", map[string]string{
		"CHEF_ACCEPT_TTL_MS":         "5000",
		"CHEF_RUNNING_LEASE_TTL_MS":  "4000",
		"CHEF_REAPER_INTERVAL_MS":    "100",
		"CHEF_HEARTBEAT_INTERVAL_MS": "50",
		"CHEF_FAILOVER_BUDGET_MS":    "100",
		"CHEF_SELF_FENCE_MARGIN_MS":  "20",
	})
	operator := harness.ControlToken(t, key, jwks.URL, "control:read control:write")

	jobPayload := fmt.Sprintf(`{"tenant_id":"m4-integration","pool_id":%q,"source_id":%q,"profile_id":%q,"priority":1,"trust_tier":"trusted","handoff_mode":"jit_ephemeral","estimated_units":1,"idempotency_key":"m4-job-cancel","budget_id":%q}`, poolID, sourceID, profileID, budgetID)
	status, body, _ := harness.Request(t, http.MethodPost, base+"/v1/control/jobs", operator, jobPayload, http.Header{"Idempotency-Key": {"create-m4-cancel-job"}})
	if status != http.StatusCreated {
		t.Fatalf("create job status=%d body=%s", status, body)
	}
	var createdJob struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &createdJob); err != nil || createdJob.ID == "" {
		t.Fatalf("job decode err=%v body=%s", err, body)
	}
	attemptID := ""
	deadline := harness.TestDeadline(5 * time.Second)
	for attemptID == "" {
		status, body, _ = harness.Request(t, http.MethodGet, base+"/v1/telemetry/events", operator, "", nil)
		if status == http.StatusOK {
			var events struct {
				Items []struct {
					Type string         `json:"type"`
					Data map[string]any `json:"data"`
				} `json:"items"`
			}
			if err := json.Unmarshal(body, &events); err == nil {
				for _, ev := range events.Items {
					if ev.Type == "attempt.offered" && ev.Data["job_id"] == createdJob.ID {
						attemptID, _ = ev.Data["attempt_id"].(string)
					}
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("attempt.offered missing for cancellation job; last status=%d body=%s", status, body)
		}
		time.Sleep(25 * time.Millisecond)
	}

	tokenFile := filepath.Join(t.TempDir(), "node-token")
	nodeToken := harness.ScopedToken(t, key, jwks.URL, systemID, "")
	if err := os.WriteFile(tokenFile, []byte(nodeToken), 0o600); err != nil {
		t.Fatal(err)
	}
	runCtx, stopRunner := harness.ContextWithScaledTimeout(t.Context(), 8*time.Second)
	defer stopRunner()
	cmd := exec.CommandContext(runCtx, runnerBin,
		"--run-next", "--node-endpoints", "http://127.0.0.1:1,"+base, "--system-id", systemID, "--token-file", tokenFile,
		"--cpu-millis", "100", "--memory-bytes", "67108864", "--disk-bytes", "1073741824", "--available-slots", "1",
		"--heartbeat-interval-ms", "50", "--accept-ttl-ms", "5000", "--running-lease-ttl-ms", "4000",
		"--reaper-interval-ms", "100", "--failover-budget-ms", "100", "--self-fence-margin-ms", "20", "--output-drain-timeout-ms", "1000", "--offline-log-buffer-bytes", "65536", "--node-max-response-bytes", "65536",
		"/bin/sh", "-c", "printf 'before-cancel\\n'; sleep 30; printf 'after-cancel\\n'",
	)
	var output bytes.Buffer
	cmd.Stdout = &output
	cmd.Stderr = &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()

	waitForRuntimeAttemptState(t, base, operator, attemptID, domain.AttemptRunning)
	cancelRuntimeJob(t, base, operator, createdJob.ID)

	startedWaiting := time.Now()
	err := <-waitCh
	if elapsed := time.Since(startedWaiting); elapsed > 3*time.Second {
		t.Fatalf("runner cancellation took %s after canonical cancellation", elapsed)
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 125 {
		t.Fatalf("runner wait err=%v out=%s, want exit 125", err, output.String())
	}
	if !strings.Contains(output.String(), `"attempt_id":"`+attemptID+`"`) || !strings.Contains(output.String(), `"exit_code":125`) {
		t.Fatalf("runner output does not prove cancelled attempt %q: %s", attemptID, output.String())
	}

	waitForRuntimeAttemptState(t, base, operator, attemptID, domain.AttemptCancelled)
	deadline = harness.TestDeadline(5 * time.Second)
	completionSeen := false
	for !completionSeen {
		status, body, _ = harness.Request(t, http.MethodGet, base+"/v1/telemetry/events", operator, "", nil)
		if status == http.StatusOK {
			var events struct {
				Items []struct {
					Type string         `json:"type"`
					Data map[string]any `json:"data"`
				} `json:"items"`
			}
			if err := json.Unmarshal(body, &events); err == nil {
				for _, ev := range events.Items {
					if ev.Type == "attempt.completed" && ev.Data["attempt_id"] == attemptID {
						if ev.Data["state"] != string(domain.AttemptCancelled) || ev.Data["outcome_class"] != string(domain.OutcomeClassCancelled) || ev.Data["log_complete"] != true {
							t.Fatalf("runner cancellation completion evidence=%v, want cancelled exact complete logs", ev.Data)
						}
						completionSeen = true
					}
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("attempt.completed cancellation evidence missing; last status=%d body=%s", status, body)
		}
		time.Sleep(50 * time.Millisecond)
	}
	deadline = harness.TestDeadline(5 * time.Second)
	for {
		status, body, _ = harness.Request(t, http.MethodGet, base+"/v1/telemetry/attempts/"+attemptID+"/logs", operator, "", nil)
		if status == http.StatusOK && strings.Contains(string(body), "before-cancel") {
			if strings.Contains(string(body), "after-cancel") {
				t.Fatalf("cancelled workload continued after process-group kill: %s", body)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("cancellation logs status=%d body=%s", status, body)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestM4NaturalCompletionAfterCancellationRequestFailsClosed(t *testing.T) {
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, systemID, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	budgetID := seedRuntimeBudget(t, valkeyAddr)
	base := harness.StartControlPlanesWithEnv(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control,node,telemetry", map[string]string{
		"CHEF_ACCEPT_TTL_MS":         "5000",
		"CHEF_RUNNING_LEASE_TTL_MS":  "4000",
		"CHEF_REAPER_INTERVAL_MS":    "100",
		"CHEF_HEARTBEAT_INTERVAL_MS": "50",
		"CHEF_FAILOVER_BUDGET_MS":    "100",
		"CHEF_SELF_FENCE_MARGIN_MS":  "20",
	})
	operator := harness.ControlToken(t, key, jwks.URL, "control:read control:write")
	nodeToken := harness.ScopedToken(t, key, jwks.URL, systemID, "")
	enrollBody := `{"capabilities":["linux"],"resources":{"cpu_millis":100,"memory_bytes":67108864,"disk_bytes":1073741824}}`
	status, body, _ := harness.Request(t, http.MethodPost, base+"/v1/node/enroll", nodeToken, enrollBody, http.Header{"Idempotency-Key": {"m4-cancel-race-enroll"}})
	if status != http.StatusCreated {
		t.Fatalf("enroll status=%d body=%s", status, body)
	}
	jobPayload := fmt.Sprintf(`{"tenant_id":"m4-integration","pool_id":%q,"source_id":%q,"profile_id":%q,"priority":1,"trust_tier":"trusted","handoff_mode":"jit_ephemeral","estimated_units":1,"idempotency_key":"m4-job-cancel-race","budget_id":%q}`, poolID, sourceID, profileID, budgetID)
	status, body, _ = harness.Request(t, http.MethodPost, base+"/v1/control/jobs", operator, jobPayload, http.Header{"Idempotency-Key": {"create-m4-cancel-race-job"}})
	if status != http.StatusCreated {
		t.Fatalf("create job status=%d body=%s", status, body)
	}
	var createdJob struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &createdJob); err != nil || createdJob.ID == "" {
		t.Fatalf("job decode err=%v body=%s", err, body)
	}
	attemptID := ""
	deadline := harness.TestDeadline(5 * time.Second)
	for attemptID == "" {
		status, body, _ = harness.Request(t, http.MethodGet, base+"/v1/telemetry/events", operator, "", nil)
		if status == http.StatusOK {
			var events struct {
				Items []struct {
					Type string         `json:"type"`
					Data map[string]any `json:"data"`
				} `json:"items"`
			}
			if err := json.Unmarshal(body, &events); err == nil {
				for _, ev := range events.Items {
					if ev.Type == "attempt.offered" && ev.Data["job_id"] == createdJob.ID {
						attemptID, _ = ev.Data["attempt_id"].(string)
					}
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("attempt.offered missing for cancellation race job; last status=%d body=%s", status, body)
		}
		time.Sleep(25 * time.Millisecond)
	}
	client, err := runtimeclient.NewNodeClient(runtimeclient.NodeClientConfig{
		Endpoints: []string{base}, SystemID: systemID, Token: nodeToken, Version: "integration",
		MaxResponseBytes: 65536, RequestTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Heartbeat(t.Context(), runtimeclient.Heartbeat{
		Capacity:       runtimeclient.Capacity{CPUMillis: 100, MemoryBytes: 67108864, DiskBytes: 1073741824},
		AvailableSlots: 1,
	}); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	claimed, err := client.ClaimLease(t.Context(), attemptID)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	cancelRuntimeJob(t, base, operator, createdJob.ID)

	completeHeaders := http.Header{"Idempotency-Key": {"m4-cancel-race-natural"}, "X-Fence-Token": {fmt.Sprint(claimed.FenceToken)}}
	status, body, _ = harness.Request(t, http.MethodPost, base+"/v1/node/attempts/"+attemptID+"/complete", nodeToken, `{"exit_code":0,"completion_id":"m4-natural-before-cancel-visibility","outcome_class":"passed"}`, completeHeaders)
	if status != http.StatusConflict {
		t.Fatalf("natural completion after cancellation request status=%d body=%s, want fail-closed conflict", status, body)
	}
	attempt := waitForRuntimeAttemptState(t, base, operator, attemptID, domain.AttemptClaimed)
	if attempt["outcome_class"] != nil || attempt["measured_usage"] != nil {
		t.Fatalf("rejected natural completion fabricated terminal evidence=%v", attempt)
	}

	completeHeaders = http.Header{"Idempotency-Key": {"m4-cancel-race-cancelled"}, "X-Fence-Token": {fmt.Sprint(claimed.FenceToken)}}
	status, body, _ = harness.Request(t, http.MethodPost, base+"/v1/node/attempts/"+attemptID+"/complete", nodeToken, `{"exit_code":125,"completion_id":"m4-cancelled-after-request","outcome_class":"cancelled","measured_usage":0,"log_complete":true}`, completeHeaders)
	if status != http.StatusOK {
		t.Fatalf("cancelled completion after cancellation request status=%d body=%s", status, body)
	}
	waitForRuntimeAttemptState(t, base, operator, attemptID, domain.AttemptCancelled)
}
