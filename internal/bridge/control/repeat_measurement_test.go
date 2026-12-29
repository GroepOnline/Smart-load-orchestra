package control

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func invoke(t *testing.T, args []string, _ io.Reader) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	if len(args) == 0 || args[0] != "repeat-shadow-measurement" {
		t.Fatalf("unexpected command %v", args)
	}
	code := CmdControlledRepeatMeasurement(args[1:], &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

const controlledRepeatSourceJobID = "job_01KE5Q8600YP1F1M7WM20HANKA"

func controlledRepeatTestImpact() *domain.JobImpact {
	group := "chefgroep-ci-ephemeral"
	return &domain.JobImpact{
		WorkloadID:        "chefgroep-status:test-build",
		WorkloadVersion:   "1",
		Repo:              "GroepOnline/chefgroep-status",
		HeadSHA:           strings.Repeat("a", 40),
		TreeSHA:           strings.Repeat("b", 40),
		Command:           "npm test",
		LockfileDigest:    "sha256:" + strings.Repeat("c", 64),
		Platform:          "linux/amd64",
		PolicyDigest:      "sha256:" + strings.Repeat("d", 64),
		ScanFreshnessSec:  300,
		ScannedAt:         time.Unix(0, 0).UTC(),
		DependencyClosure: []domain.ImpactDependency{},
		UnknownChanges:    true,
		SourceEvent: &domain.ImpactSourceEvent{
			EventType:                   "push",
			Ref:                         "refs/heads/main",
			WorkflowPath:                ".github/workflows/ci.yml",
			WorkflowJobID:               "test",
			WorkflowBlobSHA:             strings.Repeat("e", 40),
			TriggerEvents:               []string{"push"},
			ExecutionSemantics:          "EXACT_SOURCE_EVENT",
			SelectorState:               "STATIC",
			Selectors:                   []domain.ImpactWorkflowSelector{{Group: &group, Labels: []string{"chefgroep-ci-oci"}}},
			TargetUntrustedEphemeral:    true,
			Capabilities:                &domain.ImpactWorkflowCapabilities{WritePermissions: []string{}, PermissionResolution: "JOB_EXPLICIT", SecretReferences: []string{}},
			FindingCodes:                []string{},
			ClassificationMode:          domain.ImpactWorkflowClassificationMode,
			ClassificationSchemaVersion: domain.ImpactWorkflowClassificationSchemaVersion,
			ClassificationObservedAt:    time.Date(2026, 12, 10, 22, 0, 0, 0, time.UTC),
		},
	}
}

func controlledRepeatTestJob() domain.Job {
	now := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	disk := int64(1 << 30)
	return domain.Job{
		Envelope: domain.Envelope{
			ID: controlledRepeatSourceJobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		},
		TenantID:          "m4-integration",
		PoolID:            "polp_01H8X6R5H6NGQP4WY3D0KZ4S05",
		SourceID:          "src_01H8X6R5H6NGQP4WY3D0KZ4S05",
		ProfileID:         "prf_01H8X6R5H6NGQP4WY3D0KZ4S05",
		Priority:          50,
		TrustTier:         "trusted",
		HandoffMode:       domain.HandoffJITEphemeral,
		EstimatedUnits:    1,
		ResourcesOverride: &domain.Resources{CPUMillis: 100, MemoryBytes: 64 << 20, DiskBytes: &disk},
		IdempotencyKey:    "source-admission",
		State:             domain.JobQueued,
		Impact:            controlledRepeatTestImpact(),
	}
}

func controlledRepeatTestPolicy(mode domain.DispatchMode, dedupe domain.DedupePolicy) domain.PlatformPolicy {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	return domain.PlatformPolicy{
		Envelope:              domain.Envelope{ID: "pol_01ARZ3NDEKTSV4RRFFQ69G5FAV", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		HeartbeatIntervalMs:   5000,
		AcceptTTLMs:           20000,
		RunningLeaseTTLMs:     45000,
		ReaperIntervalMs:      5000,
		FailoverBudgetMs:      15000,
		SelfFenceMarginMs:     5000,
		OfflineLogBufferBytes: 1048576,
		NodeJWTMaxTTLSec:      600,
		RunnerImageMaxAgeDays: 63,
		Limits:                []domain.Limit{},
		ControlEndpoints:      []string{},
		DispatchMode:          mode,
		DedupePolicy:          dedupe,
	}
}

type controlledRepeatServer struct {
	mu             sync.Mutex
	source         domain.Job
	mode           string
	dedupe         string
	postStatus     int
	postBody       string
	mutateResponse func(*domain.Job)
	keys           []string
	queries        []string
	bodies         []ControlJobBody
}

func newControlledRepeatServer(t *testing.T, state *controlledRepeatServer) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && r.URL.Path == "/v1/control/policy" {
			dedupe := domain.DedupePolicy(state.dedupe)
			if dedupe == "" {
				dedupe = domain.DedupeNone
			}
			_ = json.NewEncoder(w).Encode(controlledRepeatTestPolicy(domain.DispatchMode(state.mode), dedupe))
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/v1/control/jobs/"+controlledRepeatSourceJobID {
			_ = json.NewEncoder(w).Encode(state.source)
			return
		}
		if r.Method == http.MethodPost && r.URL.Path == "/v1/control/jobs" {
			var body ControlJobBody
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			state.mu.Lock()
			state.keys = append(state.keys, r.Header.Get("Idempotency-Key"))
			state.queries = append(state.queries, r.URL.RawQuery)
			state.bodies = append(state.bodies, body)
			index := len(state.keys)
			state.mu.Unlock()
			if state.postStatus != 0 {
				w.WriteHeader(state.postStatus)
				_, _ = w.Write([]byte(state.postBody))
				return
			}
			repeated := state.source
			repeated.ID = "job_01KE5Q8600YP1F1M7WM20HANK" + string(rune('B'+index-1))
			repeated.TenantID = body.TenantID
			repeated.PoolID = body.PoolID
			repeated.SourceID = body.SourceID
			repeated.ProfileID = body.ProfileID
			repeated.Priority = body.Priority
			repeated.TrustTier = body.TrustTier
			repeated.HandoffMode = domain.HandoffMode(body.HandoffMode)
			repeated.EstimatedUnits = body.EstimatedUnits
			repeated.ResourcesOverride = body.ResourcesOverride
			repeated.BudgetID = body.BudgetID
			repeated.IdempotencyKey = body.IdempotencyKey
			repeated.Impact = body.Impact
			if state.mutateResponse != nil {
				state.mutateResponse(&repeated)
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(repeated)
			return
		}
		http.NotFound(w, r)
	}))
}

func controlledRepeatArgs(serverURL string) []string {
	return []string{"repeat-shadow-measurement", "--control-url", serverURL, "--job-id", controlledRepeatSourceJobID, "--measurement-id", "cohort-a", "--repeats", "2"}
}

func TestControlledRepeatMeasurementAdmitsExactShadowCopies(t *testing.T) {
	state := &controlledRepeatServer{source: controlledRepeatTestJob(), mode: "shadow"}
	server := newControlledRepeatServer(t, state)
	defer server.Close()

	code, out, errout := invoke(t, controlledRepeatArgs(server.URL), nil)
	if code != 0 {
		t.Fatalf("code=%d stdout=%q stderr=%q", code, out, errout)
	}
	var report controlledRepeatReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if report.CreatedRepeats != 2 || report.ControlDispatch != "shadow" || report.ControlDedupe != "none" || report.ImpactIdentity != state.source.ImpactIdentitySHA256() {
		t.Fatalf("report=%+v", report)
	}
	if len(report.Results) != 2 {
		t.Fatalf("results=%+v", report.Results)
	}
	for i, result := range report.Results {
		wantKey := controlledRepeatKey(controlledRepeatSourceJobID, "cohort-a", i+1)
		if result.IdempotencyKey != wantKey || !result.ImpactIdentityMatch || result.AdmissionReason != "admission_posted" || result.JobID == "" {
			t.Fatalf("result[%d]=%+v want key %q", i, result, wantKey)
		}
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if len(state.keys) != 2 || state.keys[0] != controlledRepeatKey(controlledRepeatSourceJobID, "cohort-a", 1) || state.keys[1] != controlledRepeatKey(controlledRepeatSourceJobID, "cohort-a", 2) {
		t.Fatalf("keys=%q", state.keys)
	}
	for _, query := range state.queries {
		if query != "expected_dispatch_mode=shadow" {
			t.Fatalf("queries=%q", state.queries)
		}
	}
	for _, body := range state.bodies {
		if body.Impact == nil || (domain.Job{SourceID: body.SourceID, TrustTier: body.TrustTier, Impact: body.Impact}).ImpactIdentitySHA256() != state.source.ImpactIdentitySHA256() {
			t.Fatal("repeat admission did not preserve canonical impact identity")
		}
		if !controlledRepeatResourcesMatch(body.ResourcesOverride, state.source.ResourcesOverride) {
			t.Fatal("repeat admission dropped exact resources override")
		}
	}
}

func TestControlledRepeatMeasurementRequiresShadowControlPlane(t *testing.T) {
	state := &controlledRepeatServer{source: controlledRepeatTestJob(), mode: "live"}
	server := newControlledRepeatServer(t, state)
	defer server.Close()

	code, out, _ := invoke(t, controlledRepeatArgs(server.URL), nil)
	if code == 0 {
		t.Fatalf("live control plane accepted: %s", out)
	}
	var report controlledRepeatReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if report.TerminalError != "control_policy_dispatch_mismatch" || len(report.Results) != 0 {
		t.Fatalf("report=%+v", report)
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if len(state.keys) != 0 {
		t.Fatalf("live mode posted repeat keys=%q", state.keys)
	}
}

func TestControlledRepeatMeasurementRequiresNoQueuedImpactDedupe(t *testing.T) {
	state := &controlledRepeatServer{source: controlledRepeatTestJob(), mode: "shadow", dedupe: "drop_if_queued"}
	server := newControlledRepeatServer(t, state)
	defer server.Close()

	code, out, _ := invoke(t, controlledRepeatArgs(server.URL), nil)
	if code == 0 {
		t.Fatalf("dedupe control plane accepted: %s", out)
	}
	var report controlledRepeatReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if report.TerminalError != "control_policy_dedupe_mismatch" || report.ControlDedupe != "drop_if_queued" || len(report.Results) != 0 {
		t.Fatalf("report=%+v", report)
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if len(state.keys) != 0 {
		t.Fatalf("dedupe mismatch posted repeat keys=%q", state.keys)
	}
}

func TestControlledRepeatMeasurementRejectsNonCanonicalSourceJob(t *testing.T) {
	source := controlledRepeatTestJob()
	source.Impact.SourceEvent = nil
	state := &controlledRepeatServer{source: source, mode: "shadow"}
	server := newControlledRepeatServer(t, state)
	defer server.Close()

	code, out, _ := invoke(t, controlledRepeatArgs(server.URL), nil)
	if code == 0 {
		t.Fatalf("noncanonical source accepted: %s", out)
	}
	var report controlledRepeatReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if report.TerminalError != "source_job_not_repeatable" {
		t.Fatalf("report=%+v", report)
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if len(state.keys) != 0 {
		t.Fatalf("invalid source posted repeat keys=%q", state.keys)
	}
}

func TestControlledRepeatMeasurementRejectsChangedImpactResponse(t *testing.T) {
	state := &controlledRepeatServer{
		source: controlledRepeatTestJob(),
		mode:   "shadow",
		mutateResponse: func(job *domain.Job) {
			changed := *job.Impact
			changed.CurrentHeadSHA = strings.Repeat("9", 40)
			changed.ScannedAt = changed.ScannedAt.Add(time.Second)
			job.Impact = &changed
		},
	}
	server := newControlledRepeatServer(t, state)
	defer server.Close()

	code, out, _ := invoke(t, controlledRepeatArgs(server.URL), nil)
	if code == 0 {
		t.Fatalf("changed impact accepted: %s", out)
	}
	var report controlledRepeatReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if report.TerminalError != "canonical_impact_mismatch" || report.CreatedRepeats != 0 || len(report.Results) != 1 || report.Results[0].AdmissionReason != "canonical_impact_mismatch" {
		t.Fatalf("report=%+v", report)
	}
}

func TestParseControlledRepeatOptionsFailClosed(t *testing.T) {
	for _, tt := range []struct {
		name string
		args []string
	}{
		{"missing job", []string{"--control-url", "http://control", "--measurement-id", "m", "--repeats", "1"}},
		{"bad measurement uppercase", []string{"--control-url", "http://control", "--job-id", controlledRepeatSourceJobID, "--measurement-id", "M", "--repeats", "1"}},
		{"bad measurement slash", []string{"--control-url", "http://control", "--job-id", controlledRepeatSourceJobID, "--measurement-id", "a/b", "--repeats", "1"}},
		{"repeat zero", []string{"--control-url", "http://control", "--job-id", controlledRepeatSourceJobID, "--measurement-id", "m", "--repeats", "0"}},
		{"repeat too high", []string{"--control-url", "http://control", "--job-id", controlledRepeatSourceJobID, "--measurement-id", "m", "--repeats", "11"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var stderr bytes.Buffer
			_, code := parseControlledRepeatOptions(tt.args, &stderr)
			if code != 1 {
				t.Fatalf("code=%d stderr=%q", code, stderr.String())
			}
		})
	}
}

func TestControlledRepeatMeasurementAdmissionRejectionIsFailClosed(t *testing.T) {
	state := &controlledRepeatServer{source: controlledRepeatTestJob(), mode: "shadow", postStatus: 422, postBody: `{"code":"ERR_UNPROCESSABLE"}`}
	server := newControlledRepeatServer(t, state)
	defer server.Close()

	code, out, _ := invoke(t, controlledRepeatArgs(server.URL), nil)
	if code == 0 {
		t.Fatalf("rejected repeat accepted: %s", out)
	}
	var report controlledRepeatReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if report.TerminalError != "admission_rejected" || len(report.Results) != 1 || !report.Results[0].Posted || report.Results[0].HTTPStatus != 422 || report.Results[0].AdmissionReason != "admission_rejected" {
		t.Fatalf("report=%+v", report)
	}
}

func TestControlledRepeatMeasurementTruncatedResponseIsFailClosed(t *testing.T) {
	state := &controlledRepeatServer{source: controlledRepeatTestJob(), mode: "shadow", postStatus: 201, postBody: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKB"` + strings.Repeat(" ", MaxResponseBodyBytes)}
	server := newControlledRepeatServer(t, state)
	defer server.Close()

	code, out, _ := invoke(t, controlledRepeatArgs(server.URL), nil)
	if code == 0 {
		t.Fatalf("truncated repeat accepted: %s", out)
	}
	var report controlledRepeatReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if report.TerminalError != "admission_response_unverified" || !report.ResponseTruncated || len(report.Results) != 1 || report.Results[0].AdmissionReason != "admission_response_unverified" {
		t.Fatalf("report=%+v", report)
	}
}
