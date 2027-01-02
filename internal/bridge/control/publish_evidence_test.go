package control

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

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestEvidenceCursorRoundTripAndMalformedInput(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cursor")
	save := evidenceCursorSaver(path)
	if err := save("{\"version\":1}"); err != nil {
		t.Fatal(err)
	}
	got, err := loadEvidenceCursor(path)
	if err != nil || got != "{\"version\":1}" {
		t.Fatalf("load cursor=%q err=%v", got, err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("cursor mode=%o, want 0600", info.Mode().Perm())
	}
	if err := os.WriteFile(path, []byte("bad\ncursor"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadEvidenceCursor(path); err == nil {
		t.Fatal("malformed cursor accepted")
	}
	if err := save("bad\ncursor"); err == nil {
		t.Fatal("malformed cursor persisted")
	}
}

func writeSecretFile(t *testing.T, value string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte(value+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestPublishEvidenceLeaseTTLMustCoverBoundedControlLatency(t *testing.T) {
	var stderr bytes.Buffer
	_, code := parsePublishEvidenceOptions([]string{
		"--control-url", "http://127.0.0.1",
		"--telemetry-url", "http://127.0.0.1",
		"--github-token-file", "token",
		"--cursor-file", "cursor",
		"--lease-key", "worker:smart-ci-evidence:projection",
		"--lease-holder-id", "projector-1",
		"--lease-ttl", "2s",
		"--lease-renew-interval", "500ms",
	}, &stderr)
	if code != 1 || !strings.Contains(stderr.String(), "--lease-ttl must exceed twice --http-timeout plus --lease-renew-interval") {
		t.Fatalf("code=%d stderr=%q, want bounded-latency lease rejection", code, stderr.String())
	}
}

func TestPublishLocalEvidenceCLIProjectsExactTerminalEvent(t *testing.T) {
	headSHA := "0123456789abcdef0123456789abcdef01234567"
	digest := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	now := time.Date(2026, 12, 11, 2, 3, 4, 0, time.UTC)
	event := domain.Event{
		ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FAV", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		Type: "attempt.completed",
		Data: map[string]any{
			"attempt_id":           "att_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			"job_id":               "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			"system_id":            "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			"state":                "succeeded",
			"outcome_class":        "passed",
			"measured_usage":       int64(7),
			"measured_duration_ms": int64(7123),
			"log_complete":         true,
			"executor_digest":      digest,
		},
	}
	job := domain.Job{
		ID: "job_01ARZ3NDEKTSV4RRFFQ69G5FAV", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		PoolID:    "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		ProfileID: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Impact: &domain.JobImpact{
			WorkloadID:        "verify-unit",
			WorkloadVersion:   "v1",
			Repo:              "GroepOnline/private-repo",
			HeadSHA:           headSHA,
			TreeSHA:           "89abcdef0123456789abcdef0123456789abcdef",
			Command:           "go test ./...",
			LockfileDigest:    "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
			Platform:          "linux/amd64",
			PolicyDigest:      "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
			ScanFreshnessSec:  300,
			ScannedAt:         now,
			DependencyClosure: []domain.ImpactDependency{},
			SourceEvent: &domain.ImpactSourceEvent{
				EventType:                   "pull_request",
				Ref:                         "feature-branch",
				PullNumber:                  7,
				WorkflowPath:                ".github/workflows/verify.yml",
				WorkflowJobID:               "unit",
				WorkflowBlobSHA:             "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
				TriggerEvents:               []string{"pull_request"},
				ExecutionSemantics:          "CANDIDATE_MERGE_EVENT",
				SelectorState:               "STATIC",
				Selectors:                   []domain.ImpactWorkflowSelector{{Labels: []string{"chefgroep-ci-oci"}}},
				Capabilities:                &domain.ImpactWorkflowCapabilities{WritePermissions: []string{}, PermissionResolution: "JOB_EXPLICIT", SecretReferences: []string{}},
				FindingCodes:                []string{},
				ClassificationMode:          domain.ImpactWorkflowClassificationMode,
				ClassificationSchemaVersion: domain.ImpactWorkflowClassificationSchemaVersion,
				ClassificationObservedAt:    now,
			},
		},
	}

	control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/control/exclusive-leases/acquire":
			var request struct {
				Key      string `json:"key"`
				HolderID string `json:"holder_id"`
				TTLMS    int64  `json:"ttl_ms"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Errorf("decode lease acquire: %v", err)
			}
			lease := domain.ExclusiveLease{
				ID: "exl_01ARZ3NDEKTSV4RRFFQ69G5FAV", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
				Key:        request.Key,
				HolderID:   request.HolderID,
				FenceToken: 1,
				ExpiresAt:  now.Add(time.Duration(request.TTLMS) * time.Millisecond),
			}
			w.Header().Set("ETag", `"rev-1"`)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(lease)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/control/exclusive-leases/exl_01ARZ3NDEKTSV4RRFFQ69G5FAV/release":
			if got := r.Header.Get("If-Match"); got != `"rev-1"` {
				t.Errorf("release If-Match=%q", got)
			}
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/jobs/job_01ARZ3NDEKTSV4RRFFQ69G5FAV":
			_ = json.NewEncoder(w).Encode(job)
		default:
			t.Errorf("control request %s %q", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer control.Close()

	telemetry := newMockPublishEvidenceTelemetryServer(t, event)
	defer telemetry.Close()

	var createBody map[string]any
	createdRuns := []map[string]any{}
	github := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/check-runs"):
			_ = json.NewEncoder(w).Encode(map[string]any{"total_count": len(createdRuns), "check_runs": createdRuns})
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/check-runs"):
			if err := json.NewDecoder(r.Body).Decode(&createBody); err != nil {
				t.Errorf("decode create: %v", err)
			}
			createdRuns = append(createdRuns, map[string]any{"id": 123, "name": createBody["name"], "head_sha": createBody["head_sha"], "external_id": createBody["external_id"]})
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 123})
		default:
			t.Errorf("unexpected github request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer github.Close()

	cursorFile := filepath.Join(t.TempDir(), "cursor")
	var stdout, stderr bytes.Buffer
	code := CmdPublishLocalEvidence([]string{
		"--control-url", control.URL,
		"--telemetry-url", telemetry.URL,
		"--github-api-url", github.URL,
		"--github-token-file", writeSecretFile(t, "checks-token"),
		"--cursor-file", cursorFile,
		"--lease-key", "worker:smart-ci-evidence:projection",
		"--lease-holder-id", "test-projector-1",
		"--lease-ttl", "26s",
		"--lease-renew-interval", "5s",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("code=%d stderr=%q stdout=%q", code, stderr.String(), stdout.String())
	}
	var report publishEvidenceReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatalf("decode report: %v", err)
	}
	if report.Scanned != 1 || report.Published != 1 || report.Skipped != 0 || report.LastCursor == "" || report.CheckName != "local/smart-ci" {
		t.Fatalf("report=%#v", report)
	}
	var cursorState struct {
		Version        int    `json:"version"`
		SequenceCursor string `json:"sequence_cursor"`
	}
	if err := json.Unmarshal([]byte(report.LastCursor), &cursorState); err != nil || cursorState.Version != 2 || cursorState.SequenceCursor != "seq:1" {
		t.Fatalf("report cursor=%q state=%+v err=%v", report.LastCursor, cursorState, err)
	}
	if createBody["name"] != "local/smart-ci" || createBody["external_id"] != "smart-local-ci:v1:job_01ARZ3NDEKTSV4RRFFQ69G5FAV:att_01ARZ3NDEKTSV4RRFFQ69G5FAV" || createBody["conclusion"] != "success" {
		t.Fatalf("create body=%#v", createBody)
	}
	output, ok := createBody["output"].(map[string]any)
	if !ok || !strings.Contains(output["text"].(string), digest) || strings.Contains(output["text"].(string), "raw log payload") {
		t.Fatalf("output=%#v", createBody["output"])
	}
	cursor, err := os.ReadFile(cursorFile)
	if err != nil || strings.TrimSpace(string(cursor)) != report.LastCursor {
		t.Fatalf("cursor=%q err=%v report=%q", string(cursor), err, report.LastCursor)
	}
}

func newMockPublishEvidenceTelemetryServer(t *testing.T, event domain.Event) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/telemetry/events":
			if gotOrder := r.URL.Query().Get("order"); gotOrder != "seq" {
				t.Errorf("telemetry order=%q, want seq", gotOrder)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items":           []domain.Event{event},
				"sequence_cursor": "seq:1",
			})
		case "/v1/telemetry/attempts/att_01ARZ3NDEKTSV4RRFFQ69G5FAV":
			_ = json.NewEncoder(w).Encode(domain.Attempt{
				ID:    "att_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				JobID: "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				State: domain.AttemptSucceeded,
			})
		default:
			t.Errorf("telemetry path=%q", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
}
