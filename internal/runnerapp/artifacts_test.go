package runnerapp

import (
	"encoding/json"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
)

func TestArtifactFlagsRejectedOutsideExecutionModes(t *testing.T) {
	stageRoot := t.TempDir()
	cases := []struct {
		name string
		args []string
	}{
		{name: "version with artifact-dir", args: []string{"--version", "--artifact-dir", stageRoot}},
		{name: "check-psi with artifact-max-files", args: []string{"--check-psi", "--artifact-max-files", "5"}},
		{name: "validate-timers with artifact-max-bytes", args: append(validTimerArgs(), "--artifact-max-bytes", "1024")},
		{name: "enroll with artifact-dir", args: []string{"--enroll", "--artifact-dir", stageRoot}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, _, errOut := runCLI(t, tc.args...)
			if code != 2 || !strings.Contains(errOut, "requires --run-attempt, --run-next or --daemon") {
				t.Fatalf("code=%d err=%q, want 2 with execution-mode error", code, errOut)
			}
		})
	}
}

func TestArtifactInputValidation(t *testing.T) {
	validDir := t.TempDir()
	cases := []struct {
		name    string
		in      artifactCLIInput
		wantErr string
	}{
		{name: "empty disabled", in: artifactCLIInput{}},
		{name: "valid dir and limits", in: artifactCLIInput{dir: validDir, maxFiles: 10, maxBytes: 4096}},
		{name: "negative max files", in: artifactCLIInput{dir: validDir, maxFiles: -1}, wantErr: "--artifact-max-files"},
		{name: "negative max bytes", in: artifactCLIInput{dir: validDir, maxBytes: -1}, wantErr: "--artifact-max-bytes"},
		{name: "max files without dir", in: artifactCLIInput{maxFiles: 3}, wantErr: "require --artifact-dir"},
		{name: "max bytes without dir", in: artifactCLIInput{maxBytes: 100}, wantErr: "require --artifact-dir"},
		{name: "relative dir", in: artifactCLIInput{dir: "artifacts"}, wantErr: "absolute path"},
		{name: "control char dir", in: artifactCLIInput{dir: validDir + "\x00bad"}, wantErr: "control character"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateArtifactInputForMode(tc.in, false)
			if tc.wantErr == "" && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("err=%v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestLoadAttemptCLIInputWiresArtifactConfig(t *testing.T) {
	stageRoot := t.TempDir()
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("test-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	fs := flag.NewFlagSet("chef-runner", flag.ContinueOnError)
	timersJSON := `{"heartbeat_interval_ms":100,"accept_ttl_ms":400,"running_lease_ttl_ms":1000,"reaper_interval_ms":200,"failover_budget_ms":200,"self_fence_margin_ms":100,"output_drain_timeout_ms":100,"offline_log_buffer_bytes":1024,"node_max_response_bytes":1024}`
	in, err := loadAttemptCLIInput(fs, strings.NewReader(""),
		"att_1", "http://127.0.0.1:8080", "sys_1", tokenFile, oauthCLIInput{},
		1000, 1024, 1024, 1,
		timersJSON, "",
		0, 0, 0, 0, 0, 0, 0, 0, 0,
		derivationCLIInput{}, artifactCLIInput{dir: stageRoot, maxFiles: 12, maxBytes: 8192}, []string{"/bin/true"})
	if err != nil {
		t.Fatalf("loadAttemptCLIInput: %v", err)
	}
	cfg, err := buildRunnerConfig(nil, in)
	if err != nil {
		t.Fatalf("buildRunnerConfig: %v", err)
	}
	if cfg.Artifacts.Dir != stageRoot || cfg.Artifacts.MaxFiles != 12 || cfg.Artifacts.MaxBytes != 8192 {
		t.Fatalf("Artifacts = %+v, want dir=%q maxFiles=12 maxBytes=8192", cfg.Artifacts, stageRoot)
	}
}

func TestRunAttemptWithArtifactDirUploadsToPresignedURL(t *testing.T) {
	var (
		mu             sync.Mutex
		s3Objects      = map[string][]byte{}
		presignOrder   []string
		logs           []string
		completed      bool
		uploadedBefore bool
	)

	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		mu.Lock()
		if !completed {
			uploadedBefore = true
		}
		s3Objects[strings.TrimPrefix(r.URL.Path, "/")] = body
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer s3Srv.Close()

	expires := time.Now().Add(time.Hour).UTC()
	nodeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/node/sys_art/heartbeat":
			w.WriteHeader(http.StatusAccepted)
		case "/v1/node/sys_art/leases/claim", "/v1/node/attempts/att_cli_art/lease/renew":
			_ = json.NewEncoder(w).Encode(runtime.Attempt{
				ID:               "att_cli_art",
				JobID:            "job_cli_art",
				FenceToken:       11,
				IsolationClass:   "process",
				LeaseExpiresAtMs: expires.UnixMilli(),
			})
		case "/v1/node/attempts/att_cli_art/logs":
			var req struct {
				Messages []string `json:"messages"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			logs = append(logs, req.Messages...)
			mu.Unlock()
			w.WriteHeader(http.StatusAccepted)
		case "/v1/node/attempts/att_cli_art/artifacts/presign":
			var req runtime.PresignRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			mu.Lock()
			presignOrder = append(presignOrder, req.ArtifactPath)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(runtime.Presign{
				URL:       s3Srv.URL + "/" + req.ArtifactPath,
				ExpiresAt: expires,
			})
		case "/v1/node/attempts/att_cli_art/complete":
			mu.Lock()
			completed = true
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(runtime.Attempt{ID: "att_cli_art", FenceToken: 11})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer nodeSrv.Close()

	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("cli-runner-jwt"), 0o600); err != nil {
		t.Fatal(err)
	}
	stageRoot := t.TempDir()
	timersJSON := `{"heartbeat_interval_ms":100,"accept_ttl_ms":400,"running_lease_ttl_ms":2000,"reaper_interval_ms":200,"failover_budget_ms":200,"self_fence_margin_ms":100,"output_drain_timeout_ms":500,"offline_log_buffer_bytes":4096,"node_max_response_bytes":4096}`

	code, out, errOut := runCLI(t,
		"--run-attempt", "att_cli_art",
		"--node-endpoints", nodeSrv.URL,
		"--system-id", "sys_art",
		"--token-file", tokenFile,
		"--cpu-millis", "1000",
		"--memory-bytes", "1048576",
		"--disk-bytes", "1048576",
		"--available-slots", "1",
		"--timers-json", timersJSON,
		"--artifact-dir", stageRoot,
		"--artifact-max-files", "5",
		"--artifact-max-bytes", "1024",
		"sh", "-c", `mkdir -p "$CHEF_ARTIFACT_DIR/out" && printf 'hello-cli-artifact' > "$CHEF_ARTIFACT_DIR/out/result.txt"`,
	)
	if code != 0 {
		t.Fatalf("code=%d out=%q err=%q, want 0", code, out, errOut)
	}

	mu.Lock()
	defer mu.Unlock()
	if !completed {
		t.Fatal("expected /complete to be called")
	}
	if !uploadedBefore {
		t.Fatal("expected artifact PUT before /complete")
	}
	if string(s3Objects["out/result.txt"]) != "hello-cli-artifact" {
		t.Fatalf("s3Objects = %v, want out/result.txt=hello-cli-artifact", s3Objects)
	}
	if len(presignOrder) != 1 || presignOrder[0] != "out/result.txt" {
		t.Fatalf("presignOrder = %v, want [out/result.txt]", presignOrder)
	}
	if !strings.Contains(strings.Join(logs, "\n"), "artifacts: uploaded 1 file(s)") {
		t.Fatalf("expected artifact summary in flushed logs, got %v", logs)
	}
	entries, err := os.ReadDir(stageRoot)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected staging root cleaned up, found %d entries", len(entries))
	}
}
