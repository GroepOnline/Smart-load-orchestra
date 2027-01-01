package runnerapp

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
)

func seedOrphanSecretAndWorkspace(t *testing.T) (wsRoot, orphanWS, secretRoot, orphanSecret string) {
	t.Helper()
	wsRoot = filepath.Join(t.TempDir(), "ws")
	secretRoot = filepath.Join(t.TempDir(), "shm")
	if err := os.MkdirAll(wsRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(secretRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	orphanWS = filepath.Join(wsRoot, "chef-runner-attempt-dead-1")
	if err := os.MkdirAll(orphanWS, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(orphanWS, ".chef-runner-workspace.lock"), []byte("pid=99999\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	orphanSecret = filepath.Join(secretRoot, "chef-secrets-dead-1")
	if err := os.MkdirAll(orphanSecret, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(orphanSecret, ".chef-runner-secrets.lock"), []byte("pid=99999\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(orphanSecret, "token"), []byte("leaked-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	return wsRoot, orphanWS, secretRoot, orphanSecret
}

func TestBuildRunnerConfigReconcilesOrphansBeforeIntake(t *testing.T) {
	wsRoot, orphanWS, secretRoot, orphanSecret := seedOrphanSecretAndWorkspace(t)
	var logBuf bytes.Buffer
	obs, err := observability.NewRuntime(observability.RuntimeConfig{
		Component: "runner",
		Version:   "test",
		LogWriter: &logBuf,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = obs.Shutdown(t.Context()) }()

	in := attemptCLIInput{
		policy: validRunnerTestPolicy(),
		derivation: derivationCLIInput{
			enabled:           true,
			workspaceRoot:     wsRoot,
			gitBaseURL:        "https://example.invalid/repos",
			execEnvAllow:      "PATH",
			repoMaterializeMS: 10000,
			toolchainProbeMS:  1000,
			secretTmpfsRoot:   secretRoot,
		},
		obs: obs,
	}

	if _, err := buildRunnerConfig(nil, in); err != nil {
		t.Fatalf("buildRunnerConfig: %v", err)
	}
	if _, err := os.Stat(orphanWS); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected orphan workspace reaped on startup, stat err=%v", err)
	}
	if _, err := os.Stat(orphanSecret); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected orphan secret dir reaped on startup, stat err=%v", err)
	}
	if !bytes.Contains(logBuf.Bytes(), []byte("startup orphan reconciliation completed")) {
		t.Fatalf("expected structured reconciliation log, got %q", logBuf.String())
	}
}

func TestCLIModeStartupReconcileRunsBeforeAttemptDiscoveryAndClaim(t *testing.T) {
	modes := []struct {
		name string
		flag []string
	}{
		{name: "run-attempt", flag: []string{"--run-attempt", "att_01TEST"}},
		{name: "run-next", flag: []string{"--run-next"}},
		{name: "daemon", flag: []string{"--daemon"}},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			wsRoot, orphanWS, secretRoot, orphanSecret := seedOrphanSecretAndWorkspace(t)
			var orphanExistedAtRequest atomic.Bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if _, err := os.Stat(orphanWS); err == nil {
					orphanExistedAtRequest.Store(true)
				}
				if _, err := os.Stat(orphanSecret); err == nil {
					orphanExistedAtRequest.Store(true)
				}
				w.WriteHeader(http.StatusServiceUnavailable)
				_ = json.NewEncoder(w).Encode(map[string]any{"title": "stop test"})
			}))
			defer srv.Close()

			tokenFile := filepath.Join(t.TempDir(), "token")
			if err := os.WriteFile(tokenFile, []byte("test-token\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			timersRaw, err := json.Marshal(validRunnerTestPolicy())
			if err != nil {
				t.Fatal(err)
			}
			args := append([]string{}, tc.flag...)
			args = append(args,
				"--node-endpoints", srv.URL,
				"--system-id", "sys_reconcile_test",
				"--token-file", tokenFile,
				"--cpu-millis", "1000",
				"--memory-bytes", "1048576",
				"--disk-bytes", "1048576",
				"--available-slots", "1",
				"--timers-json", string(timersRaw),
				"--derive-job-command",
				"--workspace-root", wsRoot,
				"--git-base-url", "https://example.invalid/repos",
				"--exec-env-allow", "PATH",
				"--repo-materialize-timeout-ms", "10000",
				"--toolchain-probe-timeout-ms", "1000",
				"--secret-tmpfs-root", secretRoot,
			)
			// Run with a short timeout for --daemon if it loops; for non-daemon it exits immediately on 503.
			if tc.name == "daemon" {
				// Verify buildDaemon triggers reconciliation before daemon.Run starts.
				in := attemptCLIInput{
					policy:         validRunnerTestPolicy(),
					endpointsRaw:   srv.URL,
					systemID:       "sys_reconcile_test",
					tokenFile:      tokenFile,
					cpuMillis:      1000,
					memoryBytes:    1048576,
					diskBytes:      1048576,
					availableSlots: 1,
					derivation: derivationCLIInput{
						enabled:           true,
						workspaceRoot:     wsRoot,
						gitBaseURL:        "https://example.invalid/repos",
						execEnvAllow:      "PATH",
						repoMaterializeMS: 10000,
						toolchainProbeMS:  1000,
						secretTmpfsRoot:   secretRoot,
					},
				}
				tokens, err := buildRunnerTokenSource(in)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := buildDaemon(in, tokens, &bytes.Buffer{}, &bytes.Buffer{}); err != nil {
					t.Fatalf("buildDaemon: %v", err)
				}
			} else {
				var stdout, stderr bytes.Buffer
				_ = run(args, bytes.NewReader(nil), &stdout, &stderr)
			}

			if orphanExistedAtRequest.Load() {
				t.Fatal("orphan workspace or secret dir still existed when runner contacted control plane")
			}
			if _, err := os.Stat(orphanWS); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("expected orphan workspace reaped, stat err=%v", err)
			}
			if _, err := os.Stat(orphanSecret); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("expected orphan secret dir reaped, stat err=%v", err)
			}
		})
	}
}

func TestJobImpactPrepareFromAttemptCLIPreservesNetworkIsolationAndHiddenPaths(t *testing.T) {
	wsRoot := filepath.Join(t.TempDir(), "ws")
	tokenFile := filepath.Join(t.TempDir(), "runner.token")
	if err := os.WriteFile(tokenFile, []byte("tok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	in := attemptCLIInput{
		tokenFile: tokenFile,
		derivation: derivationCLIInput{
			enabled:                true,
			workspaceRoot:          wsRoot,
			gitBaseURL:             "https://example.invalid/repos",
			execEnvAllow:           "PATH",
			repoMaterializeMS:      10000,
			toolchainProbeMS:       1000,
			sandboxNetworkIsolated: true,
		},
	}
	prepare, sandboxReg, mat, err := jobImpactPrepareFromAttemptCLI(nil, in)
	if err != nil {
		t.Fatalf("jobImpactPrepareFromAttemptCLI: %v", err)
	}
	if prepare == nil || mat == nil {
		t.Fatalf("expected non-nil prepare and materializer, got prepare=%v mat=%v", prepare, mat)
	}
	if sandboxReg != nil {
		t.Fatalf("expected nil sandboxReg when no isolation classes configured, got %v", sandboxReg)
	}
	opts := jobImpactPrepareOptionsFromCLI(nil, mat, sandboxReg, false, nil, in)
	if !opts.NetworkIsolated {
		t.Fatal("expected NetworkIsolated=true in options")
	}
	if len(opts.HiddenHostPaths) == 0 {
		t.Fatal("expected HiddenHostPaths to include runner token file")
	}
}

func validRunnerTestPolicy() runtime.RuntimePolicy {
	return runtime.RuntimePolicy{
		HeartbeatIntervalMs:   int64((5 * time.Second) / time.Millisecond),
		AcceptTTLMs:           int64((30 * time.Second) / time.Millisecond),
		RunningLeaseTTLMs:     int64((60 * time.Second) / time.Millisecond),
		ReaperIntervalMs:      int64((10 * time.Second) / time.Millisecond),
		FailoverBudgetMs:      int64((15 * time.Second) / time.Millisecond),
		SelfFenceMarginMs:     int64((5 * time.Second) / time.Millisecond),
		OutputDrainTimeoutMs:  int64((5 * time.Second) / time.Millisecond),
		OfflineLogBufferBytes: 1024 * 1024,
		NodeMaxResponseBytes:  1024 * 1024,
	}
}
