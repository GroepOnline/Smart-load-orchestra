package serverapp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/snapshot"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

func testSnapshotSigningSecret(seed string) string {
	return "whsec_" + base64.StdEncoding.EncodeToString([]byte(seed))
}

func writeTestSecretFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write secret file: %v", err)
	}
	return path
}

func setValidSnapshotPushEnv(t *testing.T, secretFile string) {
	t.Helper()
	t.Setenv("CHEF_STATUS_PUSH_ENABLED", "true")
	t.Setenv("CHEF_STATUS_PUSH_URL", "https://status.example.invalid")
	t.Setenv("CHEF_STATUS_PUSH_PROJECT", "prod-fleet")
	t.Setenv("CHEF_STATUS_PUSH_SCOPE_KEY", "orchestra-eu")
	t.Setenv("CHEF_STATUS_PUSH_SECRET_FILE", secretFile)
	t.Setenv("CHEF_STATUS_PUSH_INTERVAL_MS", "5000")
	t.Setenv("CHEF_STATUS_PUSH_TIMEOUT_MS", "2000")
}

func TestLoadSnapshotPushConfigDisabledByDefault(t *testing.T) {
	cfg, err := loadSnapshotPushConfigFromEnv()
	if err != nil {
		t.Fatalf("loadSnapshotPushConfigFromEnv() = %v; want nil", err)
	}
	if cfg.Enabled {
		t.Fatalf("expected snapshot push disabled by default, got %+v", cfg)
	}

	emitter, err := newSnapshotEmitterFromConfig(cfg)
	if err != nil {
		t.Fatalf("newSnapshotEmitterFromConfig(disabled) = %v; want nil", err)
	}
	if emitter.Enabled() {
		t.Fatal("expected disabled SnapshotEmitter when config is disabled")
	}

	t.Setenv("CHEF_STATUS_PUSH_ENABLED", "false")
	t.Setenv("CHEF_STATUS_PUSH_URL", "not-a-valid-url")
	cfg, err = loadSnapshotPushConfigFromEnv()
	if err != nil {
		t.Fatalf("explicit disabled config returned error: %v", err)
	}
	if cfg.Enabled {
		t.Fatal("expected Enabled=false when CHEF_STATUS_PUSH_ENABLED=false")
	}
}

func TestLoadSnapshotPushConfigEnabledVariants(t *testing.T) {
	secret1 := testSnapshotSigningSecret("orchestra-secret-1-32bytes-seed!")
	secret2 := testSnapshotSigningSecret("orchestra-secret-2-32bytes-seed!")
	file1 := writeTestSecretFile(t, "s1.key", secret1+"\n")
	file2 := writeTestSecretFile(t, "s2.key", secret2+"\n")

	t.Run("base URL plus project and secret files", func(t *testing.T) {
		setValidSnapshotPushEnv(t, file1)
		t.Setenv("CHEF_STATUS_PUSH_SECRET_FILES", file2)
		t.Setenv("CHEF_STATUS_PUSH_FRESHNESS_SEC", "60")
		t.Setenv("CHEF_STATUS_PUSH_MAX_ITEMS", "150")
		t.Setenv("CHEF_STATUS_PUSH_MAX_ATTEMPTS", "2")
		t.Setenv("CHEF_STATUS_PUSH_RETRY_INITIAL_BACKOFF_MS", "25")
		t.Setenv("CHEF_STATUS_PUSH_RETRY_MAX_BACKOFF_MS", "200")
		t.Setenv("CHEF_STATUS_PUSH_RETRY_MAX_RETRY_AFTER_MS", "500")
		t.Setenv("CHEF_STATUS_PUSH_OWNER_PLANE", "telemetry")

		cfg, err := loadSnapshotPushConfigFromEnv()
		if err != nil {
			t.Fatalf("loadSnapshotPushConfigFromEnv: %v", err)
		}
		if !cfg.Enabled || cfg.OwnerPlane != domain.Telemetry {
			t.Fatalf("unexpected config: %+v", cfg)
		}
		wantEndpoint := "https://status.example.invalid/v1/projects/prod-fleet/provider-snapshots"
		if cfg.Endpoint != wantEndpoint {
			t.Fatalf("Endpoint = %q; want %q", cfg.Endpoint, wantEndpoint)
		}
		if cfg.ScopeKey != "orchestra-eu" || cfg.Interval != 5*time.Second || cfg.Timeout != 2*time.Second {
			t.Fatalf("unexpected config: %+v", cfg)
		}
		if len(cfg.SecretFiles) != 2 || cfg.FreshnessSeconds != 60 || cfg.MaxItems != 150 || cfg.MaxAttempts != 2 {
			t.Fatalf("unexpected secret files / options: %+v", cfg)
		}
		if cfg.RetryPolicy.InitialBackoff != 25*time.Millisecond || cfg.RetryPolicy.MaxBackoff != 200*time.Millisecond || cfg.RetryPolicy.MaxRetryAfter != 500*time.Millisecond {
			t.Fatalf("unexpected retry policy: %+v", cfg.RetryPolicy)
		}
	})

	t.Run("full endpoint URL and env secrets", func(t *testing.T) {
		t.Setenv("CHEF_STATUS_PUSH_ENABLED", "true")
		t.Setenv("CHEF_STATUS_PUSH_URL", "https://status.example.invalid/v1/projects/direct/provider-snapshots")
		t.Setenv("CHEF_STATUS_PUSH_SCOPE_KEY", "orchestra-us")
		t.Setenv("CHEF_STATUS_PUSH_SECRET", secret1)
		t.Setenv("CHEF_STATUS_PUSH_SECRETS", secret2)
		t.Setenv("CHEF_STATUS_PUSH_INTERVAL_MS", "3000")
		t.Setenv("CHEF_STATUS_PUSH_TIMEOUT_MS", "1500")

		cfg, err := loadSnapshotPushConfigFromEnv()
		if err != nil {
			t.Fatalf("loadSnapshotPushConfigFromEnv: %v", err)
		}
		if cfg.Endpoint != "https://status.example.invalid/v1/projects/direct/provider-snapshots" {
			t.Fatalf("Endpoint = %q", cfg.Endpoint)
		}
		if len(cfg.Secrets) != 2 {
			t.Fatalf("Secrets len = %d; want 2", len(cfg.Secrets))
		}
	})
}

func TestLoadSnapshotPushConfigValidationFailures(t *testing.T) {
	secret := testSnapshotSigningSecret("orchestra-validation-secret-32b!")
	validFile := writeTestSecretFile(t, "valid.key", secret+"\n")
	emptyFile := writeTestSecretFile(t, "empty.key", "   \n")
	multilineFile := writeTestSecretFile(t, "multi.key", secret+"\nextra\n")

	cases := []struct {
		name  string
		setup func(t *testing.T)
		want  string
	}{
		{
			name:  "invalid enabled bool",
			setup: func(t *testing.T) { t.Setenv("CHEF_STATUS_PUSH_ENABLED", "not-a-bool") },
			want:  "CHEF_STATUS_PUSH_ENABLED",
		},
		{
			name: "missing URL",
			setup: func(t *testing.T) {
				setValidSnapshotPushEnv(t, validFile)
				t.Setenv("CHEF_STATUS_PUSH_URL", "")
			},
			want: "CHEF_STATUS_PUSH_URL",
		},
		{
			name: "insecure http without loopback flag",
			setup: func(t *testing.T) {
				setValidSnapshotPushEnv(t, validFile)
				t.Setenv("CHEF_STATUS_PUSH_URL", "http://127.0.0.1:8080")
			},
			want: "invalid snapshot push endpoint",
		},
		{
			name: "invalid project traversal",
			setup: func(t *testing.T) {
				setValidSnapshotPushEnv(t, validFile)
				t.Setenv("CHEF_STATUS_PUSH_PROJECT", "../escape")
			},
			want: "CHEF_STATUS_PUSH_PROJECT",
		},
		{
			name: "missing scope key",
			setup: func(t *testing.T) {
				setValidSnapshotPushEnv(t, validFile)
				t.Setenv("CHEF_STATUS_PUSH_SCOPE_KEY", "")
			},
			want: "CHEF_STATUS_PUSH_SCOPE_KEY",
		},
		{
			name: "missing secrets",
			setup: func(t *testing.T) {
				setValidSnapshotPushEnv(t, validFile)
				t.Setenv("CHEF_STATUS_PUSH_SECRET_FILE", "")
			},
			want: "snapshot push requires",
		},
		{
			name:  "empty secret file",
			setup: func(t *testing.T) { setValidSnapshotPushEnv(t, emptyFile) },
			want:  "non-empty single-line secret",
		},
		{
			name:  "multiline secret file",
			setup: func(t *testing.T) { setValidSnapshotPushEnv(t, multilineFile) },
			want:  "non-empty single-line secret",
		},
		{
			name:  "path traversal secret file",
			setup: func(t *testing.T) { setValidSnapshotPushEnv(t, "../secret.key") },
			want:  "path traversal",
		},
		{
			name: "blank env secret",
			setup: func(t *testing.T) {
				setValidSnapshotPushEnv(t, validFile)
				t.Setenv("CHEF_STATUS_PUSH_SECRET", "   ")
			},
			want: "CHEF_STATUS_PUSH_SECRET",
		},
		{
			name: "missing interval",
			setup: func(t *testing.T) {
				setValidSnapshotPushEnv(t, validFile)
				t.Setenv("CHEF_STATUS_PUSH_INTERVAL_MS", "")
			},
			want: "CHEF_STATUS_PUSH_INTERVAL_MS",
		},
		{
			name: "missing timeout",
			setup: func(t *testing.T) {
				setValidSnapshotPushEnv(t, validFile)
				t.Setenv("CHEF_STATUS_PUSH_TIMEOUT_MS", "")
			},
			want: "CHEF_STATUS_PUSH_TIMEOUT_MS",
		},
		{
			name: "negative freshness",
			setup: func(t *testing.T) {
				setValidSnapshotPushEnv(t, validFile)
				t.Setenv("CHEF_STATUS_PUSH_FRESHNESS_SEC", "-5")
			},
			want: "CHEF_STATUS_PUSH_FRESHNESS_SEC",
		},
		{
			name: "negative max attempts",
			setup: func(t *testing.T) {
				setValidSnapshotPushEnv(t, validFile)
				t.Setenv("CHEF_STATUS_PUSH_MAX_ATTEMPTS", "-1")
			},
			want: "CHEF_STATUS_PUSH_MAX_ATTEMPTS",
		},
		{
			name: "invalid owner plane",
			setup: func(t *testing.T) {
				setValidSnapshotPushEnv(t, validFile)
				t.Setenv("CHEF_STATUS_PUSH_OWNER_PLANE", "invalid-plane")
			},
			want: "CHEF_STATUS_PUSH_OWNER_PLANE",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.setup(t)
			_, err := loadSnapshotPushConfigFromEnv()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("loadSnapshotPushConfigFromEnv() err = %v; want substring %q", err, tc.want)
			}
		})
	}
}

type stubSnapshotEntityReader struct {
	pages map[domain.EntityKind][]json.RawMessage
}

func (s *stubSnapshotEntityReader) Scan(_ context.Context, kind domain.EntityKind, cursor string, _ int) ([]json.RawMessage, string, error) {
	if cursor != "" {
		return nil, "", nil
	}
	return s.pages[kind], "", nil
}

func mustMarshalRaw(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestServePeriodicSnapshotPushAndGracefulShutdown(t *testing.T) {
	secret := testSnapshotSigningSecret("orchestra-serve-periodic-32bytes")
	secretFile := writeTestSecretFile(t, "push.key", secret+"\n")
	verifier, err := webhook.NewSigner([]string{secret})
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}

	var (
		mu       sync.Mutex
		received []webhook.SnapshotEnvelope
		lastSeq  int64
	)
	deliveredTwo := make(chan struct{})
	var deliveredOnce sync.Once
	var closed atomic.Bool
	var postShutdownRequests atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if closed.Load() {
			postShutdownRequests.Add(1)
		}
		body, readErr := io.ReadAll(r.Body)
		if readErr != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if verifyErr := verifier.Verify(body, r.Header, time.Now().UTC()); verifyErr != nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var env webhook.SnapshotEnvelope
		if unmarshalErr := json.Unmarshal(body, &env); unmarshalErr != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		if env.SequenceID <= lastSeq {
			mu.Unlock()
			w.WriteHeader(http.StatusConflict)
			return
		}
		lastSeq = env.SequenceID
		received = append(received, env)
		count := len(received)
		mu.Unlock()
		if count >= 2 {
			deliveredOnce.Do(func() { close(deliveredTwo) })
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	reader := &stubSnapshotEntityReader{
		pages: map[domain.EntityKind][]json.RawMessage{
			domain.KindSystem: {mustMarshalRaw(t, domain.System{ID: "sys_01", Status: domain.SystemOnline})},
			domain.KindPool:   {mustMarshalRaw(t, domain.Pool{ID: "pool_01"})},
			domain.KindJob:    {mustMarshalRaw(t, domain.Job{ID: "job_01", State: domain.JobQueued})},
		},
	}
	collector := snapshot.NewCollector(snapshot.CollectorConfig{
		Entities:  reader,
		Clock:     systemClock{},
		MaxItems:  100,
		PageLimit: 100,
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, ln, serverConfig{
			planes:   []string{"control"},
			level:    slog.LevelError,
			shutdown: time.Second,
			contract: validTestContract(),
			snapshotPush: snapshotPushConfig{
				Enabled:               true,
				Endpoint:              srv.URL + "/v1/projects/status/provider-snapshots",
				ScopeKey:              "orchestra-eu",
				SecretFiles:           []string{secretFile},
				Interval:              10 * time.Millisecond,
				Timeout:               time.Second,
				FreshnessSeconds:      60,
				AllowInsecureLoopback: true,
			},
			handlers: planeHandlers{
				snapshotCollector: collector.Collect,
			},
		})
	}()

	select {
	case <-deliveredTwo:
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("timed out waiting for periodic snapshot pushes")
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serve() = %v; want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("serve did not shut down cleanly after context cancellation")
	}
	closed.Store(true)
	time.Sleep(30 * time.Millisecond)

	if got := postShutdownRequests.Load(); got != 0 {
		t.Fatalf("received %d snapshot pushes after serve returned", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(received) < 2 {
		t.Fatalf("received %d snapshots; want >= 2", len(received))
	}
	if received[0].Provider != "orchestra" || received[0].ScopeKey != "orchestra-eu" {
		t.Fatalf("unexpected envelope metadata: %+v", received[0])
	}
	if received[1].SequenceID <= received[0].SequenceID {
		t.Fatalf("expected monotonic sequence IDs: first=%d second=%d", received[0].SequenceID, received[1].SequenceID)
	}
}
