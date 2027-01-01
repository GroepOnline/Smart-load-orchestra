package runtime

import (
	"context"
	"encoding/base64"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
)

type fakeSecretAttemptPlane struct {
	fakeAttemptJobPlane
	secrets []RuntimeSecret
	err     error
	called  atomic.Int32
}

func (f *fakeSecretAttemptPlane) IssueAttemptRuntimeSecrets(_ context.Context, _ string, _ int64, _ []string, _ string) ([]RuntimeSecret, error) {
	f.called.Add(1)
	if f.err != nil {
		return nil, f.err
	}
	return f.secrets, nil
}

func TestJobImpactPrepare_DeliversEnvAndTmpfsFileSecretsAndCleansUp(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	tmpfsRoot := filepath.Join(t.TempDir(), "tmpfs")
	secretVal := "super-secret-token/with+chars=42"
	now := time.Unix(1700000000, 0).UTC()

	impact := validPrepareImpact(sha, tree, "echo ok")
	impact.FreshnessRef = "refs/heads/main"
	impact.SourceEvent = &domain.ImpactSourceEvent{
		EventType:                "push",
		Ref:                      "refs/heads/main",
		WorkflowPath:             ".github/workflows/deploy.yml",
		WorkflowJobID:            "deploy",
		WorkflowBlobSHA:          strings.Repeat("f", 40),
		TriggerEvents:            []string{"push"},
		ExecutionSemantics:       "EXACT_SOURCE_EVENT",
		SelectorState:            "STATIC",
		Selectors:                []domain.ImpactWorkflowSelector{{Labels: []string{"chefgroep-ci-oci"}}},
		TargetUntrustedEphemeral: false,
		Capabilities: &domain.ImpactWorkflowCapabilities{
			WritePermissions:     []string{},
			PermissionResolution: "JOB_EXPLICIT",
			SecretReferences:     []string{"sec_env", "sec_file"},
		},
		FindingCodes:                []string{},
		ClassificationMode:          domain.ImpactWorkflowClassificationMode,
		ClassificationSchemaVersion: domain.ImpactWorkflowClassificationSchemaVersion,
		ClassificationObservedAt:    now,
	}
	plane := &fakeSecretAttemptPlane{
		job: AttemptJob{JobID: "job_sec", TrustTier: "trusted", Impact: impact},
		secrets: []RuntimeSecret{
			{SecretRef: "sec_env", Name: "DEPLOY_TOKEN", Value: secretVal, Delivery: "env", ExpiresAt: time.Now().Add(time.Minute)},
			{SecretRef: "sec_file", Name: "tls.key", Value: "file-secret-material", Delivery: "file", ExpiresAt: time.Now().Add(time.Minute)},
		},
	}

	materializer, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      filepath.Join(t.TempDir(), "ws"),
		RemoteBase:         remoteBase,
		MaterializeTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	prepare, err := NewJobImpactPrepareCommandWithOptions(JobImpactPrepareOptions{
		Plane:           plane,
		Materializer:    materializer,
		EnvAllow:        []string{"PATH"},
		ProbeTimeout:    time.Second,
		SecretTmpfsRoot: tmpfsRoot,
	})
	if err != nil {
		t.Fatal(err)
	}

	prepared, err := prepare(context.Background(), Attempt{ID: "att_sec", JobID: "job_sec", FenceToken: 7, IsolationClass: "process"})
	if err != nil {
		t.Fatalf("prepare failed: %v", err)
	}
	if plane.called.Load() != 1 {
		t.Fatalf("expected runtime secrets broker call, got %d", plane.called.Load())
	}

	var secretDir, secretFilePath, envVal string
	for _, kv := range prepared.Env {
		switch {
		case strings.HasPrefix(kv, "CHEF_SECRET_DIR="):
			secretDir = strings.TrimPrefix(kv, "CHEF_SECRET_DIR=")
		case strings.HasPrefix(kv, "CHEF_SECRET_FILE_TLS_KEY="):
			secretFilePath = strings.TrimPrefix(kv, "CHEF_SECRET_FILE_TLS_KEY=")
		case strings.HasPrefix(kv, "DEPLOY_TOKEN="):
			envVal = strings.TrimPrefix(kv, "DEPLOY_TOKEN=")
		}
	}
	if envVal != secretVal {
		t.Fatalf("env secret mismatch: got %q", envVal)
	}
	if secretDir == "" || secretFilePath == "" {
		t.Fatalf("missing tmpfs secret env vars in %v", prepared.Env)
	}
	info, err := os.Stat(secretFilePath)
	if err != nil {
		t.Fatalf("stat secret file: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("expected secret file mode 0600, got %o", info.Mode().Perm())
	}
	raw, err := os.ReadFile(secretFilePath)
	if err != nil || string(raw) != "file-secret-material" {
		t.Fatalf("unexpected secret file content: %q err=%v", string(raw), err)
	}

	if err := prepared.Cleanup(); err != nil {
		t.Fatalf("Cleanup failed: %v", err)
	}
	if _, err := os.Stat(secretDir); !os.IsNotExist(err) {
		t.Fatalf("expected secret tmpfs dir %q to be removed after cleanup", secretDir)
	}
}

func TestAttemptRunner_RedactsRawBase64URLEncodedAndCleansSecretsOnExitAndFence(t *testing.T) {
	secret := "runner-secret-val/abc+123"
	b64 := base64.StdEncoding.EncodeToString([]byte(secret))
	urlEsc := url.QueryEscape(secret)

	tmpfsDir := filepath.Join(t.TempDir(), "tmpfs-run")
	mat, err := materializeRuntimeSecrets("att_run", tmpfsDir, "file", []RuntimeSecret{
		{SecretRef: "sec_1", Name: "api_secret", Value: secret, Delivery: "file"},
	})
	if err != nil {
		t.Fatal(err)
	}

	clk := newFakeTimerClock(time.Time{})
	node := &fakeNodePlane{
		attempt: Attempt{
			ID: "att_run", JobID: "job_run", FenceToken: 1,
			LeaseExpiresAtMs: clk.Now().Add(30 * time.Second).UnixMilli(),
		},
	}
	policy := runnerTestPolicy()
	fence, err := NewSelfFence(policy, clk, func(FenceEvent) {})
	if err != nil {
		t.Fatal(err)
	}
	logbuf, err := NewLogBuffer(policy.OfflineLogBufferBytes)
	if err != nil {
		t.Fatal(err)
	}
	runner, err := NewAttemptRunner(node, RunnerConfig{
		Policy:         policy,
		Clock:          clk,
		Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1 << 20, DiskBytes: 1 << 20},
		AvailableSlots: 1,
		Prepare: func(_ context.Context, _ Attempt) (PreparedCommand, error) {
			cmd := "printf 'raw=%s\\nb64=%s\\nurl=%s\\n' \"$1\" \"$2\" \"$3\""
			return PreparedCommand{
				Argv:          []string{"sh", "-c", cmd, "_", secret, b64, urlEsc},
				Env:           append(os.Environ(), mat.envAdditions...),
				SecretValues:  mat.values,
				SecretCleanup: mat.cleanup,
				Cleanup:       mat.cleanup,
			}, nil
		},
	}, fence, logbuf)
	if err != nil {
		t.Fatal(err)
	}

	code, err := runner.Run(context.Background(), "att_run")
	if err != nil || code != 0 {
		t.Fatalf("Run failed: code=%d err=%v", code, err)
	}
	joined := strings.Join(node.logs, "\n")
	for _, forbidden := range []string{secret, b64, urlEsc} {
		if strings.Contains(joined, forbidden) {
			t.Fatalf("runner logs leaked secret variant %q in %q", forbidden, joined)
		}
	}
	if !strings.Contains(joined, redact.RedactedValue) {
		t.Fatalf("expected %q in runner logs: %q", redact.RedactedValue, joined)
	}
	if _, err := os.Stat(mat.secretDir); !os.IsNotExist(err) {
		t.Fatalf("expected tmpfs secret dir %q removed on exit", mat.secretDir)
	}
}

func TestLogBuffer_StreamingRedactionAcrossChunks(t *testing.T) {
	t.Parallel()
	secret := "chunk-boundary-secret-value-999"
	buf, err := NewLogBuffer(4096)
	if err != nil {
		t.Fatal(err)
	}
	buf.SetRedactor(redact.NewLogRedactor([][]byte{[]byte(secret)}))
	mid := len(secret) / 2
	buf.Append([]byte("start " + secret[:mid]))
	buf.Append([]byte(secret[mid:] + " end"))
	buf.FlushRedactor()

	var sb strings.Builder
	for _, ch := range buf.Drain() {
		sb.Write(ch)
	}
	got := sb.String()
	if strings.Contains(got, secret) {
		t.Fatalf("LogBuffer leaked secret split across Append calls: %q", got)
	}
	if !strings.Contains(got, redact.RedactedValue) {
		t.Fatalf("expected %q in %q", redact.RedactedValue, got)
	}
}

func TestAttemptRunner_SelfFenceWipesTmpfsSecrets(t *testing.T) {
	tmpfsDir := filepath.Join(t.TempDir(), "tmpfs-fence")
	mat, err := materializeRuntimeSecrets("att_fence", tmpfsDir, "file", []RuntimeSecret{
		{SecretRef: "sec_fence", Name: "token", Value: "fence-secret-value", Delivery: "file"},
	})
	if err != nil {
		t.Fatal(err)
	}
	clk := newFakeTimerClock(time.Time{})
	node := &fakeNodePlane{
		attempt: Attempt{
			ID: "att_fence", JobID: "job_fence", FenceToken: 1,
			LeaseExpiresAtMs: clk.Now().Add(120 * time.Millisecond).UnixMilli(),
		},
		disableRenew: true,
	}
	policy := runnerTestPolicy()
	fence, err := NewSelfFence(policy, clk, func(FenceEvent) {})
	if err != nil {
		t.Fatal(err)
	}
	logbuf, err := NewLogBuffer(policy.OfflineLogBufferBytes)
	if err != nil {
		t.Fatal(err)
	}
	prepareDone := newStageBarrier()
	runner, err := NewAttemptRunner(node, RunnerConfig{
		Policy:         policy,
		Clock:          clk,
		Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1 << 20, DiskBytes: 1 << 20},
		AvailableSlots: 1,
		Prepare: func(_ context.Context, _ Attempt) (PreparedCommand, error) {
			prepareDone.Signal()
			return PreparedCommand{
				Argv:          []string{"sh", "-c", "sleep 5"},
				Env:           append(os.Environ(), mat.envAdditions...),
				SecretValues:  mat.values,
				SecretCleanup: mat.cleanup,
				Cleanup:       mat.cleanup,
			}, nil
		},
	}, fence, logbuf)
	if err != nil {
		t.Fatal(err)
	}

	type runRes struct {
		code int
		err  error
	}
	done := make(chan runRes, 1)
	go func() {
		code, runErr := runner.Run(context.Background(), "att_fence")
		done <- runRes{code: code, err: runErr}
	}()

	prepareDone.Wait(t, "prepare done")
	clk.WaitForAfterFuncCount(t, 1, "self-fence armed")
	clk.Advance(200 * time.Millisecond)

	res := <-done
	if res.err != nil || res.code != 125 {
		t.Fatalf("expected self-fence exit 125, got code=%d err=%v", res.code, res.err)
	}
	if _, err := os.Stat(mat.secretDir); !os.IsNotExist(err) {
		t.Fatalf("expected tmpfs secret dir %q removed on SelfFence", mat.secretDir)
	}
}

func TestRuntimeSecretValidationAndDeliveryHelpers(t *testing.T) {
	if got := resolveSecretDelivery(" FILE ", "env"); got != "file" {
		t.Fatalf("resolveSecretDelivery explicit = %q, want file", got)
	}
	if got := resolveSecretDelivery("", " File "); got != "file" {
		t.Fatalf("resolveSecretDelivery default = %q, want file", got)
	}
	if got := resolveSecretDelivery("", ""); got != "env" {
		t.Fatalf("resolveSecretDelivery fallback = %q, want env", got)
	}

	for _, badEnv := range []string{"PATH", "CHEF_SECRET_DIR", "CHEF_SECRET_FILE_FOO", "BAD-NAME"} {
		if err := validateSecretEnvName(badEnv); err == nil {
			t.Fatalf("expected validateSecretEnvName(%q) to fail", badEnv)
		}
	}
	for _, badFile := range []string{"", ".", "..", secretLockFileName, secretLockFileName + ".pending", "a/b", "a\\b"} {
		if err := validateSecretFileName(badFile); err == nil {
			t.Fatalf("expected validateSecretFileName(%q) to fail", badFile)
		}
	}

	if got := sanitizeAttemptDirPrefix("!!!"); got != "att" {
		t.Fatalf("sanitizeAttemptDirPrefix(symbols) = %q, want att", got)
	}
	longID := strings.Repeat("a", 40)
	if got := sanitizeAttemptDirPrefix(longID); len(got) != 24 {
		t.Fatalf("sanitizeAttemptDirPrefix(long) len = %d, want 24", len(got))
	}
}

func TestMaterializeAndCleanupRuntimeSecretsEdgeCases(t *testing.T) {
	empty, err := materializeRuntimeSecrets("att_empty", t.TempDir(), "env", nil)
	if err != nil || len(empty.envAdditions) != 0 || empty.cleanup != nil {
		t.Fatalf("empty materialize = %+v, err=%v", empty, err)
	}

	tmpRoot := filepath.Join(t.TempDir(), "secrets")
	if _, err := materializeRuntimeSecrets("att_bad", tmpRoot, "env", []RuntimeSecret{
		{SecretRef: "sec_1", Name: " ", Value: "v"},
	}); err == nil {
		t.Fatal("expected error for empty secret name")
	}
	if _, err := materializeRuntimeSecrets("att_bad2", tmpRoot, "env", []RuntimeSecret{
		{SecretRef: "sec_file", Name: "ok.pem", Value: "material", Delivery: "file"},
		{SecretRef: "sec_bad", Name: "BAD", Value: "v", Delivery: "unsupported"},
	}); err == nil {
		t.Fatal("expected error for unsupported delivery")
	}
	entries, err := os.ReadDir(tmpRoot)
	if err != nil {
		t.Fatalf("readdir %q: %v", tmpRoot, err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected partial failure to clean up secret dir, remaining=%d", len(entries))
	}

	var gotErr error
	val := []byte("sensitive")
	cleanupPreparedSecrets(PreparedCommand{
		SecretValues:  [][]byte{val},
		SecretCleanup: func() error { return os.ErrPermission },
	}, func(err error) { gotErr = err })
	if gotErr == nil || !strings.Contains(gotErr.Error(), "cleanup attempt secrets") {
		t.Fatalf("expected cleanup error callback, got %v", gotErr)
	}
	for _, b := range val {
		if b != 0 {
			t.Fatalf("expected secret bytes zeroed, got %q", string(val))
		}
	}
}
