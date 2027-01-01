package runtime

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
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

func TestNodeClient_IssueAttemptRuntimeSecrets(t *testing.T) {
	t.Parallel()
	ts := &testServer{
		respond: func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if r.URL.Path == "/v1/node/attempts/att_err/credentials" {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"type":"about:blank","title":"forbidden","status":403}`))
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"runtime_secrets":[{"secret_ref":"sec_1","name":"API_KEY","value":"s3cr3t","delivery":"env"}]}`))
		},
	}
	srv := httptest.NewServer(ts.handler(t))
	defer srv.Close()
	client := newTestClient(t, srv)

	if _, err := client.IssueAttemptRuntimeSecrets(context.Background(), "", 1, []string{"sec_1"}, "env"); err == nil {
		t.Fatal("expected error for empty attemptID")
	}
	if _, err := client.IssueAttemptRuntimeSecrets(context.Background(), "att_1", 0, []string{"sec_1"}, "env"); err == nil {
		t.Fatal("expected error for invalid fenceToken")
	}
	if _, err := client.IssueAttemptRuntimeSecrets(context.Background(), "att_1", 1, nil, "env"); err == nil {
		t.Fatal("expected error for empty secretRefs")
	}
	if _, err := client.IssueAttemptRuntimeSecrets(context.Background(), "att_err", 2, []string{"sec_1"}, "file"); err == nil {
		t.Fatal("expected error for 403 response")
	}
	got, err := client.IssueAttemptRuntimeSecrets(context.Background(), "att_ok", 7, []string{"sec_1"}, " env ")
	if err != nil {
		t.Fatalf("IssueAttemptRuntimeSecrets failed: %v", err)
	}
	if len(got) != 1 || got[0].Name != "API_KEY" || got[0].Value != "s3cr3t" {
		t.Fatalf("unexpected runtime secrets: %+v", got)
	}
	req := lastRequest(t, ts)
	if req.Method != http.MethodPost || req.Path != "/v1/node/attempts/att_ok/credentials" || req.Fence != "7" {
		t.Fatalf("unexpected request: %+v", req)
	}
}

func TestRequestedSecretRefsAndResolveErrors(t *testing.T) {
	t.Parallel()
	inheritJob := AttemptJob{
		TrustTier: "trusted",
		Impact: domain.JobImpact{
			SourceEvent: &domain.ImpactSourceEvent{
				Capabilities: &domain.ImpactWorkflowCapabilities{SecretsInherit: true},
			},
		},
	}
	if _, err := requestedSecretRefs(inheritJob); err == nil {
		t.Fatal("expected error for secrets_inherit=true")
	}

	emptyJob := AttemptJob{
		TrustTier: "trusted",
		Impact: domain.JobImpact{
			SourceEvent: &domain.ImpactSourceEvent{
				Capabilities: &domain.ImpactWorkflowCapabilities{},
			},
		},
	}
	if refs, err := requestedSecretRefs(emptyJob); err != nil || len(refs) != 0 {
		t.Fatalf("expected empty refs, got %v err=%v", refs, err)
	}

	untrustedJob := AttemptJob{
		TrustTier: "untrusted",
		Impact: domain.JobImpact{
			SourceEvent: &domain.ImpactSourceEvent{
				Capabilities: &domain.ImpactWorkflowCapabilities{SecretReferences: []string{"sec_1"}},
			},
		},
	}
	if _, err := requestedSecretRefs(untrustedJob); err == nil {
		t.Fatal("expected error for untrusted tier")
	}

	trustedJob := AttemptJob{
		TrustTier: "trusted",
		Impact: domain.JobImpact{
			SourceEvent: &domain.ImpactSourceEvent{
				Capabilities: &domain.ImpactWorkflowCapabilities{SecretReferences: []string{"sec_1"}},
			},
		},
	}
	pNoBroker := &jobImpactPreparer{plane: &fakeAttemptJobPlane{}}
	if _, err := pNoBroker.resolveAttemptRuntimeSecrets(context.Background(), Attempt{ID: "att_1", FenceToken: 1}, trustedJob); err == nil {
		t.Fatal("expected error when plane does not implement AttemptRuntimeSecretPlane")
	}

	pErr := &jobImpactPreparer{plane: &fakeSecretAttemptPlane{err: errors.New("broker down")}}
	if _, err := pErr.resolveAttemptRuntimeSecrets(context.Background(), Attempt{ID: "att_1", FenceToken: 1}, trustedJob); err == nil {
		t.Fatal("expected error when broker returns error")
	}

	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(errImpactExecutionTimeout)
	if _, err := pErr.resolveAttemptRuntimeSecrets(ctx, Attempt{ID: "att_1", FenceToken: 1}, trustedJob); !errors.Is(err, errImpactExecutionTimeout) {
		t.Fatalf("expected errImpactExecutionTimeout, got %v", err)
	}
}

func TestRuntimeSecretValidationAndHelpers(t *testing.T) {
	t.Parallel()
	for _, bad := range []string{"", ".", "..", secretLockFileName, "a/b", "a\\b", "a\x00b"} {
		if err := validateSecretFileName(bad); err == nil {
			t.Fatalf("expected invalid secret file name %q", bad)
		}
	}
	for _, bad := range []string{"", "1BAD", "PATH", "CHEF_SECRET_DIR", "CHEF_SECRET_FILE_FOO"} {
		if err := validateSecretEnvName(bad); err == nil {
			t.Fatalf("expected invalid secret env name %q", bad)
		}
	}
	if got := resolveSecretDelivery("", " FILE "); got != "file" {
		t.Fatalf("expected fallback to default delivery 'file', got %q", got)
	}
	if got := resolveSecretDelivery("", ""); got != "env" {
		t.Fatalf("expected fallback to 'env', got %q", got)
	}
	if got := sanitizeAttemptDirPrefix("!!!"); got != "att" {
		t.Fatalf("expected 'att' fallback, got %q", got)
	}
	if got := sanitizeAttemptDirPrefix(strings.Repeat("a", 40)); len(got) != 24 {
		t.Fatalf("expected 24-char prefix, got %d", len(got))
	}
	if got := collectPreparedSecretValues(nil, "tok"); len(got) != 1 || string(got[0]) != "tok" {
		t.Fatalf("expected gitToken appended, got %v", got)
	}
	var cleaned bool
	cleanupPartialPrepared(func() error { cleaned = true; return nil }, nil, nil)
	if !cleaned {
		t.Fatal("expected cleanupPartialPrepared to invoke secretCleanup")
	}
	var captured error
	cleanupPreparedSecrets(PreparedCommand{
		SecretValues:  [][]byte{[]byte("val")},
		SecretCleanup: func() error { return errors.New("boom") },
	}, func(err error) { captured = err })
	if captured == nil {
		t.Fatal("expected onError to be called")
	}
	cleanupPreparedSecrets(PreparedCommand{}, nil)
}

func TestMaterializeRuntimeSecretsEdgeCases(t *testing.T) {
	t.Parallel()
	if prep, err := materializeRuntimeSecrets("att_0", t.TempDir(), "env", nil); err != nil || prep.secretDir != "" {
		t.Fatalf("expected empty prepared secrets, got %+v err=%v", prep, err)
	}
	if _, err := materializeRuntimeSecrets("att_1", t.TempDir(), "env", []RuntimeSecret{{SecretRef: "s1", Name: "   "}}); err == nil {
		t.Fatal("expected error for empty secret name")
	}
	if _, err := materializeRuntimeSecrets("att_2", t.TempDir(), "bogus", []RuntimeSecret{{SecretRef: "s1", Name: "FOO", Value: "bar"}}); err == nil {
		t.Fatal("expected error for unsupported delivery")
	}
	if _, err := materializeRuntimeSecrets("att_3", t.TempDir(), "env", []RuntimeSecret{{SecretRef: "s1", Name: "PATH", Value: "bar"}}); err == nil {
		t.Fatal("expected error for reserved env name")
	}
	if _, err := materializeRuntimeSecrets("att_4", t.TempDir(), "file", []RuntimeSecret{{SecretRef: "s1", Name: "../escape", Value: "bar"}}); err == nil {
		t.Fatal("expected error for invalid file name")
	}
	// Two file secrets reuse the same attempt directory; duplicate name fails O_EXCL and cleans up.
	if _, err := materializeRuntimeSecrets("att_5", t.TempDir(), "file", []RuntimeSecret{
		{SecretRef: "s1", Name: "dup.txt", Value: "one"},
		{SecretRef: "s2", Name: "dup.txt", Value: "two"},
	}); err == nil {
		t.Fatal("expected error for duplicate secret file name")
	}
	// Configured root that is a regular file fails MkdirAll.
	blocker := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := resolveSecretTmpfsRoot(blocker); err == nil {
		t.Fatal("expected error when tmpfs root is a regular file")
	}
	if root, err := resolveSecretTmpfsRoot(""); err != nil || root == "" {
		t.Fatalf("expected non-empty default tmpfs root, got %q err=%v", root, err)
	}
	// zeroAndRemoveSecretDir handles empty string and subdirectories cleanly.
	if err := zeroAndRemoveSecretDir(""); err != nil {
		t.Fatalf("expected nil for empty dir, got %v", err)
	}
	subDir := filepath.Join(t.TempDir(), "secdir")
	if err := os.MkdirAll(filepath.Join(subDir, "nested"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := zeroAndRemoveSecretDir(subDir); err != nil {
		t.Fatalf("zeroAndRemoveSecretDir failed: %v", err)
	}
}
