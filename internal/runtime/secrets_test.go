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
		respond: func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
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
	if _, err := client.IssueAttemptRuntimeSecrets(context.Background(), "att_01", 0, []string{"sec_1"}, "env"); err == nil {
		t.Fatal("expected error for non-positive fenceToken")
	}
	if _, err := client.IssueAttemptRuntimeSecrets(context.Background(), "att_01", 7, nil, "env"); err == nil {
		t.Fatal("expected error for empty secretRefs")
	}

	got, err := client.IssueAttemptRuntimeSecrets(context.Background(), "att_01", 7, []string{"sec_1"}, " file ")
	if err != nil {
		t.Fatalf("IssueAttemptRuntimeSecrets: %v", err)
	}
	if len(got) != 1 || got[0].Name != "API_KEY" || got[0].Value != "s3cr3t" {
		t.Fatalf("unexpected secrets response: %+v", got)
	}
	if len(ts.requests) != 1 || ts.requests[0].Path != "/v1/node/attempts/att_01/credentials" || ts.requests[0].Fence != "7" {
		t.Fatalf("unexpected captured request: %+v", ts.requests)
	}

	ts.respond = func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}
	if _, err := client.IssueAttemptRuntimeSecrets(context.Background(), "att_01", 7, []string{"sec_1"}, "env"); err == nil {
		t.Fatal("expected error on HTTP 403")
	}
}

func TestSecrets_ValidationAndDeliveryHelpers(t *testing.T) {
	t.Parallel()
	if got := resolveSecretDelivery(" FILE ", "env"); got != "file" {
		t.Fatalf("resolveSecretDelivery explicit = %q, want file", got)
	}
	if got := resolveSecretDelivery("", " File "); got != "file" {
		t.Fatalf("resolveSecretDelivery default = %q, want file", got)
	}
	if got := resolveSecretDelivery("", ""); got != "env" {
		t.Fatalf("resolveSecretDelivery fallback = %q, want env", got)
	}

	for _, bad := range []string{"", ".", "..", secretLockFileName, "a/b", `a\b`, "a\x00b"} {
		if err := validateSecretFileName(bad); err == nil {
			t.Fatalf("validateSecretFileName(%q) = nil, want error", bad)
		}
	}
	if err := validateSecretFileName("tls.key"); err != nil {
		t.Fatalf("validateSecretFileName(tls.key): %v", err)
	}

	for _, bad := range []string{"1BAD", "PATH", "CHEF_SECRET_DIR", "CHEF_SECRET_FILE_FOO"} {
		if err := validateSecretEnvName(bad); err == nil {
			t.Fatalf("validateSecretEnvName(%q) = nil, want error", bad)
		}
	}
	if err := validateSecretEnvName("DEPLOY_TOKEN"); err != nil {
		t.Fatalf("validateSecretEnvName(DEPLOY_TOKEN): %v", err)
	}

	if got := sanitizeAttemptDirPrefix("!!!"); got != "att" {
		t.Fatalf("sanitizeAttemptDirPrefix(!!!) = %q, want att", got)
	}
	if got := sanitizeAttemptDirPrefix(strings.Repeat("a", 40)); len(got) != 24 {
		t.Fatalf("sanitizeAttemptDirPrefix len = %d, want 24", len(got))
	}
	if got := collectPreparedSecretValues(nil, ""); len(got) != 0 {
		t.Fatalf("collectPreparedSecretValues empty = %d, want 0", len(got))
	}
	if got := collectPreparedSecretValues(nil, "tok"); len(got) != 1 || string(got[0]) != "tok" {
		t.Fatalf("collectPreparedSecretValues token = %q", got)
	}
}

func TestSecrets_RequestedAndResolveErrors(t *testing.T) {
	t.Parallel()
	makeJob := func(tier string, caps *domain.ImpactWorkflowCapabilities) AttemptJob {
		return AttemptJob{
			JobID:     "job_1",
			TrustTier: tier,
			Impact: domain.JobImpact{
				SourceEvent: &domain.ImpactSourceEvent{Capabilities: caps},
			},
		}
	}
	if _, err := requestedSecretRefs(makeJob("trusted", &domain.ImpactWorkflowCapabilities{SecretsInherit: true})); err == nil {
		t.Fatal("expected error when secrets_inherit is true")
	}
	if _, err := requestedSecretRefs(makeJob("untrusted", &domain.ImpactWorkflowCapabilities{SecretReferences: []string{"s1"}})); err == nil {
		t.Fatal("expected error for untrusted tier")
	}
	if refs, err := requestedSecretRefs(makeJob("trusted", &domain.ImpactWorkflowCapabilities{})); err != nil || len(refs) != 0 {
		t.Fatalf("empty refs = (%v, %v), want (nil, nil)", refs, err)
	}

	jobWithSecret := makeJob("trusted", &domain.ImpactWorkflowCapabilities{SecretReferences: []string{"s1"}})
	att := Attempt{ID: "att_1", FenceToken: 3}

	noSecretPrep := &jobImpactPreparer{plane: &fakeAttemptJobPlane{}}
	if _, err := noSecretPrep.resolveAttemptRuntimeSecrets(context.Background(), att, jobWithSecret); err == nil {
		t.Fatal("expected error when plane lacks AttemptRuntimeSecretPlane")
	}

	errBoom := errors.New("broker failed")
	failPrep := &jobImpactPreparer{plane: &fakeSecretAttemptPlane{err: errBoom}}
	if _, err := failPrep.resolveAttemptRuntimeSecrets(context.Background(), att, jobWithSecret); !errors.Is(err, errBoom) {
		t.Fatalf("resolveAttemptRuntimeSecrets err = %v, want %v", err, errBoom)
	}

	timeoutCtx, cancel := context.WithCancelCause(context.Background())
	cancel(errImpactExecutionTimeout)
	if _, err := failPrep.resolveAttemptRuntimeSecrets(timeoutCtx, att, jobWithSecret); !errors.Is(err, errImpactExecutionTimeout) {
		t.Fatalf("timeout resolveAttemptRuntimeSecrets err = %v, want %v", err, errImpactExecutionTimeout)
	}
}

func TestSecrets_MaterializeAndCleanupEdgeCases(t *testing.T) {
	t.Parallel()
	if got, err := materializeRuntimeSecrets("att_1", t.TempDir(), "env", nil); err != nil || len(got.envAdditions) != 0 {
		t.Fatalf("empty materialize = (%+v, %v)", got, err)
	}
	if _, err := materializeRuntimeSecrets("att_1", t.TempDir(), "env", []RuntimeSecret{{SecretRef: "s1", Name: " "}}); err == nil {
		t.Fatal("expected error for empty secret name")
	}
	if _, err := materializeRuntimeSecrets("att_1", t.TempDir(), "pipe", []RuntimeSecret{{SecretRef: "s1", Name: "TOK", Value: "v"}}); err == nil {
		t.Fatal("expected error for unsupported delivery")
	}
	if _, err := materializeRuntimeSecrets("att_1", t.TempDir(), "env", []RuntimeSecret{{SecretRef: "s1", Name: "PATH", Value: "v"}}); err == nil {
		t.Fatal("expected error for reserved env name")
	}
	if _, err := materializeRuntimeSecrets("att_1", t.TempDir(), "file", []RuntimeSecret{{SecretRef: "s1", Name: "../escape", Value: "v"}}); err == nil {
		t.Fatal("expected error for invalid secret file name")
	}
	if root, err := resolveSecretTmpfsRoot(""); err != nil || root == "" {
		t.Fatalf("resolveSecretTmpfsRoot('') = (%q, %v)", root, err)
	}
	if err := zeroAndRemoveSecretDir(""); err != nil {
		t.Fatalf("zeroAndRemoveSecretDir('') = %v", err)
	}
	if err := zeroFileContents(t.TempDir()); err != nil {
		t.Fatalf("zeroFileContents(dir) = %v, want nil", err)
	}

	var cleaned bool
	cleanupPartialPrepared(func() error { cleaned = true; return nil }, nil, nil)
	if !cleaned {
		t.Fatal("expected cleanupPartialPrepared to invoke secretCleanup")
	}

	var gotCleanupErr error
	errCleanup := errors.New("cleanup boom")
	cleanupPreparedSecrets(PreparedCommand{
		SecretValues:  [][]byte{[]byte("wipe-me")},
		SecretCleanup: func() error { return errCleanup },
	}, func(err error) { gotCleanupErr = err })
	if !errors.Is(gotCleanupErr, errCleanup) {
		t.Fatalf("cleanupPreparedSecrets err = %v, want %v", gotCleanupErr, errCleanup)
	}
}

func TestRuntimeSecretsValidationAndResolutionErrors(t *testing.T) {
	if _, err := requestedSecretRefs(AttemptJob{
		TrustTier: "trusted",
		Impact:    domain.JobImpact{SourceEvent: &domain.ImpactSourceEvent{Capabilities: &domain.ImpactWorkflowCapabilities{SecretsInherit: true}}},
	}); err == nil {
		t.Fatal("expected error for secrets_inherit=true")
	}
	if _, err := requestedSecretRefs(AttemptJob{
		TrustTier: "untrusted",
		Impact:    domain.JobImpact{SourceEvent: &domain.ImpactSourceEvent{Capabilities: &domain.ImpactWorkflowCapabilities{SecretReferences: []string{"sec_1"}}}},
	}); err == nil {
		t.Fatal("expected error for untrusted tier requesting secrets")
	}
	if refs, err := requestedSecretRefs(AttemptJob{
		TrustTier: "trusted",
		Impact:    domain.JobImpact{SourceEvent: &domain.ImpactSourceEvent{Capabilities: &domain.ImpactWorkflowCapabilities{}}},
	}); err != nil || len(refs) != 0 {
		t.Fatalf("expected empty refs, got refs=%v err=%v", refs, err)
	}

	for _, badFile := range []string{"", ".", "..", "a/b", `a\b`, "a\x00b"} {
		if err := validateSecretFileName(badFile); err == nil {
			t.Fatalf("expected validateSecretFileName(%q) error", badFile)
		}
	}
	for _, badEnv := range []string{"", "1BAD", "PATH", "CHEF_SECRET_DIR", "CHEF_SECRET_FILE_DB"} {
		if err := validateSecretEnvName(badEnv); err == nil {
			t.Fatalf("expected validateSecretEnvName(%q) error", badEnv)
		}
	}
	if got := resolveSecretDelivery("", ""); got != "env" {
		t.Fatalf("resolveSecretDelivery default=%q, want env", got)
	}
	if got := resolveSecretDelivery("", " FILE "); got != "file" {
		t.Fatalf("resolveSecretDelivery fallback=%q, want file", got)
	}
	if _, err := materializeRuntimeSecrets("att_1", t.TempDir(), "env", []RuntimeSecret{
		{SecretRef: "sec_1", Name: "   ", Value: "v"},
	}); err == nil {
		t.Fatal("expected error for empty secret name")
	}
	if _, err := materializeRuntimeSecrets("att_1", t.TempDir(), "bogus", []RuntimeSecret{
		{SecretRef: "sec_1", Name: "FOO", Value: "v"},
	}); err == nil {
		t.Fatal("expected error for unsupported secret delivery")
	}
	if root, err := resolveSecretTmpfsRoot(""); err != nil || root == "" {
		t.Fatalf("resolveSecretTmpfsRoot(\"\") root=%q err=%v", root, err)
	}

	prep := &jobImpactPreparer{plane: &fakeCredentialJobPlane{}, secretDelivery: "env"}
	jobWithSecret := AttemptJob{
		TrustTier: "trusted",
		Impact:    domain.JobImpact{SourceEvent: &domain.ImpactSourceEvent{Capabilities: &domain.ImpactWorkflowCapabilities{SecretReferences: []string{"sec_1"}}}},
	}
	if _, err := prep.resolveAttemptRuntimeSecrets(context.Background(), Attempt{ID: "att_1", FenceToken: 1}, jobWithSecret); err == nil {
		t.Fatal("expected error when plane does not implement AttemptRuntimeSecretPlane")
	}
}
