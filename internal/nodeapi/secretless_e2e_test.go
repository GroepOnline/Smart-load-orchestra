package nodeapi

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
)

func runGitCmd(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Chef Test",
		"GIT_AUTHOR_EMAIL=chef@example.test",
		"GIT_COMMITTER_NAME=Chef Test",
		"GIT_COMMITTER_EMAIL=chef@example.test",
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL=/dev/null",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func startPrivateGitMirror(t *testing.T, token string) (baseURL, caFile, headSHA, treeSHA string) {
	t.Helper()
	execPathOut, err := exec.Command("git", "--exec-path").Output()
	if err != nil {
		t.Skipf("git --exec-path unavailable: %v", err)
	}
	backend := filepath.Join(strings.TrimSpace(string(execPathOut)), "git-http-backend")
	if info, err := os.Stat(backend); err != nil || info.IsDir() {
		t.Skipf("git-http-backend unavailable: %v", err)
	}

	root := t.TempDir()
	src := filepath.Join(root, "src")
	if err := os.MkdirAll(src, 0o700); err != nil {
		t.Fatal(err)
	}
	runGitCmd(t, src, "init", "--initial-branch=main", "--quiet")
	if err := os.WriteFile(filepath.Join(src, "hello.txt"), []byte("secretless-checkout-ok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitCmd(t, src, "add", "hello.txt")
	runGitCmd(t, src, "commit", "--quiet", "-m", "init")
	headSHA = runGitCmd(t, src, "rev-parse", "HEAD")
	treeSHA = runGitCmd(t, src, "rev-parse", "HEAD^{tree}")

	remotes := filepath.Join(root, "remotes")
	mirror := filepath.Join(remotes, "org", "private-repo")
	if err := os.MkdirAll(filepath.Dir(mirror), 0o700); err != nil {
		t.Fatal(err)
	}
	runGitCmd(t, root, "clone", "--quiet", "--mirror", src, mirror)

	wantBasic := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + token))
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		scheme, encoded, ok := strings.Cut(r.Header.Get("Authorization"), " ")
		if !ok || !strings.EqualFold(scheme, "basic") || encoded != wantBasic {
			w.Header().Set("WWW-Authenticate", `Basic realm="git"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		cgiHandler := &cgi.Handler{
			Path: backend,
			Root: "/",
			Env: []string{
				"GIT_PROJECT_ROOT=" + remotes,
				"GIT_HTTP_EXPORT_ALL=1",
			},
		}
		cgiHandler.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	caFile = filepath.Join(t.TempDir(), "git-ca.pem")
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(caFile, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	return srv.URL, caFile, headSHA, treeSHA
}

// TestSecretlessRunnerPrivateRepoCheckoutAndPresignedArtifactUpload proves end-to-end
// that chef-runner (NodeClient + jobImpactPreparer + ExactRepoMaterializer + AttemptRunner)
// checks out a private HTTPS git repository using Plane 2 attempt credentials without
// --git-token-file and uploads a build artifact via a namespace-isolated presigned URL.
func TestSecretlessRunnerPrivateRepoCheckoutAndPresignedArtifactUpload(t *testing.T) {
	// 1. Start mock S3 server capturing PUT uploads to verify the presigned URL works.
	var (
		s3Mu          sync.Mutex
		uploadedPath  string
		uploadedQuery string
		uploadedBody  []byte
	)
	s3Server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "read body", http.StatusInternalServerError)
			return
		}
		s3Mu.Lock()
		uploadedPath = r.URL.Path
		uploadedQuery = r.URL.RawQuery
		uploadedBody = body
		s3Mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer s3Server.Close()

	// 2. Start private HTTPS git server requiring the ephemeral token.
	gitToken := "ephemeral_private_repo_token_e2e"
	gitBaseURL, gitCAFile, headSHA, treeSHA := startPrivateGitMirror(t, gitToken)

	// 3. Configure Plane 2 service with real auth.Resolver, EntityCredentialIssuer, and CacheStorePresigner.
	env := newNodeTestEnv(t)
	secretRoot := t.TempDir()
	if err := os.WriteFile(filepath.Join(secretRoot, "git-secret"), []byte(gitToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(secretRoot, "s3-secret"), []byte(`{"access_key_id":"AKIAE2E","secret_access_key":"SECRETE2E"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	resolver, err := auth.NewResolver(auth.ResolverConfig{FileRoot: secretRoot, MaxSecretBytes: 65536})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resolver.Close() }()

	credIssuer, err := NewEntityCredentialIssuer(env.entities, resolver, "node", env.clock)
	if err != nil {
		t.Fatal(err)
	}
	presigner, err := NewCacheStorePresigner(CacheStorePresignerConfig{
		Entities:      env.entities,
		Resolver:      resolver,
		SecretBinding: "storage",
		Region:        "us-east-1",
		UsePathStyle:  true,
		Version:       "1.0.0",
		ScanPageLimit: 20,
		Clock:         env.clock,
	})
	if err != nil {
		t.Fatal(err)
	}
	env.svc.deps.CredentialIssuer = credIssuer
	env.svc.deps.ArtifactPresigner = presigner

	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	now := env.clock.Now().UTC()

	gitSecID := env.id(t, domain.KindSecretRef)
	mustCreateEntity(t, env, domain.KindSecretRef, domain.SecretRef{
		Envelope:        domain.Envelope{ID: gitSecID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Provider:        domain.SecretFile,
		ExternalURI:     "git-secret",
		RotationVersion: 1,
		AllowedBindings: []string{"node"},
	})
	s3SecID := env.id(t, domain.KindSecretRef)
	mustCreateEntity(t, env, domain.KindSecretRef, domain.SecretRef{
		Envelope:        domain.Envelope{ID: s3SecID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Provider:        domain.SecretFile,
		ExternalURI:     "s3-secret",
		RotationVersion: 1,
		AllowedBindings: []string{"storage"},
	})
	cacheStoreID := env.id(t, domain.KindCacheStore)
	mustCreateEntity(t, env, domain.KindCacheStore, domain.CacheStore{
		Envelope:        domain.Envelope{ID: cacheStoreID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Endpoint:        s3Server.URL,
		Bucket:          "e2e-artifacts",
		SecretRef:       s3SecID,
		PresignTTLSec:   120,
		PartSizeBytes:   5 * 1024 * 1024,
		NamespacePolicy: domain.NamespacePolicy{Trusted: "trusted", Untrusted: "untrusted"},
	})
	sourceID := env.id(t, domain.KindSource)
	mustCreateEntity(t, env, domain.KindSource, domain.Source{
		Envelope:        domain.Envelope{ID: sourceID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TrustTier:       "trusted",
		SecretRef:       gitSecID,
		CronPriorityCap: 0,
		LabelMapping:    map[string]string{},
	})
	profileID := env.id(t, domain.KindExecutionProfile)
	mustCreateEntity(t, env, domain.KindExecutionProfile, domain.ExecutionProfile{
		Envelope:                domain.Envelope{ID: profileID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		PreferredIsolationOrder: []string{"moby-rootless"},
		SpecsByIsolation:        map[string]map[string]any{"moby-rootless": {}},
		DefaultResources:        domain.Resources{CPUMillis: 1000, MemoryBytes: 1024},
		TimeoutSec:              60,
		CachePolicy:             "read_write",
		AllowedSecretRefs:       []string{gitSecID},
	})
	jobID := env.id(t, domain.KindJob)
	mustCreateEntity(t, env, domain.KindJob, domain.Job{
		Envelope:       domain.Envelope{ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TenantID:       "tenant-e2e",
		PoolID:         poolID,
		SourceID:       sourceID,
		ProfileID:      profileID,
		Priority:       10,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "job-e2e-" + jobID,
		State:          domain.JobRunning,
		Impact: &domain.JobImpact{
			WorkloadID:       "w-e2e",
			WorkloadVersion:  "v1",
			Repo:             "org/private-repo",
			HeadSHA:          headSHA,
			TreeSHA:          treeSHA,
			Command:          "cat hello.txt",
			LockfileDigest:   "sha256:3333333333333333333333333333333333333333333333333333333333333333",
			Platform:         goruntime.GOOS + "/" + goruntime.GOARCH,
			PolicyDigest:     "sha256:4444444444444444444444444444444444444444444444444444444444444444",
			ScanFreshnessSec: 60,
			ScannedAt:        now,
			DependencyClosure: []domain.ImpactDependency{
				{Name: "dep", Digest: "sha256:5555555555555555555555555555555555555555555555555555555555555555"},
			},
			UnknownChanges: true,
		},
	})

	attemptID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)

	nodeServer := httptest.NewServer(testHandler(t, env, sysID))
	defer nodeServer.Close()

	// 4. Build secretless NodeClient + ExactRepoMaterializer (NO GitToken!) + jobImpactPreparer.
	client, err := runtime.NewNodeClient(runtime.NodeClientConfig{
		Endpoints:        []string{nodeServer.URL},
		SystemID:         sysID,
		Token:            "ok",
		Version:          "1.0.0",
		MaxResponseBytes: 1 << 20,
		RequestTimeout:   10 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	materializer, err := runtime.NewExactRepoMaterializer(runtime.ExactRepoMaterializerConfig{
		WorkspaceRoot:      filepath.Join(t.TempDir(), "workspaces"),
		RemoteBase:         gitBaseURL,
		GitCAFile:          gitCAFile,
		MaterializeTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	prepare, err := runtime.NewJobImpactPrepareCommand(client, materializer, []string{"PATH"}, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	// Claim attempt, run prepare (which fetches ephemeral credentials & checks out private repo),
	// and upload an artifact via PresignArtifact.
	att, err := client.ClaimLease(context.Background(), attemptID)
	if err != nil {
		t.Fatalf("ClaimLease: %v", err)
	}
	prepared, err := prepare(context.Background(), att)
	if err != nil {
		t.Fatalf("secretless prepare: %v", err)
	}
	defer func() { _ = prepared.Cleanup() }()

	checkedOut, err := os.ReadFile(filepath.Join(prepared.Dir, "hello.txt"))
	if err != nil {
		t.Fatalf("read checked-out file: %v", err)
	}
	if strings.TrimSpace(string(checkedOut)) != "secretless-checkout-ok" {
		t.Fatalf("unexpected checked-out content: %q", string(checkedOut))
	}

	// Presign and upload artifact to the S3 endpoint.
	presigned, err := client.PresignArtifact(context.Background(), att.ID, att.FenceToken, "build/output.txt", http.MethodPut)
	if err != nil {
		t.Fatalf("PresignArtifact: %v", err)
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPut, presigned.URL, bytes.NewReader(checkedOut))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("PUT presigned artifact: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT presigned artifact status=%d", resp.StatusCode)
	}

	s3Mu.Lock()
	defer s3Mu.Unlock()
	wantS3Path := "/e2e-artifacts/trusted/tenant-e2e/" + jobID + "/" + attemptID + "/build/output.txt"
	if uploadedPath != wantS3Path {
		t.Fatalf("uploaded S3 path = %q, want %q", uploadedPath, wantS3Path)
	}
	if !strings.Contains(uploadedQuery, "X-Amz-Algorithm=AWS4-HMAC-SHA256") || !strings.Contains(uploadedQuery, "X-Amz-Signature=") {
		t.Fatalf("uploaded query missing SigV4 params: %q", uploadedQuery)
	}
	if string(uploadedBody) != string(checkedOut) {
		t.Fatalf("uploaded body = %q, want %q", string(uploadedBody), string(checkedOut))
	}
	// Verify the returned JSON from a direct HTTP call never leaks into Valkey.
	raw, _ := json.Marshal(att)
	if strings.Contains(string(raw), gitToken) {
		t.Fatal("git token leaked into attempt JSON")
	}
}
