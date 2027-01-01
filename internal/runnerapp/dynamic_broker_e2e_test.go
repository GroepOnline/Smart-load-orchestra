package runnerapp

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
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
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
	"github.com/aws/aws-sdk-go-v2/aws"
)

type staticTestAWSCreds struct{}

func (staticTestAWSCreds) Retrieve(context.Context) (aws.Credentials, error) {
	return aws.Credentials{AccessKeyID: "AKIATEST", SecretAccessKey: "secret"}, nil
}

func initPrivateGitRepo(t *testing.T) (repoRoot, headSHA, treeSHA string) {
	t.Helper()
	root := t.TempDir()
	work := filepath.Join(t.TempDir(), "work")
	bare := filepath.Join(root, "GroepOnline", "private-demo")
	if err := os.MkdirAll(filepath.Dir(bare), 0o700); err != nil {
		t.Fatal(err)
	}
	runGitCmd := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		if dir != "" {
			cmd.Dir = dir
		}
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test",
			"GIT_AUTHOR_EMAIL=test@example.invalid",
			"GIT_COMMITTER_NAME=Test",
			"GIT_COMMITTER_EMAIL=test@example.invalid",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v: %s", args, err, string(out))
		}
		return strings.TrimSpace(string(out))
	}
	runGitCmd("", "init", "--bare", bare)
	runGitCmd("", "init", work)
	if err := os.WriteFile(filepath.Join(work, "hello.txt"), []byte("private-repo-content\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitCmd(work, "add", "hello.txt")
	runGitCmd(work, "commit", "-m", "initial")
	headSHA = runGitCmd(work, "rev-parse", "HEAD")
	treeSHA = runGitCmd(work, "rev-parse", "HEAD^{tree}")
	runGitCmd(work, "push", bare, "HEAD:refs/heads/main")
	return root, headSHA, treeSHA
}

func TestRunnerPrivateRepoDynamicBrokerAndSTSPresignE2E(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	repoRoot, headSHA, treeSHA := initPrivateGitRepo(t)
	gitExecPathOut, err := exec.Command("git", "--exec-path").Output()
	if err != nil {
		t.Fatalf("git --exec-path: %v", err)
	}
	httpBackend := filepath.Join(strings.TrimSpace(string(gitExecPathOut)), "git-http-backend")
	if _, err := os.Stat(httpBackend); err != nil {
		t.Skip("git-http-backend not available")
	}

	const mintedToken = "test_e2e_single_repo_ephemeral_token"
	wantCreds := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + mintedToken))

	// Private TLS git smart-HTTP server requiring the dynamically minted token.
	gitSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		scheme, creds, ok := strings.Cut(r.Header.Get("Authorization"), " ")
		if !ok || !strings.EqualFold(scheme, "basic") || creds != wantCreds {
			w.Header().Set("WWW-Authenticate", `Basic realm="private"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		h := &cgi.Handler{
			Path: httpBackend,
			Env: []string{
				"GIT_PROJECT_ROOT=" + repoRoot,
				"GIT_HTTP_EXPORT_ALL=1",
			},
		}
		h.ServeHTTP(w, r)
	}))
	defer gitSrv.Close()

	caFile := filepath.Join(t.TempDir(), "git-ca.pem")
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: gitSrv.Certificate().Raw})
	if err := os.WriteFile(caFile, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}

	// Mocked GitHub App API for minting & revoking the single-repo token.
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}))
	var mintedCount, revokedCount atomic.Int32
	githubSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/app/installations/88/access_tokens":
			mintedCount.Add(1)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":      mintedToken,
				"expires_at": time.Now().UTC().Add(time.Hour).Format(time.RFC3339),
			})
		case r.Method == http.MethodDelete && r.URL.Path == "/installation/token":
			if r.Header.Get("Authorization") == "Bearer "+mintedToken {
				revokedCount.Add(1)
				w.WriteHeader(http.StatusNoContent)
				return
			}
			w.WriteHeader(http.StatusUnauthorized)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer githubSrv.Close()

	// Mocked STS & S3 endpoints for scoped artifact presigning.
	var storedArtifact []byte
	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("X-Amz-Security-Token") != "sts-e2e-session" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if !strings.HasPrefix(r.URL.Path, "/chef-artifacts/untrusted/tenant-e2e/") {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		switch r.Method {
		case http.MethodPut:
			storedArtifact, _ = io.ReadAll(r.Body)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			_, _ = w.Write(storedArtifact)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer s3Srv.Close()

	stsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/xml")
		_, _ = io.WriteString(w, `<AssumeRoleResponse xmlns="https://sts.local/doc/2011-06-15/">
  <AssumeRoleResult>
    <Credentials>
      <AccessKeyId>ASIAE2E</AccessKeyId>
      <SecretAccessKey>temp-secret</SecretAccessKey>
      <SessionToken>sts-e2e-session</SessionToken>
      <Expiration>`+time.Now().UTC().Add(15*time.Minute).Format(time.RFC3339)+`</Expiration>
    </Credentials>
  </AssumeRoleResult>
</AssumeRoleResponse>`)
	}))
	defer stsSrv.Close()

	secretJSON, _ := json.Marshal(map[string]string{
		"app_id":          "2026",
		"installation_id": "88",
		"private_key_pem": keyPEM,
	})
	resolver, err := auth.NewResolver(auth.ResolverConfig{
		Custom: []auth.Backend{auth.BackendFunc{
			Name: "env",
			Fn: func(_ context.Context, uri string) ([]byte, error) {
				switch uri {
				case "GH_APP_E2E":
					return secretJSON, nil
				case "LEDGER_KEY_E2E":
					return []byte("0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20"), nil
				default:
					return nil, auth.ErrSecretNotFound
				}
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	broker, err := auth.NewGitHubAppBroker(auth.GitHubAppBrokerConfig{
		Resolver:         resolver,
		APIBaseURL:       githubSrv.URL,
		Binding:          "attempt_git",
		Version:          "test",
		Timeout:          time.Second,
		MaxResponseBytes: 4096,
		HandleStore:      auth.NewMemoryTokenHandleStore(),
		HandleKeyRef: auth.SecretRef{
			Provider:        "env",
			ExternalURI:     "LEDGER_KEY_E2E",
			AllowedBindings: []string{"attempt_git"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	presigner, err := storage.NewPresigner(storage.PresignerConfig{
		Endpoint:         s3Srv.URL,
		Bucket:           "chef-artifacts",
		Region:           "eu-west-1",
		STSEndpoint:      stsSrv.URL,
		STSRoleARN:       "arn:aws:iam::123456789012:role/e2e-presigner",
		BaseCredentials:  staticTestAWSCreds{},
		Namespaces:       storage.NamespacePolicy{Trusted: "trusted", Untrusted: "untrusted"},
		PresignTTL:       5 * time.Minute,
		STSTimeout:       time.Second,
		MaxResponseBytes: 16384,
		UsePathStyle:     true,
		Version:          "test",
	})
	if err != nil {
		t.Fatal(err)
	}

	const (
		sysID    = "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		attID    = "att_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		jobID    = "job_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		srcID    = "src_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		prfID    = "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		secID    = "sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		fenceTok = int64(1)
	)
	now := time.Now().UTC()
	var completed atomic.Bool

	// Plane 2 server backed by the real GitHubAppBroker and STS storage.Presigner.
	nodeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/node/" + sysID + "/heartbeat":
			w.WriteHeader(http.StatusAccepted)
		case "/v1/node/" + sysID + "/leases/claim":
			_ = json.NewEncoder(w).Encode(runtime.Attempt{
				ID: attID, JobID: jobID, SystemID: sysID, FenceToken: fenceTok,
				LeaseExpiresAtMs: time.Now().Add(30 * time.Second).UnixMilli(),
				HandoffMode:      "jit_ephemeral", IsolationClass: "process", State: "claimed",
			})
		case "/v1/node/attempts/" + attID + "/job":
			_ = json.NewEncoder(w).Encode(runtime.AttemptJob{
				JobID: jobID, SourceID: srcID, ProfileID: prfID,
				TrustTier: "untrusted", HandoffMode: "jit_ephemeral",
				Impact: domain.JobImpact{
					WorkloadID:        "workload-e2e",
					WorkloadVersion:   "v1",
					Repo:              "GroepOnline/private-demo",
					HeadSHA:           headSHA,
					TreeSHA:           treeSHA,
					Command:           "cat hello.txt",
					LockfileDigest:    "sha256:3333333333333333333333333333333333333333333333333333333333333333",
					Platform:          goruntime.GOOS + "/" + goruntime.GOARCH,
					PolicyDigest:      "sha256:4444444444444444444444444444444444444444444444444444444444444444",
					ScanFreshnessSec:  60,
					ScannedAt:         now,
					DependencyClosure: []domain.ImpactDependency{{Name: "dep", Digest: "sha256:5555555555555555555555555555555555555555555555555555555555555555"}},
					UnknownChanges:    true,
				},
			})
		case "/v1/node/attempts/" + attID + "/credentials":
			minted, err := broker.IssueAttemptToken(r.Context(), auth.AttemptCredentialRequest{
				AttemptID:   attID,
				Repository:  "GroepOnline/private-demo",
				SecretRefID: secID,
				SecretRef:   auth.SecretRef{Provider: "env", ExternalURI: "GH_APP_E2E", AllowedBindings: []string{"attempt_git"}},
				LeaseTTL:    30 * time.Second,
			})
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			_ = json.NewEncoder(w).Encode(runtime.Credentials{
				SecretRef: minted.SecretRef, Token: minted.Token, ExpiresAt: minted.ExpiresAt,
			})
		case "/v1/node/attempts/" + attID + "/artifacts/presign":
			var req runtime.PresignRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			res, err := presigner.Presign(r.Context(), storage.ScopeUntrusted, "tenant-e2e", attID, req.ArtifactPath, req.Method)
			if err != nil {
				w.WriteHeader(http.StatusUnprocessableEntity)
				return
			}
			_ = json.NewEncoder(w).Encode(runtime.Presign{URL: res.URL, ExpiresAt: res.ExpiresAt})
		case "/v1/node/attempts/" + attID + "/lease/renew":
			_ = json.NewEncoder(w).Encode(runtime.Attempt{
				ID: attID, JobID: jobID, SystemID: sysID, FenceToken: fenceTok,
				LeaseExpiresAtMs: time.Now().Add(30 * time.Second).UnixMilli(),
				State:            "running",
			})
		case "/v1/node/attempts/" + attID + "/logs":
			w.WriteHeader(http.StatusAccepted)
		case "/v1/node/attempts/" + attID + "/complete":
			completed.Store(true)
			_ = broker.RevokeAttemptToken(r.Context(), attID)
			_ = json.NewEncoder(w).Encode(runtime.Attempt{
				ID: attID, JobID: jobID, SystemID: sysID, FenceToken: fenceTok, State: "succeeded",
				CreatedAt: now.Format(time.RFC3339), UpdatedAt: now.Format(time.RFC3339),
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer nodeSrv.Close()

	// Verify --git-token-file is retired.
	if code, _, _ := runCLI(t, "--git-token-file", "/tmp/nope"); code != 2 {
		t.Fatalf("--git-token-file should be retired (exit 2), got %d", code)
	}

	// Run chef-runner CLI against the private TLS git repo WITHOUT --git-token-file.
	tokenFile := filepath.Join(t.TempDir(), "node-jwt")
	if err := os.WriteFile(tokenFile, []byte("node-jwt-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	code, out, errOut := runCLI(t,
		"--run-attempt", attID,
		"--derive-job-command",
		"--node-endpoints", nodeSrv.URL,
		"--system-id", sysID,
		"--token-file", tokenFile,
		"--cpu-millis", "100", "--memory-bytes", "67108864", "--disk-bytes", "1073741824", "--available-slots", "1",
		"--heartbeat-interval-ms", "100", "--accept-ttl-ms", "2000", "--running-lease-ttl-ms", runnerGitE2ELeaseMS,
		"--reaper-interval-ms", "100", "--failover-budget-ms", "100", "--self-fence-margin-ms", "20",
		"--output-drain-timeout-ms", "1000", "--offline-log-buffer-bytes", "65536", "--node-max-response-bytes", "65536",
		"--workspace-root", filepath.Join(t.TempDir(), "workspaces"),
		"--git-base-url", gitSrv.URL,
		"--git-ca-file", caFile,
		"--repo-materialize-timeout-ms", runnerGitE2EMaterializeMS,
		"--toolchain-probe-timeout-ms", "1000",
		"--exec-env-allow", "PATH",
	)
	if code != 0 {
		t.Fatalf("chef-runner exit=%d out=%s err=%s", code, out, errOut)
	}
	if !completed.Load() || mintedCount.Load() != 1 || revokedCount.Load() != 1 {
		t.Fatalf("completed=%v minted=%d revoked=%d", completed.Load(), mintedCount.Load(), revokedCount.Load())
	}
	if strings.Contains(out, mintedToken) || strings.Contains(errOut, mintedToken) {
		t.Fatal("chef-runner output leaked minted git token")
	}

	// Verify runner artifact upload/download via STS-scoped presigned URLs.
	client, err := runtime.NewNodeClient(runtime.NodeClientConfig{
		Endpoints: []string{nodeSrv.URL}, SystemID: sysID, Token: "node-jwt-token",
		Version: "test", MaxResponseBytes: 65536, RequestTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.UploadArtifact(context.Background(), attID, fenceTok, "reports/e2e.txt", strings.NewReader("sts-scoped-artifact")); err != nil {
		t.Fatalf("UploadArtifact: %v", err)
	}
	downloaded, err := client.DownloadArtifact(context.Background(), attID, fenceTok, "reports/e2e.txt")
	if err != nil || string(downloaded) != "sts-scoped-artifact" {
		t.Fatalf("DownloadArtifact=%q err=%v", string(downloaded), err)
	}
}
