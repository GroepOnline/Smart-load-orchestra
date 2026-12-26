package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetryapi"
)

type e2eArtifactEntities struct {
	domain.EntityStore
	items map[string]string
}

func (e *e2eArtifactEntities) Load(_ context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	v, ok := e.items[string(kind)+"/"+id]
	if !ok {
		return nil, 0, os.ErrNotExist
	}
	return json.RawMessage(v), 1, nil
}

type e2eArtifactIndex struct {
	mu    sync.Mutex
	items map[string]map[string]string
}

func (i *e2eArtifactIndex) record(poolID, attemptID, artifactPath, raw string) {
	i.mu.Lock()
	defer i.mu.Unlock()
	key := poolID + "/" + attemptID
	if i.items[key] == nil {
		i.items[key] = map[string]string{}
	}
	i.items[key][artifactPath] = raw
}

func (i *e2eArtifactIndex) AttemptArtifacts(_ context.Context, poolID, attemptID string) (map[string]string, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	out := make(map[string]string, len(i.items[poolID+"/"+attemptID]))
	for k, v := range i.items[poolID+"/"+attemptID] {
		out[k] = v
	}
	return out, nil
}

func (i *e2eArtifactIndex) AttemptArtifact(_ context.Context, poolID, attemptID, artifactPath string) (string, bool, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	v, ok := i.items[poolID+"/"+attemptID][artifactPath]
	return v, ok, nil
}

type e2eNoopLogs struct{ telemetryapi.LogReader }

type e2eNoopLedger struct{ telemetryapi.LedgerReader }

type e2eNoopTickets struct{ telemetryapi.TicketStore }

type e2eNoopIdem struct{ telemetryapi.IdempotencyStore }

type e2eDownloadPresigner struct {
	presigner *storage.Presigner
}

func (p e2eDownloadPresigner) PresignArtifactDownload(ctx context.Context, req telemetryapi.ArtifactDownloadRequest) (telemetryapi.PresignedArtifactDownload, error) {
	scope := storage.ScopeUntrusted
	if req.TrustTier == "trusted" {
		scope = storage.ScopeTrusted
	}
	res, err := p.presigner.Presign(ctx, scope, req.TenantID, req.AttemptID, req.ArtifactPath, http.MethodGet)
	if err != nil {
		return telemetryapi.PresignedArtifactDownload{}, err
	}
	return telemetryapi.PresignedArtifactDownload{URL: res.URL, ExpiresAt: res.ExpiresAt}, nil
}

func TestRunnerArtifactUploadAndTelemetryDownloadE2E(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	repoRoot, headSHA, treeSHA := initPrivateGitRepo(t)

	var s3Mu sync.Mutex
	s3Objects := map[string][]byte{}
	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if r.URL.Query().Get("X-Amz-Security-Token") != "sts-art-session" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		s3Mu.Lock()
		defer s3Mu.Unlock()
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			s3Objects[r.URL.Path] = body
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			data, ok := s3Objects[r.URL.Path]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_, _ = w.Write(data)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer s3Srv.Close()

	stsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/xml")
		_, _ = io.WriteString(w, `<AssumeRoleResponse xmlns="https://sts.local/doc/2011-06-15/">
  <AssumeRoleResult>
    <Credentials>
      <AccessKeyId>ASIAART</AccessKeyId>
      <SecretAccessKey>temp-secret</SecretAccessKey>
      <SessionToken>sts-art-session</SessionToken>
      <Expiration>`+time.Now().UTC().Add(15*time.Minute).Format(time.RFC3339)+`</Expiration>
    </Credentials>
  </AssumeRoleResult>
</AssumeRoleResponse>`)
	}))
	defer stsSrv.Close()

	presigner, err := storage.NewPresigner(storage.PresignerConfig{
		Endpoint:         s3Srv.URL,
		Bucket:           "chef-artifacts",
		Region:           "eu-west-1",
		STSEndpoint:      stsSrv.URL,
		STSRoleARN:       "arn:aws:iam::123456789012:role/art-presigner",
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
		poolID   = "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		sysID    = "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		attID    = "att_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		jobID    = "job_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		srcID    = "src_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		prfID    = "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV"
		tenantID = "tenant-art"
	)
	now := time.Now().UTC()
	artIndex := &e2eArtifactIndex{items: map[string]map[string]string{}}
	var completed bool

	nodeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/node/" + sysID + "/heartbeat":
			w.WriteHeader(http.StatusAccepted)
		case "/v1/node/" + sysID + "/leases/claim":
			_ = json.NewEncoder(w).Encode(runtime.Attempt{
				ID: attID, JobID: jobID, SystemID: sysID, FenceToken: 1,
				LeaseExpiresAtMs: time.Now().Add(30 * time.Second).UnixMilli(),
				HandoffMode:      "jit_ephemeral", IsolationClass: "process", State: "claimed",
			})
		case "/v1/node/attempts/" + attID + "/job":
			_ = json.NewEncoder(w).Encode(runtime.AttemptJob{
				JobID: jobID, SourceID: srcID, ProfileID: prfID,
				TrustTier: "trusted", HandoffMode: "jit_ephemeral",
				Impact: domain.JobImpact{
					WorkloadID:        "workload-art",
					WorkloadVersion:   "v1",
					Repo:              "GroepOnline/private-demo",
					HeadSHA:           headSHA,
					TreeSHA:           treeSHA,
					Command:           `mkdir -p dist && printf 'from-convention' > "$CHEF_ARTIFACT_DIR/summary.txt" && printf 'from-glob' > dist/app.bin && printf 'nope' > dist/skip.tmp`,
					LockfileDigest:    "sha256:" + strings.Repeat("3", 64),
					Platform:          goruntime.GOOS + "/" + goruntime.GOARCH,
					PolicyDigest:      "sha256:" + strings.Repeat("4", 64),
					ScanFreshnessSec:  60,
					ScannedAt:         now,
					DependencyClosure: []domain.ImpactDependency{},
					ArtifactPaths:     []string{"dist/*.bin"},
				},
			})
		case "/v1/node/attempts/" + attID + "/artifacts/presign":
			if completed {
				w.WriteHeader(http.StatusConflict)
				return
			}
			var req runtime.PresignRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			res, err := presigner.Presign(r.Context(), storage.ScopeTrusted, tenantID, attID, req.ArtifactPath, req.Method)
			if err != nil {
				w.WriteHeader(http.StatusUnprocessableEntity)
				return
			}
			if req.Method == http.MethodPut {
				rec, _ := json.Marshal(redisstore.AttemptArtifactRecord{
					ArtifactPath: req.ArtifactPath,
					StorageKey:   res.Key,
					JobID:        jobID,
					TenantID:     tenantID,
					TrustTier:    "trusted",
					RecordedAt:   time.Now().UTC(),
				})
				artIndex.record(poolID, attID, req.ArtifactPath, string(rec))
			}
			_ = json.NewEncoder(w).Encode(runtime.Presign{URL: res.URL, ExpiresAt: res.ExpiresAt})
		case "/v1/node/attempts/" + attID + "/lease/renew":
			_ = json.NewEncoder(w).Encode(runtime.Attempt{
				ID: attID, JobID: jobID, SystemID: sysID, FenceToken: 1,
				LeaseExpiresAtMs: time.Now().Add(30 * time.Second).UnixMilli(),
				State:            "running",
			})
		case "/v1/node/attempts/" + attID + "/logs":
			w.WriteHeader(http.StatusAccepted)
		case "/v1/node/attempts/" + attID + "/complete":
			completed = true
			_ = json.NewEncoder(w).Encode(runtime.Attempt{
				ID: attID, JobID: jobID, SystemID: sysID, FenceToken: 1, State: "succeeded",
				CreatedAt: now.Format(time.RFC3339), UpdatedAt: now.Format(time.RFC3339),
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer nodeSrv.Close()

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
		"--git-base-url", repoRoot,
		"--repo-materialize-timeout-ms", runnerGitE2EMaterializeMS,
		"--toolchain-probe-timeout-ms", "1000",
		"--exec-env-allow", "PATH",
		"--artifact-max-files", "10",
		"--artifact-max-file-bytes", "1048576",
		"--artifact-max-bytes", "4194304",
	)
	if code != 0 {
		t.Fatalf("chef-runner exit=%d out=%s err=%s", code, out, errOut)
	}

	env := domain.Envelope{SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}
	sysRaw, _ := json.Marshal(domain.System{Envelope: domain.Envelope{ID: sysID, SchemaVersion: env.SchemaVersion, Revision: 1, CreatedAt: now, UpdatedAt: now}, PoolID: poolID, Status: domain.SystemOnline})
	jobRaw, _ := json.Marshal(domain.Job{Envelope: domain.Envelope{ID: jobID, SchemaVersion: env.SchemaVersion, Revision: 1, CreatedAt: now, UpdatedAt: now}, TenantID: tenantID, PoolID: poolID, TrustTier: "trusted", State: domain.JobSucceeded})
	attRaw, _ := json.Marshal(domain.Attempt{Envelope: domain.Envelope{ID: attID, SchemaVersion: env.SchemaVersion, Revision: 1, CreatedAt: now, UpdatedAt: now}, JobID: jobID, SystemID: sysID, State: domain.AttemptSucceeded})

	telSvc, err := telemetryapi.NewService(telemetryapi.Config{
		PageLimit: 10, MaxFilteredEventScanBatches: 10, TicketTTL: time.Minute, TicketTenant: tenantID,
		StreamPollInterval: time.Second, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: 4096,
	}, telemetryapi.Dependencies{
		Entities:          &e2eArtifactEntities{items: map[string]string{"system/" + sysID: string(sysRaw), "job/" + jobID: string(jobRaw), "attempt/" + attID: string(attRaw)}},
		Logs:              e2eNoopLogs{},
		Artifacts:         artIndex,
		ArtifactPresigner: e2eDownloadPresigner{presigner: presigner},
		Ledger:            e2eNoopLedger{},
		Tickets:           e2eNoopTickets{},
		Idempotency:       e2eNoopIdem{},
		Clock:             runnerClock{},
	})
	if err != nil {
		t.Fatal(err)
	}

	listed, err := telSvc.ListAttemptArtifacts(context.Background(), attID, nil)
	if err != nil {
		t.Fatalf("ListAttemptArtifacts: %v", err)
	}
	if len(listed.Items) != 2 || listed.Items[0].ArtifactPath != "dist/app.bin" || listed.Items[1].ArtifactPath != "summary.txt" {
		t.Fatalf("unexpected listed artifacts: %+v", listed.Items)
	}

	for path, wantBody := range map[string]string{"dist/app.bin": "from-glob", "summary.txt": "from-convention"} {
		dl, err := telSvc.DownloadAttemptArtifact(context.Background(), attID, path)
		if err != nil {
			t.Fatalf("DownloadAttemptArtifact(%q): %v", path, err)
		}
		resp, err := http.Get(dl.Url) //nolint:gosec // test server URL
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		got, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || string(got) != wantBody {
			t.Fatalf("downloaded %q = (%d, %q), want (200, %q)", path, resp.StatusCode, string(got), wantBody)
		}
	}
}

func TestRunnerCLIRejectsNegativeArtifactLimitFlags(t *testing.T) {
	for _, flagName := range []string{"--artifact-max-files", "--artifact-max-file-bytes", "--artifact-max-bytes"} {
		code, _, errOut := runCLI(t,
			"--run-attempt", "att_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			"--node-endpoints", "http://127.0.0.1:8080",
			"--system-id", "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			"--token-file", "/tmp/tok",
			"--cpu-millis", "100", "--memory-bytes", "67108864", "--disk-bytes", "1073741824", "--available-slots", "1",
			"--heartbeat-interval-ms", "100", "--accept-ttl-ms", "2000", "--running-lease-ttl-ms", "5000",
			"--reaper-interval-ms", "100", "--failover-budget-ms", "100", "--self-fence-margin-ms", "20",
			"--output-drain-timeout-ms", "1000", "--offline-log-buffer-bytes", "65536", "--node-max-response-bytes", "65536",
			flagName, "-1",
			"--", "/bin/true",
		)
		if code != 2 || !strings.Contains(errOut, flagName) {
			t.Fatalf("%s -1: code=%d err=%q, want exit 2 mentioning %s", flagName, code, errOut, flagName)
		}
	}
}
