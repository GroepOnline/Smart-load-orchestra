//go:build linux

package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/moby/moby/api/types/image"
	"github.com/moby/moby/api/types/mount"
)

func TestMobyRootlessDriverPrepareMountsSecretDirReadOnly(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	now := time.Now().UTC()
	builtAt := now.Add(-1 * time.Hour)

	const (
		digest   = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
		imageRef = "ghcr.io/groeponline/runner@" + digest
		issuer   = "https://token.actions.githubusercontent.example"
		repo     = "GroepOnline/Smart-load-orchestra"
		workflow = "GroepOnline/Smart-load-orchestra/.github/workflows/build.yml"
	)

	ca := newMobyTestSigstoreCA(t, builtAt)
	attDir := t.TempDir()
	bundle := ca.signBundle(t, digest, issuer, repo, workflow, builtAt)
	bundlePath := filepath.Join(attDir, strings.TrimPrefix(digest, "sha256:")+".sigstore.json")
	if err := os.WriteFile(bundlePath, bundle, 0o600); err != nil {
		t.Fatalf("write bundle: %v", err)
	}

	fake := newHealthyRootlessFakeMoby()
	fake.images[imageRef] = image.InspectResponse{
		ID:          digest,
		Created:     builtAt.Format(time.RFC3339),
		RepoDigests: []string{imageRef},
	}

	drv, err := NewMobyRootlessDriver(MobyRootlessConfig{
		Host:                   "/run/user/1000/docker.sock",
		TrustedMaterial:        ca.trusted,
		AttestationDir:         attDir,
		ExpectedIssuer:         issuer,
		ExpectedRepo:           repo,
		ExpectedSignerWorkflow: workflow,
		HiddenHostPaths:        []string{"/etc/chef-runner/node.jwt"},
		ReadOnlyBindPaths:      []string{"/opt/toolchains/go"},
		Clock:                  mobyTestClock{now: now},
		api:                    fake,
	})
	if err != nil {
		t.Fatalf("NewMobyRootlessDriver: %v", err)
	}

	secretDir := "/dev/shm/chef-secrets-att_moby_sec-1234"
	req := SandboxRequest{
		AttemptID:             "att_moby_sec",
		IsolationClass:        string(domain.AdapterMobyRootless),
		IsolationSpec:         map[string]any{"image": imageRef},
		RunnerImageMaxAgeDays: 7,
		Argv:                  []string{"sh", "-c", "cat $CHEF_SECRET_FILE_API_TOKEN"},
		Dir:                   "/tmp/ws/att_moby_sec",
		Workspace:             "/tmp/ws/att_moby_sec",
		Env:                   []string{"PATH=/usr/bin:/bin", "CHEF_SECRET_DIR=" + secretDir},
		SecretDir:             secretDir,
	}

	if _, err := drv.Prepare(ctx, req); err != nil {
		t.Fatalf("Prepare with SecretDir: %v", err)
	}
	if len(fake.createdOpts) != 1 {
		t.Fatalf("createdOpts len = %d, want 1", len(fake.createdOpts))
	}
	var foundSecretMount bool
	for _, m := range fake.createdOpts[0].HostConfig.Mounts {
		if m.Target == "/dev/shm" || m.Source == "/dev/shm" {
			t.Fatalf("shared parent tmpfs /dev/shm must never be mounted: %+v", m)
		}
		if m.Target == secretDir {
			foundSecretMount = true
			if m.Type != mount.TypeBind || m.Source != secretDir || !m.ReadOnly {
				t.Fatalf("unexpected secretDir mount: %+v", m)
			}
		}
	}
	if !foundSecretMount {
		t.Fatalf("expected read-only bind mount for %q in %+v", secretDir, fake.createdOpts[0].HostConfig.Mounts)
	}

	// Overlapping HiddenHostPaths must fail closed.
	badReq := req
	badReq.SecretDir = "/etc/chef-runner"
	if _, err := drv.Prepare(ctx, badReq); err == nil {
		t.Fatal("expected Prepare to reject SecretDir overlapping HiddenHostPaths")
	}
}

type recordingSandboxDriver struct {
	name    string
	lastReq SandboxRequest
	called  int
}

func (d *recordingSandboxDriver) Name() string               { return d.name }
func (d *recordingSandboxDriver) Supports(class string) bool { return class == d.name }
func (d *recordingSandboxDriver) Prepare(_ context.Context, req SandboxRequest) (*SandboxSpec, error) {
	d.called++
	d.lastReq = req
	return &SandboxSpec{Argv: req.Argv, Dir: req.Dir, Env: req.Env}, nil
}

func TestJobImpactPreparerThreadsSecretDirToSandboxRequest(t *testing.T) {
	t.Parallel()
	remoteBase, sha, tree := createExactGitRemote(t)
	tmpfsRoot := filepath.Join(t.TempDir(), "tmpfs")
	now := time.Unix(1700000000, 0).UTC()

	makeImpact := func(refs []string) domain.JobImpact {
		impact := validPrepareImpact(sha, tree, "echo ok")
		impact.FreshnessRef = "refs/heads/main"
		if len(refs) > 0 {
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
					SecretReferences:     refs,
				},
				FindingCodes:                []string{},
				ClassificationMode:          domain.ImpactWorkflowClassificationMode,
				ClassificationSchemaVersion: domain.ImpactWorkflowClassificationSchemaVersion,
				ClassificationObservedAt:    now,
			}
		}
		return impact
	}

	materializer, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      filepath.Join(t.TempDir(), "ws"),
		RemoteBase:         remoteBase,
		MaterializeTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	t.Run("file-delivered secret populates SandboxRequest.SecretDir", func(t *testing.T) {
		drv := &recordingSandboxDriver{name: string(domain.AdapterMobyRootless)}
		reg, err := NewSandboxRegistry(drv)
		if err != nil {
			t.Fatal(err)
		}
		plane := &fakeSecretAttemptPlane{
			fakeAttemptJobPlane: fakeAttemptJobPlane{
				job: AttemptJob{JobID: "job_file", TrustTier: "trusted", Impact: makeImpact([]string{"sec_file"})},
			},
			secrets: []RuntimeSecret{
				{SecretRef: "sec_file", Name: "api.key", Value: "secret-file-body", Delivery: "file", ExpiresAt: time.Now().Add(time.Minute)},
			},
		}
		prepare, err := NewJobImpactPrepareCommandWithOptions(JobImpactPrepareOptions{
			Plane:           plane,
			Materializer:    materializer,
			EnvAllow:        []string{"PATH"},
			ProbeTimeout:    time.Second,
			Sandbox:         reg,
			RequireSandbox:  true,
			SecretTmpfsRoot: tmpfsRoot,
			SecretDelivery:  "file",
		})
		if err != nil {
			t.Fatal(err)
		}
		prepared, err := prepare(context.Background(), Attempt{
			ID:             "att_file",
			JobID:          "job_file",
			FenceToken:     3,
			IsolationClass: string(domain.AdapterMobyRootless),
		})
		if err != nil {
			t.Fatalf("prepare: %v", err)
		}
		defer func() { _ = prepared.Cleanup() }()

		if drv.called != 1 {
			t.Fatalf("sandbox driver called %d times, want 1", drv.called)
		}
		if drv.lastReq.SecretDir == "" {
			t.Fatal("expected SandboxRequest.SecretDir to be populated for file-delivered secret")
		}
		if !strings.HasPrefix(drv.lastReq.SecretDir, tmpfsRoot+string(filepath.Separator)) {
			t.Fatalf("SecretDir = %q, want prefix %q", drv.lastReq.SecretDir, tmpfsRoot)
		}
		if !slices.Contains(drv.lastReq.Env, "CHEF_SECRET_DIR="+drv.lastReq.SecretDir) {
			t.Fatalf("expected CHEF_SECRET_DIR=%s in SandboxRequest.Env: %v", drv.lastReq.SecretDir, drv.lastReq.Env)
		}
	})

	t.Run("env-only secret leaves SandboxRequest.SecretDir empty", func(t *testing.T) {
		drv := &recordingSandboxDriver{name: string(domain.AdapterMobyRootless)}
		reg, err := NewSandboxRegistry(drv)
		if err != nil {
			t.Fatal(err)
		}
		plane := &fakeSecretAttemptPlane{
			fakeAttemptJobPlane: fakeAttemptJobPlane{
				job: AttemptJob{JobID: "job_env", TrustTier: "trusted", Impact: makeImpact([]string{"sec_env"})},
			},
			secrets: []RuntimeSecret{
				{SecretRef: "sec_env", Name: "DEPLOY_TOKEN", Value: "secret-env-body", Delivery: "env", ExpiresAt: time.Now().Add(time.Minute)},
			},
		}
		prepare, err := NewJobImpactPrepareCommandWithOptions(JobImpactPrepareOptions{
			Plane:           plane,
			Materializer:    materializer,
			EnvAllow:        []string{"PATH"},
			ProbeTimeout:    time.Second,
			Sandbox:         reg,
			RequireSandbox:  true,
			SecretTmpfsRoot: tmpfsRoot,
			SecretDelivery:  "env",
		})
		if err != nil {
			t.Fatal(err)
		}
		prepared, err := prepare(context.Background(), Attempt{
			ID:             "att_env",
			JobID:          "job_env",
			FenceToken:     4,
			IsolationClass: string(domain.AdapterMobyRootless),
		})
		if err != nil {
			t.Fatalf("prepare: %v", err)
		}
		defer func() { _ = prepared.Cleanup() }()

		if drv.lastReq.SecretDir != "" {
			t.Fatalf("expected empty SandboxRequest.SecretDir for env-only secrets, got %q", drv.lastReq.SecretDir)
		}
	})
}

func TestLinuxSandboxDriverIsolatesSecretDir(t *testing.T) {
	t.Parallel()
	drv, err := NewLinuxSandboxDriver(LinuxSandboxConfig{
		HiddenHostPaths: []string{"/etc/chef-runner/node.jwt"},
	})
	if err != nil {
		t.Fatalf("NewLinuxSandboxDriver: %v", err)
	}

	base := t.TempDir()
	ws := filepath.Join(base, "ws")
	secretRoot := filepath.Join(base, "secrets-root")
	attemptSecretDir := filepath.Join(secretRoot, "chef-secrets-att1")
	siblingSecretDir := filepath.Join(secretRoot, "chef-secrets-att2")
	for _, dir := range []string{ws, attemptSecretDir, siblingSecretDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(attemptSecretDir, "api.key"), []byte("my-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(siblingSecretDir, "other.key"), []byte("sibling-secret"), 0o600); err != nil {
		t.Fatal(err)
	}

	spec, err := drv.Prepare(context.Background(), SandboxRequest{
		AttemptID:      "att_linux_sec",
		IsolationClass: string(domain.AdapterLinuxSandbox),
		Argv:           []string{"/bin/sh", "-c", "cat " + filepath.Join(attemptSecretDir, "api.key")},
		Dir:            ws,
		Workspace:      ws,
		Env:            []string{"PATH=/usr/bin:/bin"},
		SecretDir:      attemptSecretDir,
	})
	if err != nil {
		t.Fatalf("LinuxSandboxDriver.Prepare: %v", err)
	}
	defer func() { _ = spec.Cleanup() }()

	// Inspect the serialized sandbox payload to verify ReadOnlyBindPaths and MaskedRoots.
	var cfgPath string
	for _, kv := range spec.Env {
		if strings.HasPrefix(kv, sandboxConfigEnvKey+"=") {
			cfgPath = strings.TrimPrefix(kv, sandboxConfigEnvKey+"=")
		}
	}
	if cfgPath == "" {
		t.Fatalf("missing %s in spec.Env: %v", sandboxConfigEnvKey, spec.Env)
	}
	rawPayload, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("read payload: %v", err)
	}
	var payload linuxSandboxPayload
	if err := json.Unmarshal(rawPayload, &payload); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if !slices.Contains(payload.ReadOnlyBindPaths, attemptSecretDir) {
		t.Fatalf("expected SecretDir %q in ReadOnlyBindPaths: %v", attemptSecretDir, payload.ReadOnlyBindPaths)
	}
	var foundMask bool
	for _, m := range payload.MaskedRoots {
		if m.Root == secretRoot && slices.Contains(m.AllowedPaths, attemptSecretDir) {
			foundMask = true
		}
	}
	if !foundMask {
		t.Fatalf("expected MaskedRootBind for %q allowing %q, got %+v", secretRoot, attemptSecretDir, payload.MaskedRoots)
	}

	// Reject SecretDir overlapping HiddenHostPaths.
	if _, err := drv.Prepare(context.Background(), SandboxRequest{
		AttemptID:      "att_linux_bad",
		IsolationClass: string(domain.AdapterLinuxSandbox),
		Argv:           []string{"/bin/true"},
		Dir:            ws,
		Workspace:      ws,
		SecretDir:      "/etc/chef-runner",
	}); err == nil {
		t.Fatal("expected LinuxSandboxDriver.Prepare to reject SecretDir overlapping HiddenHostPaths")
	}

	// If kernel permits unprivileged namespaces, verify live read-only + sibling isolation.
	if err := drv.Probe(context.Background()); err != nil {
		t.Logf("skipping live namespace execution check: %v", err)
		return
	}
	script := "val=$(cat " + filepath.Join(attemptSecretDir, "api.key") + ") && " +
		"test \"$val\" = \"my-secret\" && " +
		"! (echo hacked > " + filepath.Join(attemptSecretDir, "new.key") + " 2>/dev/null) && " +
		"! test -e " + filepath.Join(siblingSecretDir, "other.key")
	liveSpec, err := drv.Prepare(context.Background(), SandboxRequest{
		AttemptID:      "att_linux_live",
		IsolationClass: string(domain.AdapterLinuxSandbox),
		Argv:           []string{"/bin/sh", "-c", script},
		Dir:            ws,
		Workspace:      ws,
		Env:            []string{"PATH=/usr/bin:/bin"},
		SecretDir:      attemptSecretDir,
	})
	if err != nil {
		t.Fatalf("Prepare live: %v", err)
	}
	defer func() { _ = liveSpec.Cleanup() }()
	cmd := exec.Command(liveSpec.Argv[0], liveSpec.Argv[1:]...) //nolint:gosec // test executes self sandbox init
	cmd.Dir = liveSpec.Dir
	cmd.Env = liveSpec.Env
	if err := liveSpec.ApplyCmd(cmd); err != nil {
		t.Fatalf("ApplyCmd: %v", err)
	}
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		t.Fatalf("live sandbox secret isolation failed: %v\noutput: %s", err, out.String())
	}
}
