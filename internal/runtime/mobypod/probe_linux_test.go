//go:build linux

package mobypod

import (
	"context"
	"errors"
	"io"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/jsonstream"
	"github.com/moby/moby/client"
)

type fakeImagePullResp struct {
	waitErr error
}

func (f fakeImagePullResp) Read([]byte) (int, error) { return 0, io.EOF }
func (f fakeImagePullResp) Close() error             { return nil }
func (f fakeImagePullResp) JSONMessages(context.Context) iter.Seq2[jsonstream.Message, error] {
	return func(func(jsonstream.Message, error) bool) {}
}
func (f fakeImagePullResp) Wait(context.Context) error { return f.waitErr }

type fakeImageAPI struct {
	inspectCalls int
	inspectErrs  []error
	pullErr      error
	pullWaitErr  error
}

func (f *fakeImageAPI) ImageInspect(_ context.Context, imageID string, _ ...client.ImageInspectOption) (client.ImageInspectResult, error) {
	idx := f.inspectCalls
	f.inspectCalls++
	if idx < len(f.inspectErrs) && f.inspectErrs[idx] != nil {
		return client.ImageInspectResult{}, f.inspectErrs[idx]
	}
	return client.ImageInspectResult{}, nil
}

func (f *fakeImageAPI) ImagePull(_ context.Context, _ string, _ client.ImagePullOptions) (client.ImagePullResponse, error) {
	if f.pullErr != nil {
		return nil, f.pullErr
	}
	return fakeImagePullResp{waitErr: f.pullWaitErr}, nil
}

func TestResolveSeccompProfileAndEnsureImageAvailable(t *testing.T) {
	t.Parallel()
	if got, err := ResolveSeccompProfile("", `{"default":true}`); err != nil || got != `{"default":true}` {
		t.Fatalf("empty path = (%q, %v)", got, err)
	}
	if _, err := ResolveSeccompProfile("relative.json", "{}"); err == nil {
		t.Fatal("expected relative path error")
	}
	dir := t.TempDir()
	if _, err := ResolveSeccompProfile(filepath.Join(dir, "missing.json"), "{}"); err == nil {
		t.Fatal("expected missing file error")
	}
	badPath := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(badPath, []byte("{not-json"), 0o600); err != nil {
		t.Fatalf("write bad json: %v", err)
	}
	if _, err := ResolveSeccompProfile(badPath, "{}"); err == nil {
		t.Fatal("expected invalid JSON error")
	}
	okPath := filepath.Join(dir, "ok.json")
	if err := os.WriteFile(okPath, []byte(`{"defaultAction":"SCMP_ACT_ERRNO"}`), 0o600); err != nil {
		t.Fatalf("write ok json: %v", err)
	}
	if got, err := ResolveSeccompProfile(okPath, "{}"); err != nil || got != `{"defaultAction":"SCMP_ACT_ERRNO"}` {
		t.Fatalf("valid file = (%q, %v)", got, err)
	}

	ctx := context.Background()
	if _, err := EnsureImageAvailable(ctx, &fakeImageAPI{}, "img@sha256:1"); err != nil {
		t.Fatalf("cached image err = %v", err)
	}
	if _, err := EnsureImageAvailable(ctx, &fakeImageAPI{inspectErrs: []error{errors.New("boom")}}, "img@sha256:1"); err == nil {
		t.Fatal("expected non-NotFound inspect error")
	}
	if _, err := EnsureImageAvailable(ctx, &fakeImageAPI{inspectErrs: []error{errdefs.ErrNotFound, nil}}, "img@sha256:1"); err != nil {
		t.Fatalf("pull then inspect err = %v", err)
	}
	if _, err := EnsureImageAvailable(ctx, &fakeImageAPI{inspectErrs: []error{errdefs.ErrNotFound}, pullErr: errors.New("pull fail")}, "img@sha256:1"); err == nil {
		t.Fatal("expected pull error")
	}
	if _, err := EnsureImageAvailable(ctx, &fakeImageAPI{inspectErrs: []error{errdefs.ErrNotFound}, pullWaitErr: errors.New("wait fail")}, "img@sha256:1"); err == nil {
		t.Fatal("expected pull wait error")
	}
	if _, err := EnsureImageAvailable(ctx, &fakeImageAPI{inspectErrs: []error{errdefs.ErrNotFound, errors.New("post inspect")}}, "img@sha256:1"); err == nil {
		t.Fatal("expected post-pull inspect error")
	}
}

func TestResolveProbeImageAndRunBridgeReadinessProbe(t *testing.T) {
	t.Parallel()
	if got := ResolveProbeImage(map[string]any{"probe_image": "spec-img"}, "cfg-probe", "fb", "cfg-pause"); got != "spec-img" {
		t.Fatalf("spec probe_image = %q", got)
	}
	if got := ResolveProbeImage(nil, "cfg-probe", "fb", "cfg-pause"); got != "cfg-probe" {
		t.Fatalf("configured probe = %q", got)
	}
	if got := ResolveProbeImage(nil, "", "fb", "cfg-pause"); got != "fb" {
		t.Fatalf("fallback probe = %q", got)
	}
	if got := ResolveProbeImage(nil, "", "", "cfg-pause"); got != "cfg-pause" {
		t.Fatalf("pause fallback = %q", got)
	}

	if err := RunBridgeReadinessProbe(context.Background(), &fakeMobyAPI{}, time.Second, time.Second, BridgeProbeRequest{}); err == nil {
		t.Fatal("expected missing bridge network error")
	}
	api := &fakeMobyAPI{}
	err := RunBridgeReadinessProbe(context.Background(), api, time.Second, time.Second, BridgeProbeRequest{
		NetworkID:          "net_1",
		NetworkName:        "chefgroep-att-1",
		SidecarID:          "sc-1",
		ServiceName:        "valkey",
		TargetAddr:         "172.20.0.4:6379",
		Interval:           10 * time.Millisecond,
		DialTimeout:        50 * time.Millisecond,
		Timeout:            time.Second,
		ProbeImageRef:      "probe@sha256:0000000000000000000000000000000000000000000000000000000000000001",
		PidsMax:            8,
		SeccompProfileJSON: "{}",
		RoleLabelKey:       "chefgroep.role",
		RoleLabelValue:     "probe",
		ServiceLabelKey:    "chefgroep.service_name",
	})
	if err != nil {
		t.Fatalf("RunBridgeReadinessProbe err = %v", err)
	}
	if len(api.createdOpts) != 1 || len(api.removedIDs) != 1 {
		t.Fatalf("created=%d removed=%v", len(api.createdOpts), api.removedIDs)
	}
	if *api.createdOpts[0].HostConfig.PidsLimit != 8 {
		t.Fatalf("PidsLimit = %d, want 8", *api.createdOpts[0].HostConfig.PidsLimit)
	}
	if !slices.Contains(api.createdOpts[0].Config.Cmd, "172.20.0.4:6379") {
		t.Fatalf("unexpected Cmd = %v", api.createdOpts[0].Config.Cmd)
	}

	// Probe validation and non-zero exit error paths.
	if err := RunEphemeralProbe(context.Background(), nil, EphemeralProbeSpec{}); err == nil {
		t.Fatal("expected nil api error")
	}
	if err := RunEphemeralProbe(context.Background(), &fakeMobyAPI{}, EphemeralProbeSpec{}); err == nil {
		t.Fatal("expected empty image error")
	}
	if err := RunEphemeralProbe(context.Background(), &fakeMobyAPI{}, EphemeralProbeSpec{ImageRef: "img"}); err == nil {
		t.Fatal("expected empty target error")
	}
	failWaitAPI := &fakeMobyAPI{
		waitFn: func(context.Context, string) client.ContainerWaitResult {
			resCh := make(chan container.WaitResponse, 1)
			errCh := make(chan error, 1)
			resCh <- container.WaitResponse{StatusCode: 1, Error: &container.WaitExitError{Message: "refused"}}
			return client.ContainerWaitResult{Result: resCh, Error: errCh}
		},
	}
	if err := RunEphemeralProbe(context.Background(), failWaitAPI, EphemeralProbeSpec{ImageRef: "img", TargetAddr: "127.0.0.1:1"}); err == nil {
		t.Fatal("expected non-zero exit error")
	}
}
