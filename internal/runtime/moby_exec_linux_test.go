//go:build linux

package runtime

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/client"
)

type failingLogReader struct {
	err error
}

func (r failingLogReader) Read(_ []byte) (int, error) { return 0, r.err }
func (r failingLogReader) Close() error               { return nil }

type mobyExecOverrideAPI struct {
	*fakeMobyAPI
	startErr   error
	logsErr    error
	logsReader io.ReadCloser
	waitCtxCh  chan context.Context
}

func (f *mobyExecOverrideAPI) ContainerStart(ctx context.Context, containerID string, opts client.ContainerStartOptions) (client.ContainerStartResult, error) {
	if f.startErr != nil {
		return client.ContainerStartResult{}, f.startErr
	}
	return f.fakeMobyAPI.ContainerStart(ctx, containerID, opts)
}

func (f *mobyExecOverrideAPI) ContainerWait(ctx context.Context, containerID string, opts client.ContainerWaitOptions) client.ContainerWaitResult {
	if f.waitCtxCh != nil {
		f.waitCtxCh <- ctx
	}
	return f.fakeMobyAPI.ContainerWait(ctx, containerID, opts)
}

func (f *mobyExecOverrideAPI) ContainerLogs(ctx context.Context, containerID string, opts client.ContainerLogsOptions) (client.ContainerLogsResult, error) {
	if f.logsErr != nil {
		return nil, f.logsErr
	}
	if f.logsReader != nil {
		return f.logsReader, nil
	}
	return f.fakeMobyAPI.ContainerLogs(ctx, containerID, opts)
}

func newExecTestMobyDriver(t *testing.T, api mobyAPI) *MobyRootlessDriver {
	t.Helper()
	ca := newMobyTestSigstoreCA(t, time.Now().UTC())
	drv, err := NewMobyRootlessDriver(MobyRootlessConfig{
		Host:            "/run/user/1000/docker.sock",
		TrustedMaterial: ca.trusted,
		AttestationDir:  t.TempDir(),
		ExpectedIssuer:  "https://token.actions.githubusercontent.example",
		ExpectedRepo:    "GroepOnline/Smart-load-orchestra",
		api:             api,
	})
	if err != nil {
		t.Fatalf("NewMobyRootlessDriver: %v", err)
	}
	return drv
}

func TestExecuteContainerPropagatesLogStreamErrors(t *testing.T) {
	t.Parallel()

	t.Run("ContainerLogs error", func(t *testing.T) {
		t.Parallel()
		errBoom := errors.New("daemon logs unavailable")
		fake := &mobyExecOverrideAPI{
			fakeMobyAPI: newHealthyRootlessFakeMoby(),
			logsErr:     errBoom,
		}
		drv := newExecTestMobyDriver(t, fake)

		code, err := drv.executeContainer(context.Background(), "ctr_logs_err", io.Discard, io.Discard)
		if code != 0 {
			t.Fatalf("exitCode = %d, want 0", code)
		}
		if !errors.Is(err, errBoom) {
			t.Fatalf("err = %v, want errors.Is(_, %v)", err, errBoom)
		}
		if !strings.Contains(err.Error(), "stream moby container logs") {
			t.Fatalf("err = %q, want wrapped stream moby container logs message", err.Error())
		}
	})

	t.Run("stdcopy read error", func(t *testing.T) {
		t.Parallel()
		errReadBoom := errors.New("truncated docker log stream")
		fake := &mobyExecOverrideAPI{
			fakeMobyAPI: newHealthyRootlessFakeMoby(),
			logsReader:  failingLogReader{err: errReadBoom},
		}
		drv := newExecTestMobyDriver(t, fake)

		code, err := drv.executeContainer(context.Background(), "ctr_copy_err", io.Discard, io.Discard)
		if code != 0 {
			t.Fatalf("exitCode = %d, want 0", code)
		}
		if !errors.Is(err, errReadBoom) {
			t.Fatalf("err = %v, want errors.Is(_, %v)", err, errReadBoom)
		}
	})
}

func TestExecuteContainerStartFailureCancelsContainerWait(t *testing.T) {
	t.Parallel()

	errStartBoom := errors.New("oci runtime start failed")
	base := newHealthyRootlessFakeMoby()
	base.waitBlockCh = make(chan struct{})
	fake := &mobyExecOverrideAPI{
		fakeMobyAPI: base,
		startErr:    errStartBoom,
		waitCtxCh:   make(chan context.Context, 1),
	}
	drv := newExecTestMobyDriver(t, fake)

	code, err := drv.executeContainer(context.Background(), "ctr_start_fail", io.Discard, io.Discard)
	if code != 126 {
		t.Fatalf("exitCode = %d, want 126", code)
	}
	if !errors.Is(err, errStartBoom) {
		t.Fatalf("err = %v, want errors.Is(_, %v)", err, errStartBoom)
	}

	select {
	case waitCtx := <-fake.waitCtxCh:
		select {
		case <-waitCtx.Done():
		case <-time.After(time.Second):
			t.Fatal("ContainerWait context was not canceled after ContainerStart failed")
		}
	default:
		t.Fatal("expected ContainerWait to be invoked before ContainerStart")
	}
}
