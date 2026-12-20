//go:build integration

package harness

import (
	"context"
	"errors"
	"testing"

	"github.com/testcontainers/testcontainers-go"
)

func TestStartWithPortRetry(t *testing.T) {
	errCollision := errors.New("RootlessKit PortManager.AddPort(): listen tcp4 127.0.0.1:32818: bind: address already in use")
	errOther := errors.New("readiness timeout")
	for _, tc := range []struct {
		name      string
		failures  int
		cause     error
		wantCalls int
		wantErr   error
	}{
		{"fresh binding", 1, errCollision, 2, nil},
		{"bounded", 4, errCollision, 3, errCollision},
		{"unrelated", 1, errOther, 1, errOther},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls, cleaned := 0, 0
			c, err := startWithPortRetry(t.Context(), func() (*testcontainers.DockerContainer, error) {
				calls++
				if calls <= tc.failures {
					return &testcontainers.DockerContainer{}, tc.cause
				}
				return &testcontainers.DockerContainer{}, nil
			}, func(*testcontainers.DockerContainer) error { cleaned++; return nil })
			if calls != tc.wantCalls || cleaned != min(tc.failures, tc.wantCalls) || !errors.Is(err, tc.wantErr) || (c == nil) != (err != nil) {
				t.Fatalf("calls=%d cleaned=%d err=%v", calls, cleaned, err)
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := startWithPortRetry(ctx, nil, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestStartWithPortRetryReturnsContainerWhenCleanupFails(t *testing.T) {
	errStart := errors.New("start failed")
	errCleanup := errors.New("terminate failed")
	want := &testcontainers.DockerContainer{}
	c, err := startWithPortRetry(t.Context(),
		func() (*testcontainers.DockerContainer, error) { return want, errStart },
		func(*testcontainers.DockerContainer) error { return errCleanup },
	)
	if c != want || !errors.Is(err, errStart) || !errors.Is(err, errCleanup) {
		t.Fatalf("c=%v err=%v", c, err)
	}
}
