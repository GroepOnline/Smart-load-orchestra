package runtime

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"
)

type completionFenceProbeNode struct {
	fakeNodePlane
	runner                *AttemptRunner
	completeErr           error
	armedDuringCompletion bool
	onComplete            func()
}

func (n *completionFenceProbeNode) CompleteAttempt(ctx context.Context, id string, fence int64, completion Completion) (Attempt, error) {
	_, _, n.armedDuringCompletion = n.runner.fence.Deadlines()
	if n.onComplete != nil {
		n.onComplete()
	}
	if n.completeErr != nil {
		return Attempt{}, n.completeErr
	}
	return n.fakeNodePlane.CompleteAttempt(ctx, id, fence, completion)
}

func TestAttemptRunnerFenceRemainsArmedUntilCompletionAck(t *testing.T) {
	for _, tc := range []struct {
		name             string
		err              error
		wantCleanupArmed bool
	}{
		{name: "acknowledged"},
		{name: "rejected", err: &APIError{Status: http.StatusBadRequest}, wantCleanupArmed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := &completionFenceProbeNode{
				fakeNodePlane: fakeNodePlane{attempt: Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()}},
				completeErr:   tc.err,
			}
			var cleanupCalled, cleanupArmed bool
			prepare := func(context.Context, Attempt) (PreparedCommand, error) {
				return PreparedCommand{Argv: []string{"sh", "-c", "exit 0"}, Cleanup: func() error {
					cleanupCalled = true
					_, _, cleanupArmed = node.runner.fence.Deadlines()
					return nil
				}}, nil
			}
			node.runner = newPrepareTestRunner(t, node, runnerTestPolicy(), prepare, nil)
			code, err := node.runner.Run(context.Background(), "att-fence-completion")
			if (err != nil) != (tc.err != nil) || code != 0 {
				t.Fatalf("Run = (%d, %v)", code, err)
			}
			if !node.armedDuringCompletion {
				t.Fatal("fence disarmed before completion acknowledgement")
			}
			if !cleanupCalled || cleanupArmed != tc.wantCleanupArmed {
				t.Fatalf("cleanup called=%v armed=%v; want armed=%v", cleanupCalled, cleanupArmed, tc.wantCleanupArmed)
			}
		})
	}
}

func TestPreStartCompletionDisarmsFenceOnlyOnAck(t *testing.T) {
	for _, tc := range []struct {
		name      string
		err       error
		wantArmed bool
	}{
		{name: "acknowledged"},
		{name: "rejected", err: &APIError{Status: http.StatusBadRequest}, wantArmed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := &completionFenceProbeNode{completeErr: tc.err}
			node.runner = newPrepareTestRunner(t, node, runnerTestPolicy(), func(context.Context, Attempt) (PreparedCommand, error) { return PreparedCommand{}, nil }, nil)
			epoch := node.runner.fence.Arm(time.Now().Add(time.Hour).UnixMilli())
			defer node.runner.fence.Disarm()
			fenced, err := node.runner.completeBeforeStartWithRetry(context.Background(), "att-fence-start", 7, epoch, Completion{CompletionID: "att-fence-start:start"})
			if fenced || (err != nil) != (tc.err != nil) {
				t.Fatalf("completion fenced=%v err=%v", fenced, err)
			}
			if !node.armedDuringCompletion {
				t.Fatal("fence disarmed before response")
			}
			_, _, armed := node.runner.fence.Deadlines()
			if armed != tc.wantArmed {
				t.Fatalf("fence armed=%v; want %v", armed, tc.wantArmed)
			}
		})
	}
}

func TestCompletionTimeoutAndExistingFenceRemainVisible(t *testing.T) {
	t.Run("uncertain completion", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		node := &completionFenceProbeNode{completeErr: context.DeadlineExceeded, onComplete: cancel}
		node.runner = newPrepareTestRunner(t, node, runnerTestPolicy(), func(context.Context, Attempt) (PreparedCommand, error) { return PreparedCommand{}, nil }, nil)
		epoch := node.runner.fence.Arm(time.Now().Add(time.Hour).UnixMilli())
		defer node.runner.fence.Disarm()
		_, err := node.runner.flushAndComplete(ctx, "att-fence-timeout", 7, attemptWaitResult{fenceEpoch: epoch}, 0, nil, time.Time{})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("uncertain completion err=%v", err)
		}
		_, _, armed := node.runner.fence.Deadlines()
		if !node.armedDuringCompletion || !armed {
			t.Fatal("uncertain completion disarmed fence")
		}
	})
	t.Run("already-fired fence", func(t *testing.T) {
		node := &completionFenceProbeNode{}
		node.runner = newPrepareTestRunner(t, node, runnerTestPolicy(), func(context.Context, Attempt) (PreparedCommand, error) { return PreparedCommand{}, nil }, nil)
		epoch := node.runner.fence.Arm(time.Now().Add(time.Hour).UnixMilli())
		defer node.runner.fence.Disarm()
		node.onComplete = func() {
			watch := node.runner.fence
			watch.mu.Lock()
			gen := watch.gen
			watch.mu.Unlock()
			watch.fire(gen)
		}
		code, completed, err := node.runner.completeCommandResult(context.Background(), "att-fence-expired", 7, attemptWaitResult{fenceEpoch: epoch}, nil, time.Time{})
		if code != 125 || completed || err != nil || !fenceFired(epoch) {
			t.Fatalf("fence lost: code=%d completed=%v err=%v", code, completed, err)
		}
	})
}
