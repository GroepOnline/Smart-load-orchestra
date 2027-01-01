package runtime

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestCommandOutputPipesCloseReadersAfterEOFIgnoresClosed(t *testing.T) {
	pipes, err := newCommandOutputPipes()
	if err != nil {
		t.Fatal(err)
	}
	defer pipes.closeFiles()

	var stdoutBuf, stderrBuf bytes.Buffer
	pipes.startCopies(&stdoutBuf, &stderrBuf)

	if _, err := pipes.stdoutWriter.WriteString("hello-out\n"); err != nil {
		t.Fatal(err)
	}
	if _, err := pipes.stderrWriter.WriteString("hello-err\n"); err != nil {
		t.Fatal(err)
	}
	if err := pipes.closeWriters(); err != nil {
		t.Fatal(err)
	}
	// Racing closeReaders after writers close must not turn a completed EOF
	// drain into errCommandOutputCopy if closeReaders beats copyCommandOutput's
	// own src.Close().
	if copyErr := <-pipes.copiesDone; copyErr != nil {
		t.Fatalf("copiesDone error=%v, want nil", copyErr)
	}
	pipes.closeReaders()
	if stdoutBuf.String() != "hello-out\n" || stderrBuf.String() != "hello-err\n" {
		t.Fatalf("unexpected buffers stdout=%q stderr=%q", stdoutBuf.String(), stderrBuf.String())
	}
}

func TestCommandOutputPipesCloseReadersMidReadReportsCopyIncomplete(t *testing.T) {
	pipes, err := newCommandOutputPipes()
	if err != nil {
		t.Fatal(err)
	}
	defer pipes.closeFiles()

	var stdoutBuf, stderrBuf bytes.Buffer
	pipes.startCopies(&stdoutBuf, &stderrBuf)

	// Closing readers while writers remain open must abort io.Copy and report
	// errCommandOutputCopy so LogComplete stays fail-closed.
	pipes.closeReaders()
	copyErr := <-pipes.copiesDone
	if !errors.Is(copyErr, errCommandOutputCopy) {
		t.Fatalf("copiesDone error=%v, want errCommandOutputCopy", copyErr)
	}
	if !errors.Is(copyErr, os.ErrClosed) {
		t.Fatalf("copiesDone error=%v, want wrapped os.ErrClosed", copyErr)
	}
}

func TestAttemptRunnerCancelWithActiveChildWriters(t *testing.T) {
	// Exercise cancellation while both the shell and spawned sub-processes are
	// actively writing to stdout and stderr, proving process-group teardown and
	// pipe draining complete cleanly without errOutputDrainDeadline or
	// errCommandOutputCopy.
	script := `
printf 'ready-before-cancel\n'
(while :; do printf 'child-out\n'; sleep 0.01; done) &
(while :; do printf 'child-err\n' >&2; sleep 0.01; done) &
wait
`
	for iter := range 5 {
		node := &fakeNodePlane{
			cancelAfterRenew: 1,
			cancelAfterLog:   "ready-before-cancel",
			attempt:          Attempt{FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()},
		}
		prepare := func(context.Context, Attempt) (PreparedCommand, error) {
			return PreparedCommand{
				Argv:                    []string{"sh", "-c", script},
				WallClockUsageStartedAt: time.Now(),
			}, nil
		}
		policy := runnerTestPolicy()
		policy.OutputDrainTimeoutMs = 1000
		policy.OfflineLogBufferBytes = 1 << 20
		fence, err := NewSelfFence(policy, realClock{}, func(FenceEvent) {})
		if err != nil {
			t.Fatalf("iter %d: new self fence: %v", iter, err)
		}
		buf, err := NewLogBuffer(policy.OfflineLogBufferBytes)
		if err != nil {
			t.Fatalf("iter %d: new log buffer: %v", iter, err)
		}
		runner, err := NewAttemptRunner(node, RunnerConfig{
			Policy:         policy,
			Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1 << 20, DiskBytes: 1 << 20},
			AvailableSlots: 1,
			Prepare:        prepare,
		}, fence, buf)
		if err != nil {
			t.Fatalf("iter %d: new attempt runner: %v", iter, err)
		}

		started := time.Now()
		code, err := runner.Run(context.Background(), "att-cancel-active-writers")
		elapsed := time.Since(started)
		if err != nil {
			t.Fatalf("iter %d: run error: %v", iter, err)
		}
		if code != 125 {
			t.Fatalf("iter %d: exit=%d, want cancellation 125", iter, code)
		}
		if elapsed > 2*time.Second {
			t.Fatalf("iter %d: cancellation took %s, want prompt process-group teardown", iter, elapsed)
		}

		node.mu.Lock()
		completed := node.completed
		logs := append([]string(nil), node.logs...)
		node.mu.Unlock()

		if completed == nil || completed.ExitCode != 125 || completed.OutcomeClass == nil || *completed.OutcomeClass != string(domain.OutcomeClassCancelled) {
			t.Fatalf("iter %d: completion=%+v, want cancelled exit 125", iter, completed)
		}
		if completed.LogComplete == nil || !*completed.LogComplete {
			t.Fatalf("iter %d: log_complete=%v, want exact true", iter, completed.LogComplete)
		}
		joined := strings.Join(logs, "\n")
		if !strings.Contains(joined, "ready-before-cancel") {
			t.Fatalf("iter %d: logs=%q, missing ready-before-cancel", iter, joined)
		}
	}
}
