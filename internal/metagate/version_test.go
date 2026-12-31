package metagate

import (
	"os/exec"
	"testing"
)

func TestSignalExitCodeFallback(t *testing.T) {
	if got := SignalExitCode(nil); got != 1 {
		t.Fatalf("SignalExitCode(nil) = %d; want 1", got)
	}
	if got := SignalExitCode(&exec.ExitError{}); got != 1 {
		t.Fatalf("SignalExitCode(empty ExitError) = %d; want 1", got)
	}
}
