package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
	runtimeoutputs "github.com/GroepOnline/Smart-load-orchestra/internal/runtime/outputs"
)

// NodePlane is the node-plane surface the execution loop needs. It is narrow
// enough to fake in tests while *NodeClient remains the production adapter.
type NodePlane interface {
	Heartbeat(ctx context.Context, hb Heartbeat) error
	ClaimLease(ctx context.Context, attemptID string) (Attempt, error)
	RenewLease(ctx context.Context, attemptID string, fenceToken int64) (Attempt, error)
	AppendLogs(ctx context.Context, attemptID string, fenceToken int64, offset int64, messages []string) error
	CompleteAttempt(ctx context.Context, attemptID string, fenceToken int64, completion Completion) (Attempt, error)
}

// RunnerConfig carries the Class-C runtime policy plus the capacity this
// runner reports. Exactly one execution input is configured: Command is the
// legacy operator-supplied exact argv for one explicitly assigned attempt,
// while Prepare derives execution from canonical job impact after the lease is
// claimed.
type RunnerConfig struct {
	Policy            RuntimePolicy
	Capacity          Capacity
	AvailableSlots    int64
	Command           []string
	Prepare           PrepareCommand
	Artifacts         ArtifactConfig
	OnCleanupError    func(error)
	OnPSIError        func(error)
	PSI               *PSIReader
	CachedImages      func(ctx context.Context) ([]string, error)
	Clock             domain.Clock
	DisableHeartbeats bool
	ExternalCancel    <-chan struct{}
	ExternalEvict     <-chan struct{}
}

func (c RunnerConfig) validate() error {
	if err := c.Policy.Validate(); err != nil {
		return err
	}
	hb := Heartbeat{Capacity: c.Capacity, AvailableSlots: c.AvailableSlots}
	if err := hb.validate(); err != nil {
		return err
	}
	if (len(c.Command) == 0) == (c.Prepare == nil) {
		return errors.New("runtime: exactly one execution input is required")
	}
	if len(c.Command) > 0 {
		if strings.TrimSpace(c.Command[0]) == "" {
			return errors.New("runtime: execution command is required")
		}
		for _, part := range c.Command {
			if strings.ContainsRune(part, '\x00') {
				return errors.New("runtime: execution command contains NUL")
			}
		}
	}
	return c.Artifacts.validateForMode(c.Prepare != nil)
}

// AttemptRunner executes exactly one leased attempt with heartbeat, lease
// renewal, monotonic self-fencing and bounded offline log buffering.
type AttemptRunner struct {
	node            NodePlane
	cfg             RunnerConfig
	fence           *SelfFence
	logbuf          *LogBuffer
	cleanupFailures atomic.Int64
	attemptArtifactCoordinator
}

func NewAttemptRunner(node NodePlane, cfg RunnerConfig, fence *SelfFence, logbuf *LogBuffer) (*AttemptRunner, error) {
	if node == nil {
		return nil, errors.New("runtime: nil node plane")
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if fence == nil {
		return nil, errors.New("runtime: nil self fence")
	}
	if logbuf == nil {
		return nil, errors.New("runtime: nil log buffer")
	}
	r := &AttemptRunner{node: node, cfg: cfg, fence: fence, logbuf: logbuf}
	r.attemptArtifactCoordinator = attemptArtifactCoordinator{runner: r}
	return r, nil
}

type lineWriter struct {
	append     func(string)
	maxPending int
	mu         sync.Mutex
	pending    []byte
}

func (w *lineWriter) limit() int {
	if w.maxPending > 0 {
		return w.maxPending
	}
	return 1
}

func (w *lineWriter) emitLocked() {
	if len(w.pending) == 0 {
		return
	}
	line := string(w.pending)
	w.pending = w.pending[:0]
	if line != "" {
		w.append(line)
	}
}

func (w *lineWriter) Write(p []byte) (int, error) {
	written := len(p)
	w.mu.Lock()
	defer w.mu.Unlock()
	limit := w.limit()
	for len(p) > 0 {
		room := limit - len(w.pending)
		newline := indexByte(p, '\n')
		if newline >= 0 && newline <= room {
			w.pending = append(w.pending, p[:newline]...)
			w.emitLocked()
			p = p[newline+1:]
			continue
		}
		if room == 0 {
			w.emitLocked()
			continue
		}
		take := min(len(p), room)
		w.pending = append(w.pending, p[:take]...)
		p = p[take:]
		if len(w.pending) == limit {
			w.emitLocked()
		}
	}
	return written, nil
}

func (w *lineWriter) Flush() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.emitLocked()
}

func indexByte(b []byte, c byte) int {
	for i, v := range b {
		if v == c {
			return i
		}
	}
	return -1
}

func byteCountForInt64(v int64) int {
	maxInt := int(^uint(0) >> 1)
	if v > int64(maxInt) {
		return maxInt
	}
	if v < 1 {
		return 1
	}
	return int(v)
}

func (r *AttemptRunner) flushLogs(ctx context.Context, attemptID string, fenceToken int64, offset int64) (int64, error) {
	chunks := r.logbuf.Drain()
	if len(chunks) == 0 {
		return offset, nil
	}
	messages := make([]string, len(chunks))
	for i, chunk := range chunks {
		messages[i] = string(chunk)
	}
	if err := r.node.AppendLogs(ctx, attemptID, fenceToken, offset, messages); err != nil {
		r.logbuf.restore(chunks)
		return offset, err
	}
	return offset + int64(len(messages)), nil
}

func (r *AttemptRunner) prepareExecutionCommand(ctx context.Context, att Attempt, supervisor *attemptLeaseSupervisor) (PreparedCommand, error) {
	prepared := PreparedCommand{Argv: append([]string(nil), r.cfg.Command...)}
	if r.cfg.Prepare != nil {
		prepareCtx, prepareCancel := supervisor.Context(ctx)
		derived, err := r.cfg.Prepare(prepareCtx, att)
		prepareCancel()
		if err != nil {
			return PreparedCommand{}, fmt.Errorf("runtime: prepare command: %w", err)
		}
		prepared = derived
	}
	if len(prepared.Argv) == 0 || strings.TrimSpace(prepared.Argv[0]) == "" {
		return PreparedCommand{}, errors.New("runtime: prepared execution command is empty")
	}
	if err := r.prepareAttemptArtifacts(&prepared); err != nil {
		return PreparedCommand{}, err
	}
	return prepared, nil
}

type preparedProcess struct {
	cmd            *exec.Cmd
	pipes          *commandOutputPipes
	stdout         *lineWriter
	stderr         *lineWriter
	annotations    *runtimeoutputs.AnnotationCollector
	executorDigest *string
	attach         func(int) error
}

func digestExecutor(path string) (*string, error) {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return nil, err
	}
	file, err := os.Open(resolved)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	sum := sha256.New()
	if _, err := io.Copy(sum, file); err != nil {
		return nil, err
	}
	digest := "sha256:" + hex.EncodeToString(sum.Sum(nil))
	return &digest, nil
}

func (r *AttemptRunner) newPreparedProcess(ctx context.Context, prepared PreparedCommand) (*preparedProcess, error) {
	argv := prepared.Argv
	dir := prepared.Dir
	env := prepared.Env
	var attach func(int) error
	if prepared.Sandbox != nil {
		if len(prepared.Sandbox.Argv) == 0 {
			return nil, errors.New("runtime: sandbox prepared argv is empty")
		}
		argv = prepared.Sandbox.Argv
		if prepared.Sandbox.Dir != "" {
			dir = prepared.Sandbox.Dir
		}
		env = prepared.Sandbox.Env
		attach = prepared.Sandbox.AttachProcess
	}
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...) //nolint:gosec // executes validated workload attempt command
	cmd.Dir = dir
	if env != nil {
		cmd.Env = append([]string(nil), env...)
	}
	configureProcessGroup(cmd)
	if prepared.Sandbox != nil && prepared.Sandbox.ApplyCmd != nil {
		if err := prepared.Sandbox.ApplyCmd(cmd); err != nil {
			return nil, fmt.Errorf("runtime: apply sandbox config: %w", err)
		}
		if prepared.Sandbox.KillProcess == nil {
			ensureProcessGroup(cmd)
		}
	}
	if prepared.Sandbox != nil && prepared.Sandbox.KillProcess != nil {
		killFn := prepared.Sandbox.KillProcess
		cmd.Cancel = func() error { return killFn(cmd) }
	} else {
		cmd.Cancel = func() error { return killProcessGroup(cmd) }
	}
	pipes, err := newCommandOutputPipes()
	if err != nil {
		return nil, fmt.Errorf("runtime: create command output pipes: %w", err)
	}
	cmd.Stdout = pipes.stdoutWriter
	cmd.Stderr = pipes.stderrWriter
	digest, err := digestExecutor(cmd.Path)
	if err != nil {
		pipes.closeFiles()
		return nil, fmt.Errorf("runtime: digest executor: %w", err)
	}
	annotations := &runtimeoutputs.AnnotationCollector{}
	appendLine := func(line string) {
		annotations.ObserveLine(line)
		r.logbuf.Append([]byte(line))
	}
	pendingLimit := byteCountForInt64(r.cfg.Policy.OfflineLogBufferBytes)
	return &preparedProcess{
		cmd:            cmd,
		pipes:          pipes,
		stdout:         &lineWriter{append: appendLine, maxPending: pendingLimit},
		stderr:         &lineWriter{append: appendLine, maxPending: pendingLimit},
		annotations:    annotations,
		executorDigest: digest,
		attach:         attach,
	}, nil
}

func (p *preparedProcess) start(cancel context.CancelFunc) error {
	if err := p.cmd.Start(); err != nil {
		p.pipes.closeFiles()
		return fmt.Errorf("runtime: start command: %w", err)
	}
	if p.attach != nil {
		if err := p.attach(p.cmd.Process.Pid); err != nil {
			cancel()
			if p.cmd.Cancel != nil {
				_ = p.cmd.Cancel()
			}
			_ = p.cmd.Wait()
			p.pipes.closeFiles()
			return fmt.Errorf("runtime: attach sandbox process: %w", err)
		}
	}
	if err := p.pipes.closeWriters(); err != nil {
		cancel()
		_ = p.cmd.Wait()
		p.pipes.closeFiles()
		return fmt.Errorf("runtime: close command output pipes: %w", errors.Join(errCommandOutputCopy, err))
	}
	p.pipes.startCopies(p.stdout, p.stderr)
	return nil
}

func (r *AttemptRunner) reportPSIError(err error) {
	if err == nil {
		return
	}
	if r.cfg.OnPSIError != nil {
		r.cfg.OnPSIError(err)
		return
	}
	slog.Warn("runtime: read psi failed", "error", err)
}

func (r *AttemptRunner) buildHeartbeat() Heartbeat {
	hb := Heartbeat{Capacity: r.cfg.Capacity, AvailableSlots: r.cfg.AvailableSlots}
	if err := attachHeartbeatPSI(&hb, r.cfg.PSI, r.cfg.Clock); err != nil {
		r.reportPSIError(err)
	}
	_ = attachHeartbeatCachedImages(context.Background(), &hb, r.cfg.CachedImages, msDuration(r.cfg.Policy.HeartbeatIntervalMs))
	return hb
}

// Run executes cfg.Command under the attempt lease. It returns the process
// exit code when completion reached the control plane; cancellation by the
// self-fence is reported as 125 and is intentionally not completed back.
func (r *AttemptRunner) Run(ctx context.Context, attemptID string) (exitCode int, runErr error) {
	hb := r.buildHeartbeat()
	if !r.cfg.DisableHeartbeats {
		if err := r.node.Heartbeat(ctx, hb); err != nil {
			return 1, fmt.Errorf("runtime: initial heartbeat: %w", err)
		}
	}
	att, err := r.node.ClaimLease(ctx, attemptID)
	if err != nil {
		return 1, fmt.Errorf("runtime: claim lease: %w", err)
	}
	fenceEpoch := r.fence.Arm(att.LeaseExpiresAtMs)
	defer r.fence.Disarm()
	if att.CancelRequested {
		return r.completeCancellationBeforeStart(ctx, attemptID, att.FenceToken, fenceEpoch, time.Time{})
	}

	supervisor := r.startLeaseSupervisor(ctx, attemptID, att.FenceToken, hb, fenceEpoch)
	defer supervisor.Stop()

	prepared, err := r.prepareExecutionCommand(ctx, att, supervisor)
	if err != nil {
		return r.handlePreStartFailure(ctx, attemptID, att.FenceToken, supervisor, err, wallClockUsageStartedAtFromError(err))
	}
	var completed bool
	defer cleanupPreparedCommand(prepared.Cleanup, &completed, r.reportCleanupError, &runErr)
	if len(prepared.SecretValues) > 0 {
		r.logbuf.SetRedactor(redact.NewLogRedactor(prepared.SecretValues))
	}
	defer func() {
		r.logbuf.FlushRedactor()
		r.logbuf.SetRedactor(nil)
		cleanupPreparedSecrets(prepared, r.reportCleanupError)
	}()

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	timeout, timeoutTimer, timeoutDeadline, timeoutExpired := newExecutionTimeoutTimer(prepared)
	if timeoutExpired {
		return r.handlePreStartFailure(ctx, attemptID, att.FenceToken, supervisor, errImpactExecutionTimeout, prepared.WallClockUsageStartedAt)
	}
	defer stopExecutionTimeoutTimer(timeoutTimer)
	if code, aborted, err := r.abortBeforeStart(ctx, attemptID, att.FenceToken, supervisor, prepared.WallClockUsageStartedAt); aborted {
		return code, err
	}
	if prepared.Sandbox != nil && prepared.Sandbox.Execute != nil {
		exitCode, completed, runErr = runDirectSandbox(ctx, runCtx, r, cancel, attemptID, att.FenceToken, prepared, supervisor, timeout, timeoutDeadline)
		return exitCode, runErr
	}
	process, err := newValidatedPreparedProcess(runCtx, r, att.IsolationClass, prepared)
	if err != nil {
		return r.handlePreStartFailure(ctx, attemptID, att.FenceToken, supervisor, err, prepared.WallClockUsageStartedAt)
	}
	if code, aborted, err := r.abortBeforeStart(ctx, attemptID, att.FenceToken, supervisor, prepared.WallClockUsageStartedAt); aborted {
		process.pipes.closeFiles()
		return code, err
	}
	if err := process.start(cancel); err != nil {
		return r.handlePreStartFailure(ctx, attemptID, att.FenceToken, supervisor, err, prepared.WallClockUsageStartedAt)
	}
	processDone := make(chan error, 1)
	go func() { processDone <- process.cmd.Wait() }()
	done := make(chan commandWaitResult, 1)
	go func() { done <- r.waitForProcessAndCopies(runCtx, processDone, process.cmd, process.pipes) }()
	result := r.waitForSupervisedCommand(ctx, cancel, done, process.pipes, supervisor, timeout, timeoutDeadline, func() {
		cleanupPreparedSecrets(prepared, r.reportCleanupError)
	})
	exitCode, completed, runErr = r.finishSupervisedExecution(ctx, attemptID, att.FenceToken, prepared, process, supervisor, result)
	return exitCode, runErr
}

func newValidatedPreparedProcess(ctx context.Context, r *AttemptRunner, isolationClass string, prepared PreparedCommand) (*preparedProcess, error) {
	if prepared.Sandbox == nil && !isHostModeIsolationClass(isolationClass) {
		return nil, fmt.Errorf("%w: %q (refusing unsandboxed host execution)", ErrUnsupportedIsolationClass, isolationClass)
	}
	return r.newPreparedProcess(ctx, prepared)
}
