package scheduler

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// LeaseKey is the singleton worker lease key held by the active scheduler replica.
const LeaseKey = "worker:control:scheduler"

// Runner is the minimal Control Plane surface required by the leader-elected
// scheduler worker; *control.Service implements it directly.
type Runner interface {
	AcquireWorkerLease(ctx context.Context, key, holderID string, ttlMS int64) (domain.ExclusiveLease, int64, error)
	RenewWorkerLease(ctx context.Context, id string, opts controlsvc.MutateOptions, ttlMS int64) (domain.ExclusiveLease, int64, error)
	ReleaseWorkerLease(ctx context.Context, id string, opts controlsvc.MutateOptions) error
	RunScheduleTick(ctx context.Context, batchSize int) (controlsvc.ScheduleTickReport, error)
}

// Config configures one leader-elected scheduler worker replica.
type Config struct {
	HolderID    string
	LeaseWindow time.Duration
	BatchSize   int
	Logger      *slog.Logger
}

// Worker coordinates singleton leadership for worker:control:scheduler and
// executes due schedule ticks only while holding a valid fenced lease.
type Worker struct {
	runner Runner
	cfg    Config

	mu      sync.Mutex
	leaseID string
	rev     int64
}

// NewWorker validates cfg and returns a leader-elected scheduler Worker.
func NewWorker(runner Runner, cfg Config) (*Worker, error) {
	if runner == nil {
		return nil, fmt.Errorf("scheduler: runner is required")
	}
	if cfg.HolderID == "" {
		return nil, fmt.Errorf("scheduler: holder_id is required")
	}
	if cfg.LeaseWindow < time.Millisecond {
		return nil, fmt.Errorf("scheduler: lease window must be >= 1ms")
	}
	if cfg.BatchSize < 1 {
		return nil, fmt.Errorf("scheduler: batch size must be >= 1")
	}
	return &Worker{runner: runner, cfg: cfg}, nil
}

// Tick attempts to renew or acquire worker:control:scheduler and, if this
// replica holds leadership, executes one RunScheduleTick pass.
func (w *Worker) Tick(ctx context.Context) (controlsvc.ScheduleTickReport, bool, error) {
	if !w.ensureLeadership(ctx) {
		return controlsvc.ScheduleTickReport{}, false, nil
	}
	report, err := w.runner.RunScheduleTick(ctx, w.cfg.BatchSize)
	return report, true, err
}

func (w *Worker) ensureLeadership(ctx context.Context) bool {
	ttlMS := w.cfg.LeaseWindow.Milliseconds()
	w.mu.Lock()
	leaseID := w.leaseID
	rev := w.rev
	w.mu.Unlock()

	if leaseID != "" {
		ifMatch := domain.ETag(rev)
		updated, newRev, err := w.runner.RenewWorkerLease(ctx, leaseID, controlsvc.MutateOptions{
			Precondition: controlsvc.Precondition{IfMatch: &ifMatch},
		}, ttlMS)
		if err == nil {
			w.mu.Lock()
			w.leaseID = updated.ID
			w.rev = newRev
			w.mu.Unlock()
			return true
		}
		if !isLeaseLost(err) {
			if w.cfg.Logger != nil {
				w.cfg.Logger.Warn("scheduler worker lease renewal failed transiently; preserving lease handle", "holder_id", w.cfg.HolderID, "error", err)
			}
			return false
		}
		w.mu.Lock()
		w.leaseID = ""
		w.rev = 0
		w.mu.Unlock()
		if w.cfg.Logger != nil {
			w.cfg.Logger.Warn("scheduler worker lease lost; retrying acquisition", "holder_id", w.cfg.HolderID, "error", err)
		}
	}

	acquired, newRev, err := w.runner.AcquireWorkerLease(ctx, LeaseKey, w.cfg.HolderID, ttlMS)
	if err != nil {
		if !isLeaseContention(err) && w.cfg.Logger != nil {
			w.cfg.Logger.Warn("scheduler worker lease acquire failed", "holder_id", w.cfg.HolderID, "error", err)
		}
		return false
	}
	w.mu.Lock()
	w.leaseID = acquired.ID
	w.rev = newRev
	w.mu.Unlock()
	return true
}

// Release relinquishes the held scheduler lease on graceful shutdown.
func (w *Worker) Release(ctx context.Context) error {
	w.mu.Lock()
	leaseID := w.leaseID
	rev := w.rev
	w.leaseID = ""
	w.rev = 0
	w.mu.Unlock()

	if leaseID == "" {
		return nil
	}
	ifMatch := domain.ETag(rev)
	return w.runner.ReleaseWorkerLease(ctx, leaseID, controlsvc.MutateOptions{
		Precondition: controlsvc.Precondition{IfMatch: &ifMatch},
	})
}

func isLeaseContention(err error) bool {
	ce, ok := controlsvc.AsControlError(err)
	if !ok {
		return false
	}
	return ce.Code == controlsvc.ErrCodeStateConflict || ce.Code == controlsvc.ErrCodeFenceMismatch
}

func isLeaseLost(err error) bool {
	ce, ok := controlsvc.AsControlError(err)
	if !ok {
		return false
	}
	switch ce.Code {
	case controlsvc.ErrCodeNotFound,
		controlsvc.ErrCodePreconditionFailed,
		controlsvc.ErrCodeFenceMismatch,
		controlsvc.ErrCodeLeaseExpired,
		controlsvc.ErrCodeStateConflict,
		controlsvc.ErrCodeForbidden:
		return true
	default:
		return false
	}
}
