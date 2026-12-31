package observability

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strings"

	"github.com/getsentry/sentry-go"
)

// ContextWithWorkerHub clones the tracker's Sentry hub onto ctx with the
// worker name tag so background goroutines have isolated breadcrumbs and panic
// recovery scopes. Returns (ctx, nil) when tracker is nil.
func (t *ErrorTracker) ContextWithWorkerHub(ctx context.Context, workerName string) (context.Context, *sentry.Hub) {
	if ctx == nil {
		ctx = context.Background()
	}
	if t == nil || t.hub == nil {
		return ctx, nil
	}
	name := strings.TrimSpace(workerName)
	if name == "" {
		name = "worker"
	}
	hub := t.hub.Clone()
	hub.ConfigureScope(func(scope *sentry.Scope) {
		scope.SetLevel(sentry.LevelError)
		scope.SetTag("worker", name)
		if span := SpanFromContext(ctx); span != nil {
			scope.SetTag("trace_id", span.TraceID())
		}
	})
	return sentry.SetHubOnContext(ctx, hub), hub
}

// RunWorker executes fn with a cloned Sentry hub (when tracker is non-nil) and
// panic recovery. Any panic is logged via logger with scrubbed message and
// stack trace and reported on the worker's Sentry hub without crashing the
// process.
func RunWorker(ctx context.Context, tracker *ErrorTracker, logger *slog.Logger, workerName string, fn func(context.Context)) {
	if fn == nil {
		return
	}
	_ = RunWorkerErr(ctx, tracker, logger, workerName, func(workerCtx context.Context) error {
		fn(workerCtx)
		return nil
	})
}

// RunWorkerErr executes fn with a cloned Sentry hub and panic recovery.
// Panics are recovered, logged via logger, captured on Sentry, and returned as
// an error. Non-cancellation errors returned by fn are also captured on the
// worker's Sentry hub.
func RunWorkerErr(ctx context.Context, tracker *ErrorTracker, logger *slog.Logger, workerName string, fn func(context.Context) error) (err error) {
	if fn == nil {
		return nil
	}
	name := strings.TrimSpace(workerName)
	if name == "" {
		name = "worker"
	}
	workerCtx, hub := tracker.ContextWithWorkerHub(ctx, name)
	AddBreadcrumb(workerCtx, "worker", "worker started", map[string]any{"worker": name})

	defer func() {
		if recovered := recover(); recovered != nil {
			scrubbedPanic := ScrubString(fmt.Sprint(recovered))
			scrubbedStack := ScrubString(string(debug.Stack()))
			if logger != nil {
				logger.LogAttrs(workerCtx, slog.LevelError, "background worker panicked",
					slog.String("worker", name),
					slog.String("panic", scrubbedPanic),
					slog.String("stack", scrubbedStack),
				)
			}
			if hub != nil {
				hub.RecoverWithContext(workerCtx, scrubbedPanic)
			}
			err = fmt.Errorf("worker %s panicked: %s", name, scrubbedPanic)
		}
	}()

	err = fn(workerCtx)
	if err != nil && !errors.Is(err, context.Canceled) {
		CaptureError(workerCtx, err)
	}
	return err
}

// RunTracedWorker starts a span for spanName, executes fn inside RunWorkerErr
// with panic recovery and Sentry hub scoping, and finishes the span with 200
// on success or 500 on error.
func (r *Runtime) RunTracedWorker(ctx context.Context, workerName, spanName string, fn func(context.Context) error) error {
	spanCtx, finish := r.StartSpan(ctx, spanName)
	var tracker *ErrorTracker
	var logger *slog.Logger
	if r != nil {
		tracker, logger = r.Tracker, r.Logger
	}
	err := RunWorkerErr(spanCtx, tracker, logger, workerName, fn)
	if err != nil {
		finish(http.StatusInternalServerError)
		return err
	}
	finish(http.StatusOK)
	return nil
}
