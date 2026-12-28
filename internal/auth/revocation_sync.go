package auth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// RevocationSyncConfig configures startup hydration and background epoch sync
// from Valkey into a process-local RevocationDenylist mirror.
type RevocationSyncConfig struct {
	Store          *ValkeyRevocationStore
	Denylist       *RevocationDenylist
	SyncInterval   time.Duration
	StaleThreshold time.Duration
	Metrics        *RevocationMetrics
	Logger         *slog.Logger
	Now            func() time.Time
}

// RevocationSyncer keeps a local RevocationDenylist synchronized with Valkey
// by polling the single-slot epoch key and refreshing on epoch advances.
type RevocationSyncer struct {
	store          *ValkeyRevocationStore
	denylist       *RevocationDenylist
	syncInterval   time.Duration
	staleThreshold time.Duration
	metrics        *RevocationMetrics
	logger         *slog.Logger
	now            func() time.Time

	mu            sync.Mutex
	hydrated      bool
	lastEpoch     int64
	lastSuccessAt time.Time
	staleAlerted  bool
	started       bool
	closed        bool
	cancel        context.CancelFunc
	wg            sync.WaitGroup
}

// NewRevocationSyncer validates cfg and returns a RevocationSyncer.
func NewRevocationSyncer(cfg RevocationSyncConfig) (*RevocationSyncer, error) {
	if cfg.Store == nil {
		return nil, errors.New("auth: revocation syncer requires a ValkeyRevocationStore")
	}
	if cfg.Denylist == nil {
		return nil, errors.New("auth: revocation syncer requires a RevocationDenylist")
	}
	if cfg.SyncInterval <= 0 {
		return nil, errors.New("auth: revocation sync interval must be positive")
	}
	if cfg.StaleThreshold <= 0 {
		return nil, errors.New("auth: revocation stale threshold must be positive")
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &RevocationSyncer{
		store:          cfg.Store,
		denylist:       cfg.Denylist,
		syncInterval:   cfg.SyncInterval,
		staleThreshold: cfg.StaleThreshold,
		metrics:        cfg.Metrics,
		logger:         cfg.Logger,
		now:            nowFn,
	}, nil
}

// Hydrate loads the full unexpired revocation snapshot from Valkey into the
// local mirror. Callers should invoke Hydrate before marking the server ready.
func (s *RevocationSyncer) Hydrate(ctx context.Context) error {
	if s == nil {
		return errors.New("auth: nil revocation syncer")
	}
	snap, err := s.store.Snapshot(ctx)
	if err != nil {
		s.recordError(ctx, err)
		return err
	}
	s.applySnapshot(snap)
	return nil
}

// SyncOnce checks the Valkey revocation epoch and refreshes the local mirror
// whenever the epoch has changed or initial hydration has not yet completed.
func (s *RevocationSyncer) SyncOnce(ctx context.Context) error {
	if s == nil {
		return errors.New("auth: nil revocation syncer")
	}
	epoch, err := s.store.Epoch(ctx)
	if err != nil {
		s.recordError(ctx, err)
		return err
	}
	s.mu.Lock()
	needsRefresh := !s.hydrated || epoch != s.lastEpoch
	s.mu.Unlock()

	if needsRefresh {
		snap, snapErr := s.store.Snapshot(ctx)
		if snapErr != nil {
			s.recordError(ctx, snapErr)
			return snapErr
		}
		s.applySnapshot(snap)
		return nil
	}

	now := s.now()
	s.mu.Lock()
	s.lastSuccessAt = now
	s.staleAlerted = false
	s.mu.Unlock()
	s.metrics.RecordSyncSuccess(epoch, s.denylist.Len(), false, now)
	return nil
}

// Hydrated reports whether initial Valkey hydration has succeeded.
func (s *RevocationSyncer) Hydrated() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hydrated
}

// IsStale reports whether background sync has failed past StaleThreshold.
func (s *RevocationSyncer) IsStale() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.isStaleLocked(s.now())
}

// Start launches the background epoch-polling loop. Calling Start more than once
// or after Close is a no-op.
func (s *RevocationSyncer) Start(parent context.Context) {
	if s == nil {
		return
	}
	if parent == nil {
		parent = context.Background()
	}
	s.mu.Lock()
	if s.started || s.closed {
		s.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(parent)
	s.started = true
	s.cancel = cancel
	s.wg.Add(1)
	s.mu.Unlock()

	go s.runLoop(ctx)
}

// Close stops the background sync loop and waits for its goroutine to exit.
func (s *RevocationSyncer) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	s.closed = true
	cancel := s.cancel
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	s.wg.Wait()
	return nil
}

func (s *RevocationSyncer) runLoop(ctx context.Context) {
	defer s.wg.Done()
	ticker := time.NewTicker(s.syncInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if ctx.Err() != nil {
				return
			}
			_ = s.SyncOnce(ctx)
		}
	}
}

func (s *RevocationSyncer) applySnapshot(snap RevocationSnapshot) {
	s.denylist.ReplaceSnapshot(snap)
	now := s.now()
	s.mu.Lock()
	s.hydrated = true
	s.lastEpoch = snap.Epoch
	s.lastSuccessAt = now
	s.staleAlerted = false
	s.mu.Unlock()
	s.metrics.RecordSyncSuccess(snap.Epoch, s.denylist.Len(), true, now)
}

func (s *RevocationSyncer) recordError(ctx context.Context, err error) {
	now := s.now()
	s.mu.Lock()
	stale := s.isStaleLocked(now)
	shouldAlert := stale && !s.staleAlerted
	if shouldAlert {
		s.staleAlerted = true
	}
	lastSuccess := s.lastSuccessAt
	s.mu.Unlock()

	s.metrics.RecordSyncError(stale)
	if s.logger == nil {
		return
	}
	if shouldAlert {
		s.logger.LogAttrs(ctx, slog.LevelError, "revocation mirror sync stale beyond threshold",
			slog.String("error", err.Error()),
			slog.Duration("stale_threshold", s.staleThreshold),
			slog.Time("last_success_at", lastSuccess),
		)
		return
	}
	s.logger.LogAttrs(ctx, slog.LevelWarn, "revocation mirror sync failed",
		slog.String("error", err.Error()),
		slog.Bool("stale", stale),
	)
}

func (s *RevocationSyncer) isStaleLocked(now time.Time) bool {
	if s.lastSuccessAt.IsZero() {
		return true
	}
	return now.Sub(s.lastSuccessAt) > s.staleThreshold
}

// ReadinessErr returns a non-nil error if the mirror has not yet completed
// initial hydration or has gone stale past StaleThreshold.
func (s *RevocationSyncer) ReadinessErr() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	hydrated := s.hydrated
	stale := s.isStaleLocked(s.now())
	s.mu.Unlock()
	if !hydrated {
		return fmt.Errorf("auth: revocation mirror not yet hydrated from Valkey")
	}
	if stale {
		return fmt.Errorf("auth: revocation mirror sync stale beyond threshold (%s)", s.staleThreshold)
	}
	return nil
}
