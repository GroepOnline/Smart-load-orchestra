package auth

import (
	"context"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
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

type revocationSyncGate struct {
	mu sync.Mutex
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

	syncGate      revocationSyncGate
	mu            sync.Mutex
	hydrated      bool
	lastEpoch     int64
	lastStreamID  string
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
		nowFn = clock.Now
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
	s.syncGate.mu.Lock()
	defer s.syncGate.mu.Unlock()
	snap, err := s.store.Snapshot(ctx)
	if err != nil {
		s.recordError(ctx, err)
		return err
	}
	s.applySnapshot(snap, false)
	return nil
}

// SyncOnce checks the Valkey revocation epoch and applies incremental stream
// deltas when the epoch advances, falling back to a full Snapshot only on cold
// start, epoch reset, stream gap, or pre-stream rolling-upgrade writes.
func (s *RevocationSyncer) SyncOnce(ctx context.Context) error {
	if s == nil {
		return errors.New("auth: nil revocation syncer")
	}
	s.syncGate.mu.Lock()
	defer s.syncGate.mu.Unlock()
	epoch, err := s.store.Epoch(ctx)
	if err != nil {
		s.recordError(ctx, err)
		return err
	}
	s.mu.Lock()
	hydrated := s.hydrated
	lastEpoch := s.lastEpoch
	lastStreamID := s.lastStreamID
	s.mu.Unlock()

	if !hydrated {
		return s.refreshSnapshot(ctx, false)
	}
	if epoch == lastEpoch {
		now := s.now()
		s.mu.Lock()
		s.lastSuccessAt = now
		s.staleAlerted = false
		s.mu.Unlock()
		s.metrics.RecordSyncSuccess(epoch, s.denylist.Len(), false, now)
		return nil
	}
	if epoch < lastEpoch || lastStreamID == "" {
		return s.refreshSnapshot(ctx, true)
	}
	return s.syncDeltaOrFallback(ctx, lastEpoch, lastStreamID, epoch)
}

func (s *RevocationSyncer) syncDeltaOrFallback(ctx context.Context, lastEpoch int64, lastStreamID string, targetEpoch int64) error {
	const maxDeltaPages = 32
	cursor := lastStreamID
	appliedEpoch := lastEpoch

	for range maxDeltaPages {
		events, nextID, gap, err := s.store.ReadChanges(ctx, cursor, defaultRevocationDeltaBatch)
		if err != nil {
			if appliedEpoch > lastEpoch {
				s.mu.Lock()
				if appliedEpoch > s.lastEpoch {
					s.lastEpoch = appliedEpoch
					s.lastStreamID = cursor
				}
				s.mu.Unlock()
			}
			s.recordError(ctx, err)
			return err
		}
		if gap || len(events) == 0 {
			break
		}
		if events[0].Epoch != appliedEpoch+1 {
			break
		}
		s.denylist.ApplyDelta(events)
		cursor = nextID
		appliedEpoch = events[len(events)-1].Epoch
		if appliedEpoch >= targetEpoch || len(events) < defaultRevocationDeltaBatch {
			break
		}
	}

	if appliedEpoch < targetEpoch {
		return s.refreshSnapshot(ctx, true)
	}

	now := s.now()
	s.mu.Lock()
	if appliedEpoch >= s.lastEpoch {
		s.lastEpoch = appliedEpoch
		s.lastStreamID = cursor
	}
	s.lastSuccessAt = now
	s.staleAlerted = false
	s.mu.Unlock()
	s.metrics.RecordDeltaSyncSuccess(appliedEpoch, s.denylist.Len(), now)
	return nil
}

func (s *RevocationSyncer) refreshSnapshot(ctx context.Context, fallback bool) error {
	snap, err := s.store.Snapshot(ctx)
	if err != nil {
		s.recordError(ctx, err)
		return err
	}
	s.applySnapshot(snap, fallback)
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

func (s *RevocationSyncer) applySnapshot(snap RevocationSnapshot, fallback bool) {
	s.denylist.ReplaceSnapshot(snap)
	streamID := snap.StreamID
	if streamID == "" {
		streamID = revocationStreamZeroID
	}
	now := s.now()
	s.mu.Lock()
	s.hydrated = true
	s.lastEpoch = snap.Epoch
	s.lastStreamID = streamID
	s.lastSuccessAt = now
	s.staleAlerted = false
	s.mu.Unlock()
	if fallback {
		s.metrics.RecordSnapshotFallback()
	}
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
