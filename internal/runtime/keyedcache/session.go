package keyedcache

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

var MatchExact = "exact"

// Wire DTOs mirror the Plane 2 keyed-cache HTTP endpoints without importing
// server-side packages (keeping edge binaries free of redisstore).
type ResolveRequest struct {
	Key         string   `json:"key"`
	RestoreKeys []string `json:"restore_keys,omitempty"`
}

type ResolveResponse struct {
	Hit        bool              `json:"hit"`
	MatchType  string            `json:"match_type,omitempty"`
	MatchedKey string            `json:"matched_key,omitempty"`
	SHA256     string            `json:"sha256,omitempty"`
	SizeBytes  int64             `json:"size_bytes,omitempty"`
	URL        string            `json:"url,omitempty"`
	Headers    map[string]string `json:"headers,omitempty"`
	ExpiresAt  *time.Time        `json:"expires_at,omitempty"`
}

type SaveRequest struct {
	Key       string `json:"key"`
	SHA256    string `json:"sha256"`
	SizeBytes int64  `json:"size_bytes"`
}

type SaveResponse struct {
	Key       string            `json:"key"`
	URL       string            `json:"url"`
	Headers   map[string]string `json:"headers,omitempty"`
	ExpiresAt time.Time         `json:"expires_at"`
}

type CommitRequest struct {
	Key       string `json:"key"`
	SHA256    string `json:"sha256"`
	SizeBytes int64  `json:"size_bytes"`
}

type CommitResponse struct {
	Key         string    `json:"key"`
	SHA256      string    `json:"sha256"`
	SizeBytes   int64     `json:"size_bytes"`
	CommittedAt time.Time `json:"committed_at"`
}

// Plane is the Plane 2 RPC surface for resolving, presigning, and committing
// remote keyed dependency cache archives.
type Plane interface {
	ResolveKeyedCache(ctx context.Context, attemptID string, fenceToken int64, req ResolveRequest) (ResolveResponse, error)
	SaveKeyedCache(ctx context.Context, attemptID string, fenceToken int64, req SaveRequest) (SaveResponse, error)
	CommitKeyedCache(ctx context.Context, attemptID string, fenceToken int64, req CommitRequest) (CommitResponse, error)
}

// TransferClient executes presigned GET/PUT object transfers for keyed caches.
type TransferClient interface {
	DownloadKeyedCache(ctx context.Context, rawURL string, headers map[string]string, dst io.Writer) (int64, error)
	UploadKeyedCache(ctx context.Context, rawURL string, headers map[string]string, body io.Reader, sizeBytes int64) error
}

// Provider is implemented by *runtime.NodeClient to expose keyed-cache RPCs.
type Provider interface {
	KeyedCacheClient() (Plane, TransferClient)
}

// HTTPDoer executes an outbound HTTP request (implemented by *http.Client).
type HTTPDoer interface {
	Do(*http.Request) (*http.Response, error)
}

// DoFunc matches NodeClient.do for authenticated Plane 2 JSON POST calls.
type DoFunc func(ctx context.Context, method, path string, req, resp any, wantStatus int, fence *int64) error

type nodePlane struct {
	do          DoFunc
	client      HTTPDoer
	timeout     time.Duration
	maxResponse int64
}

// NewNodePlane builds a Plane + TransferClient backed by NodeClient's transport.
func NewNodePlane(do DoFunc, client HTTPDoer, timeout time.Duration, maxResponse int64) (Plane, TransferClient) {
	p := &nodePlane{do: do, client: client, timeout: timeout, maxResponse: maxResponse}
	return p, p
}

func (n *nodePlane) ResolveKeyedCache(ctx context.Context, attemptID string, fenceToken int64, req ResolveRequest) (ResolveResponse, error) {
	var out ResolveResponse
	if err := n.do(ctx, http.MethodPost, "/v1/node/attempts/"+attemptID+"/cache/keyed/resolve", req, &out, http.StatusOK, &fenceToken); err != nil {
		return ResolveResponse{}, err
	}
	return out, nil
}

func (n *nodePlane) SaveKeyedCache(ctx context.Context, attemptID string, fenceToken int64, req SaveRequest) (SaveResponse, error) {
	var out SaveResponse
	if err := n.do(ctx, http.MethodPost, "/v1/node/attempts/"+attemptID+"/cache/keyed/save", req, &out, http.StatusOK, &fenceToken); err != nil {
		return SaveResponse{}, err
	}
	return out, nil
}

func (n *nodePlane) CommitKeyedCache(ctx context.Context, attemptID string, fenceToken int64, req CommitRequest) (CommitResponse, error) {
	var out CommitResponse
	if err := n.do(ctx, http.MethodPost, "/v1/node/attempts/"+attemptID+"/cache/keyed/commit", req, &out, http.StatusOK, &fenceToken); err != nil {
		return CommitResponse{}, err
	}
	return out, nil
}

func (n *nodePlane) DownloadKeyedCache(ctx context.Context, rawURL string, headers map[string]string, dst io.Writer) (int64, error) {
	reqCtx, cancel := context.WithTimeout(ctx, n.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, rawURL, nil)
	if err != nil {
		return 0, fmt.Errorf("keyedcache: build GET: %w", err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	res, err := n.client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("keyedcache: download: %w", err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, n.maxResponse))
		return 0, fmt.Errorf("keyedcache: download returned HTTP %d", res.StatusCode)
	}
	return io.Copy(dst, io.LimitReader(res.Body, DefaultMaxArchiveBytes+1))
}

func (n *nodePlane) UploadKeyedCache(ctx context.Context, rawURL string, headers map[string]string, body io.Reader, sizeBytes int64) error {
	reqCtx, cancel := context.WithTimeout(ctx, n.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPut, rawURL, body)
	if err != nil {
		return fmt.Errorf("keyedcache: build PUT: %w", err)
	}
	req.ContentLength = sizeBytes
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	res, err := n.client.Do(req)
	if err != nil {
		return fmt.Errorf("keyedcache: upload: %w", err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, n.maxResponse))
		return fmt.Errorf("keyedcache: upload returned HTTP %d", res.StatusCode)
	}
	return nil
}

func newDefaultTransfer(timeout time.Duration) (TransferClient, error) {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	client, err := httpclient.New("runner", "v1", httpclient.WithoutCircuitBreaker())
	if err != nil {
		return nil, fmt.Errorf("keyedcache: build http client: %w", err)
	}
	client.Timeout = timeout
	return &nodePlane{client: client, timeout: timeout, maxResponse: 4096}, nil
}

func policyDisablesReuse(policy string) bool {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case "none", "disabled", "off", "bypass":
		return true
	default:
		return false
	}
}

// Config configures one attempt's keyed cache restore/save session.
type Config struct {
	Plane        any
	AttemptID    string
	FenceToken   int64
	WorkspaceDir string
	CachePolicy  string
	CacheMode    string
	TrustTier    string
	HasCache     bool
	Entries      []domain.ImpactCacheEntry
	Timeout      time.Duration
	Logger       *slog.Logger
}

type entryState struct {
	entry    domain.ImpactCacheEntry
	exactHit bool
}

// Session tracks pre-launch restore results and executes post-exit saves.
type Session struct {
	plane        Plane
	transfer     TransferClient
	attemptID    string
	fenceToken   int64
	workspaceDir string
	readOnly     bool
	timeout      time.Duration
	logger       *slog.Logger
	entries      []entryState
	stats        domain.AttemptCacheTelemetry
}

// Restore resolves, downloads, SHA-256 verifies, and extracts declared cache
// entries before workload launch.
func Restore(ctx context.Context, cfg Config) (*Session, error) {
	if len(cfg.Entries) == 0 || !cfg.HasCache || policyDisablesReuse(cfg.CachePolicy) {
		return nil, nil
	}
	plane, transfer, err := resolveClients(cfg.Plane, cfg.Timeout)
	if err != nil || plane == nil {
		return nil, err
	}
	readOnly := strings.EqualFold(strings.TrimSpace(cfg.CacheMode), "read_only") || !domain.IsTrustedTier(cfg.TrustTier)
	sess := &Session{
		plane:        plane,
		transfer:     transfer,
		attemptID:    cfg.AttemptID,
		fenceToken:   cfg.FenceToken,
		workspaceDir: cfg.WorkspaceDir,
		readOnly:     readOnly,
		timeout:      cfg.Timeout,
		logger:       cfg.Logger,
		entries:      make([]entryState, len(cfg.Entries)),
	}
	for i, entry := range cfg.Entries {
		sess.entries[i] = entryState{entry: entry}
		if err := sess.restoreEntry(ctx, i); err != nil {
			if errors.Is(err, ErrDigestMismatch) || errors.Is(err, ErrUnsafeEntry) || entry.FailurePolicy == domain.CacheFailurePolicyFail {
				return nil, err
			}
			sess.logWarn("keyed cache restore skipped", "key", entry.Key, "error", err)
		}
	}
	return sess, nil
}

func resolveClients(raw any, timeout time.Duration) (Plane, TransferClient, error) {
	if prov, ok := raw.(Provider); ok {
		p, tr := prov.KeyedCacheClient()
		return p, tr, nil
	}
	plane, ok := raw.(Plane)
	if !ok {
		return nil, nil, nil
	}
	transfer, ok := raw.(TransferClient)
	if !ok {
		var err error
		transfer, err = newDefaultTransfer(timeout)
		if err != nil {
			return nil, nil, err
		}
	}
	return plane, transfer, nil
}

func (s *Session) restoreEntry(ctx context.Context, idx int) error {
	entry := s.entries[idx].entry
	started := clock.Now()
	resp, err := s.plane.ResolveKeyedCache(ctx, s.attemptID, s.fenceToken, ResolveRequest{
		Key:         entry.Key,
		RestoreKeys: entry.RestoreKeys,
	})
	s.stats.RemoteLatencyMS += max(clock.Now().Sub(started).Milliseconds(), 0)
	if err != nil {
		s.stats.Misses++
		s.stats.RemoteMisses++
		return fmt.Errorf("keyedcache: resolve %q: %w", entry.Key, err)
	}
	if !resp.Hit {
		s.stats.Misses++
		s.stats.RemoteMisses++
		return nil
	}
	tmpFile, err := os.CreateTemp("", "slo-keyed-restore-*.tar.gz")
	if err != nil {
		return err
	}
	tmpPath := tmpFile.Name()
	defer func() { _ = os.Remove(tmpPath) }()

	dlStart := clock.Now()
	n, dlErr := s.transfer.DownloadKeyedCache(ctx, resp.URL, resp.Headers, tmpFile)
	closeErr := tmpFile.Close()
	s.stats.RemoteLatencyMS += max(clock.Now().Sub(dlStart).Milliseconds(), 0)
	if dlErr != nil {
		s.stats.Misses++
		s.stats.RemoteMisses++
		return fmt.Errorf("keyedcache: download %q: %w", resp.MatchedKey, dlErr)
	}
	if closeErr != nil {
		return closeErr
	}
	if _, err := ExtractArchive(ctx, s.workspaceDir, tmpPath, resp.SHA256, DefaultMaxEntries, DefaultMaxArchiveBytes); err != nil {
		return err
	}
	s.stats.Hits++
	s.stats.RemoteHits++
	s.stats.RemoteDownloadBytes += n
	if resp.MatchType == MatchExact {
		s.entries[idx].exactHit = true
	}
	return nil
}

// SaveAll archives, uploads, and commits any exact-key miss entries for
// trusted writable attempts, returning combined keyed cache telemetry.
func (s *Session) SaveAll() *domain.AttemptCacheTelemetry {
	if s == nil {
		return nil
	}
	if !s.readOnly {
		ctx, cancel := context.WithTimeout(context.Background(), max(s.timeout, 30*time.Second))
		defer cancel()
		for i := range s.entries {
			if s.entries[i].exactHit {
				continue
			}
			if err := s.saveEntry(ctx, s.entries[i].entry); err != nil {
				s.logWarn("keyed cache save skipped", "key", s.entries[i].entry.Key, "error", err)
			}
		}
	}
	out := s.stats
	return &out
}

func (s *Session) saveEntry(ctx context.Context, entry domain.ImpactCacheEntry) error {
	tmpDir, err := os.MkdirTemp("", "slo-keyed-save-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()
	archivePath := filepath.Join(tmpDir, "cache.tar.gz")

	shaHex, sizeBytes, fileCount, err := CreateArchive(ctx, s.workspaceDir, entry.Paths, archivePath, DefaultMaxEntries, DefaultMaxArchiveBytes)
	if err != nil || fileCount == 0 {
		return err
	}
	started := clock.Now()
	presigned, err := s.plane.SaveKeyedCache(ctx, s.attemptID, s.fenceToken, SaveRequest{
		Key:       entry.Key,
		SHA256:    shaHex,
		SizeBytes: sizeBytes,
	})
	if err != nil {
		s.stats.RemoteLatencyMS += max(clock.Now().Sub(started).Milliseconds(), 0)
		return err
	}
	f, err := os.Open(archivePath) //nolint:gosec // runner-owned temp archive
	if err != nil {
		return err
	}
	uploadErr := s.transfer.UploadKeyedCache(ctx, presigned.URL, presigned.Headers, f, sizeBytes)
	_ = f.Close()
	if uploadErr != nil {
		s.stats.RemoteLatencyMS += max(clock.Now().Sub(started).Milliseconds(), 0)
		return uploadErr
	}
	if _, err := s.plane.CommitKeyedCache(ctx, s.attemptID, s.fenceToken, CommitRequest{
		Key:       entry.Key,
		SHA256:    shaHex,
		SizeBytes: sizeBytes,
	}); err != nil {
		s.stats.RemoteLatencyMS += max(clock.Now().Sub(started).Milliseconds(), 0)
		return err
	}
	s.stats.RemoteLatencyMS += max(clock.Now().Sub(started).Milliseconds(), 0)
	s.stats.RemoteUploadBytes += sizeBytes
	return nil
}

func (s *Session) logWarn(msg string, args ...any) {
	if s.logger != nil {
		s.logger.Warn(msg, args...)
	}
}

// MergeTelemetry combines two AttemptCacheTelemetry records without losing
// either GOCACHEPROG or keyed-cache counters.
func MergeTelemetry(a, b *domain.AttemptCacheTelemetry) *domain.AttemptCacheTelemetry {
	if a == nil && b == nil {
		return nil
	}
	out := &domain.AttemptCacheTelemetry{}
	for _, src := range []*domain.AttemptCacheTelemetry{a, b} {
		if src == nil {
			continue
		}
		out.Hits += src.Hits
		out.Misses += src.Misses
		out.RemoteHits += src.RemoteHits
		out.RemoteMisses += src.RemoteMisses
		out.RemoteDownloadBytes += src.RemoteDownloadBytes
		out.RemoteUploadBytes += src.RemoteUploadBytes
		out.RemoteLatencyMS += src.RemoteLatencyMS
	}
	return out
}

// ComposeFinalize chains keyed-cache post-exit saves with any existing
// FinalizeCache hook (such as GOCACHEPROG).
func ComposeFinalize(base func() *domain.AttemptCacheTelemetry, keyed *Session) func() *domain.AttemptCacheTelemetry {
	if base == nil && keyed == nil {
		return nil
	}
	return func() *domain.AttemptCacheTelemetry {
		var baseStats, keyedStats *domain.AttemptCacheTelemetry
		if keyed != nil {
			keyedStats = keyed.SaveAll()
		}
		if base != nil {
			baseStats = base()
		}
		return MergeTelemetry(baseStats, keyedStats)
	}
}

// RestoreAndCompose restores keyed caches for an attempt and composes their
// post-exit save hook onto baseFinalize.
func RestoreAndCompose(ctx context.Context, cfg Config, baseFinalize func() *domain.AttemptCacheTelemetry) (func() *domain.AttemptCacheTelemetry, error) {
	sess, err := Restore(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return ComposeFinalize(baseFinalize, sess), nil
}
