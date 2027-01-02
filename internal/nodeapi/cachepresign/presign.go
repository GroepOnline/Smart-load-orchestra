package cachepresign

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"net/http"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	nodehttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/node"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
)

const maxCachePresignBatchItems = 64

// AttemptCacheConfig carries non-secret resolved remote build cache metadata
// returned to the current attempt holder in GetAttemptJob.
type AttemptCacheConfig struct {
	CacheStoreID  string `json:"cache_store_id"`
	PresignTTLSec int64  `json:"presign_ttl_sec"`
	PartSizeBytes int64  `json:"part_size_bytes"`
	Mode          string `json:"mode"`
}

// CachePresignItem identifies one remote cache key and HTTP method to presign.
type CachePresignItem struct {
	Key       string `json:"key"`
	Method    string `json:"method"`
	SHA256    string `json:"sha256,omitempty"`
	SizeBytes *int64 `json:"size_bytes,omitempty"`
}

// PresignedCacheItem is one minted time-bounded URL for a remote cache object.
type PresignedCacheItem struct {
	Key       string            `json:"key"`
	Method    string            `json:"method"`
	URL       string            `json:"url"`
	ExpiresAt time.Time         `json:"expires_at"`
	Headers   map[string]string `json:"headers,omitempty"`
}

// CachePresignBatchResponse is the JSON payload returned by PresignCacheBatch.
type CachePresignBatchResponse struct {
	CacheStoreID string               `json:"cache_store_id"`
	Items        []PresignedCacheItem `json:"items"`
}

// CachePresignBatchInput carries the server-resolved CacheStore and tenant/tier
// isolation context for minting a batch of remote cache presigned URLs.
type CachePresignBatchInput struct {
	AttemptID  string
	JobID      string
	TenantID   string
	TrustTier  string
	CacheStore domain.CacheStore
	Items      []CachePresignItem
}

// CachePresigner dynamically mints trust-tier-scoped presigned URLs for a
// resolved CacheStore entity.
type CachePresigner interface {
	PresignCacheBatch(ctx context.Context, req CachePresignBatchInput) ([]PresignedCacheItem, error)
}

// ErrorSentinels maps cachepresign failures onto caller-owned HTTP error sentinels.
type ErrorSentinels struct {
	Unprocessable error
	Forbidden     error
	NotFound      error
	Conflict      error
}

// ItemsFromHTTP converts generated OpenAPI cache presign items into domain items.
func ItemsFromHTTP(src []nodehttp.CachePresignItem) []CachePresignItem {
	items := make([]CachePresignItem, len(src))
	for i, item := range src {
		sha := ""
		if item.Sha256 != nil {
			sha = *item.Sha256
		}
		items[i] = CachePresignItem{
			Key:       item.Key,
			Method:    string(item.Method),
			SHA256:    sha,
			SizeBytes: item.SizeBytes,
		}
	}
	return items
}

// DecodeCacheTelemetry converts generated HTTP cache telemetry into domain form.
func DecodeCacheTelemetry(in *nodehttp.AttemptCacheTelemetry) *domain.AttemptCacheTelemetry {
	if in == nil {
		return nil
	}
	val := func(p *int64) int64 {
		if p == nil {
			return 0
		}
		return *p
	}
	return &domain.AttemptCacheTelemetry{
		Hits:                val(in.Hits),
		Misses:              val(in.Misses),
		RemoteHits:          val(in.RemoteHits),
		RemoteMisses:        val(in.RemoteMisses),
		RemoteDownloadBytes: val(in.RemoteDownloadBytes),
		RemoteUploadBytes:   val(in.RemoteUploadBytes),
		RemoteLatencyMS:     val(in.RemoteLatencyMs),
	}
}

// EncodeOptionalCacheTelemetry marshals optional AttemptCacheTelemetry for Valkey storage.
func EncodeOptionalCacheTelemetry(ct *domain.AttemptCacheTelemetry) (string, error) {
	if ct == nil {
		return "", nil
	}
	encoded, err := json.Marshal(*ct)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

// ParseAttemptCacheTelemetry decodes and validates a stored cache_telemetry JSON field.
func ParseAttemptCacheTelemetry(raw, attemptID string) (*domain.AttemptCacheTelemetry, error) {
	if raw == "" {
		return nil, nil
	}
	var ct domain.AttemptCacheTelemetry
	if err := json.Unmarshal([]byte(raw), &ct); err != nil {
		return nil, fmt.Errorf("nodeapi: attempt %q has invalid cache telemetry: %w", attemptID, err)
	}
	if err := ct.Validate(domain.KindAttempt); err != nil {
		return nil, fmt.Errorf("nodeapi: attempt %q has invalid cache telemetry: %w", attemptID, err)
	}
	return &ct, nil
}

// CacheTelemetryEventMap formats AttemptCacheTelemetry for terminal attempt events.
func CacheTelemetryEventMap(ct *domain.AttemptCacheTelemetry) map[string]any {
	return map[string]any{
		"hits": ct.Hits, "misses": ct.Misses, "remote_hits": ct.RemoteHits, "remote_misses": ct.RemoteMisses,
		"remote_download_bytes": ct.RemoteDownloadBytes, "remote_upload_bytes": ct.RemoteUploadBytes, "remote_latency_ms": ct.RemoteLatencyMS,
	}
}

// AttemptCacheHitRatioMicro computes the quantized cache hit ratio in [0, microScale].
func AttemptCacheHitRatioMicro(ct *domain.AttemptCacheTelemetry, microScale int64) (int64, bool) {
	if ct == nil || ct.Hits < 0 || ct.Misses < 0 || microScale <= 0 {
		return 0, false
	}
	hits := uint64(ct.Hits)
	total := hits + uint64(ct.Misses)
	if total == 0 {
		return 0, false
	}
	hi, lo := bits.Mul64(hits, uint64(microScale))
	ratio, _ := bits.Div64(hi, lo, total)
	if ratio > math.MaxInt64 {
		return microScale, true
	}
	return min(int64(ratio), microScale), true
}

// PolicyDisablesReuse reports whether cache policy disables remote build cache reuse.
func PolicyDisablesReuse(policy string) bool {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case "none", "disabled", "ephemeral", "off":
		return true
	default:
		return false
	}
}

// ResolveAttemptCacheStore resolves the effective CacheStore bound to profile or pool.
func ResolveAttemptCacheStore(ctx context.Context, entities domain.EntityStore, poolID string, profile *domain.ExecutionProfile) (*domain.CacheStore, error) {
	if profile != nil && PolicyDisablesReuse(profile.CachePolicy) {
		return nil, nil
	}
	cacheStoreID, err := resolveAttemptCacheStoreID(ctx, entities, poolID, profile)
	if err != nil || cacheStoreID == "" {
		return nil, err
	}
	raw, _, err := entities.Load(ctx, domain.KindCacheStore, cacheStoreID)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("nodeapi: load cache store %q: %w", cacheStoreID, err)
	}
	var store domain.CacheStore
	if err := json.Unmarshal(raw, &store); err != nil {
		return nil, fmt.Errorf("nodeapi: decode cache store %q: %w", cacheStoreID, err)
	}
	return &store, nil
}

func resolveAttemptCacheStoreID(ctx context.Context, entities domain.EntityStore, poolID string, profile *domain.ExecutionProfile) (string, error) {
	if profile != nil && profile.CacheStoreID != nil && strings.TrimSpace(*profile.CacheStoreID) != "" {
		return strings.TrimSpace(*profile.CacheStoreID), nil
	}
	if strings.TrimSpace(poolID) == "" {
		return "", nil
	}
	raw, _, err := entities.Load(ctx, domain.KindPool, poolID)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			return "", nil
		}
		return "", fmt.Errorf("nodeapi: load pool %q: %w", poolID, err)
	}
	var pool domain.Pool
	if err := json.Unmarshal(raw, &pool); err != nil {
		return "", fmt.Errorf("nodeapi: decode pool %q: %w", poolID, err)
	}
	if pool.CacheStoreID == nil {
		return "", nil
	}
	return strings.TrimSpace(*pool.CacheStoreID), nil
}

// ConfigFromStore converts a resolved CacheStore into non-secret attempt cache
// metadata, granting read_write mode only to trusted jobs and read_only mode
// to untrusted jobs.
func ConfigFromStore(store *domain.CacheStore, trustTier string) *AttemptCacheConfig {
	if store == nil {
		return nil
	}
	mode := "read_only"
	if scope, err := storage.ScopeForTrustTier(trustTier); err == nil && scope == storage.ScopeTrusted {
		mode = "read_write"
	}
	return &AttemptCacheConfig{
		CacheStoreID:  store.ID,
		PresignTTLSec: store.PresignTTLSec,
		PartSizeBytes: store.PartSizeBytes,
		Mode:          mode,
	}
}

func isLowerHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// ValidateItems validates a batch of cache presign item requests.
func ValidateItems(items []CachePresignItem, errs ErrorSentinels) error {
	if len(items) == 0 || len(items) > maxCachePresignBatchItems {
		return fmt.Errorf("%w: items must contain between 1 and %d entries", errs.Unprocessable, maxCachePresignBatchItems)
	}
	for i, item := range items {
		if err := storage.ValidateObjectPath(item.Key); err != nil {
			return fmt.Errorf("%w: items[%d].key: %w", errs.Unprocessable, i, err)
		}
		if item.Method != http.MethodGet && item.Method != http.MethodPut {
			return fmt.Errorf("%w: items[%d].method must be GET or PUT", errs.Unprocessable, i)
		}
		if item.SHA256 != "" && !isLowerHex64(item.SHA256) {
			return fmt.Errorf("%w: items[%d].sha256 must be 64 lowercase hex characters", errs.Unprocessable, i)
		}
		if item.SizeBytes != nil && *item.SizeBytes < 0 {
			return fmt.Errorf("%w: items[%d].size_bytes must be non-negative", errs.Unprocessable, i)
		}
	}
	return nil
}

// AuthorizeBatch enforces storage.Guard trust-tier namespace isolation on every item.
func AuthorizeBatch(store domain.CacheStore, scope storage.Scope, tenant string, items []CachePresignItem, errs ErrorSentinels) error {
	guard, err := storage.NewGuard(storage.NamespacePolicy{
		Trusted:   store.NamespacePolicy.Trusted,
		Untrusted: store.NamespacePolicy.Untrusted,
	})
	if err != nil {
		return fmt.Errorf("%w: cache store namespace policy: %w", errs.Unprocessable, err)
	}
	for i, item := range items {
		if scope == storage.ScopeUntrusted && item.Method != http.MethodGet {
			return fmt.Errorf("%w: items[%d]: untrusted jobs are read-only for remote cache", errs.Forbidden, i)
		}
		resolved, err := guard.Resolve(scope, tenant, item.Key)
		if err != nil {
			return fmt.Errorf("%w: items[%d]: %w", errs.Forbidden, i, err)
		}
		if err := guard.Authorize(scope, tenant, resolved); err != nil {
			return fmt.Errorf("%w: items[%d]: %w", errs.Forbidden, i, err)
		}
	}
	return nil
}

// ReplayBatch decodes a previously committed idempotent cache presign response.
func ReplayBatch(rec redisstore.IdempotencyRecord, errs ErrorSentinels) (CachePresignBatchResponse, int, []byte, error) {
	var out CachePresignBatchResponse
	if err := json.Unmarshal(rec.Body, &out); err != nil {
		return CachePresignBatchResponse{}, 0, nil, errs.Conflict
	}
	return out, rec.StatusCode, rec.Body, nil
}

// PrepareInput loads the attempt's job, profile, and CacheStore, validates
// trust-tier authorization, and builds a CachePresignBatchInput.
func PrepareInput(
	ctx context.Context,
	entities domain.EntityStore,
	loadJSON func(context.Context, domain.EntityKind, string, any) error,
	attemptID, poolID, jobID string,
	items []CachePresignItem,
	errs ErrorSentinels,
) (CachePresignBatchInput, error) {
	var job domain.Job
	if err := loadJSON(ctx, domain.KindJob, jobID, &job); err != nil {
		return CachePresignBatchInput{}, err
	}
	var profile *domain.ExecutionProfile
	if job.ProfileID != "" {
		var loaded domain.ExecutionProfile
		if err := loadJSON(ctx, domain.KindExecutionProfile, job.ProfileID, &loaded); err != nil {
			return CachePresignBatchInput{}, err
		}
		profile = &loaded
	}
	if profile != nil && PolicyDisablesReuse(profile.CachePolicy) {
		return CachePresignBatchInput{}, fmt.Errorf("%w: remote cache disabled by cache_policy %q", errs.Forbidden, profile.CachePolicy)
	}
	store, err := ResolveAttemptCacheStore(ctx, entities, poolID, profile)
	if err != nil {
		return CachePresignBatchInput{}, err
	}
	if store == nil {
		return CachePresignBatchInput{}, fmt.Errorf("%w: no cache store bound for attempt %q", errs.NotFound, attemptID)
	}
	scope, err := storage.ScopeForTrustTier(job.TrustTier)
	if err != nil {
		return CachePresignBatchInput{}, fmt.Errorf("%w: %w", errs.Unprocessable, err)
	}
	if err := AuthorizeBatch(*store, scope, job.TenantID, items, errs); err != nil {
		return CachePresignBatchInput{}, err
	}
	return CachePresignBatchInput{
		AttemptID:  attemptID,
		JobID:      job.ID,
		TenantID:   job.TenantID,
		TrustTier:  job.TrustTier,
		CacheStore: *store,
		Items:      items,
	}, nil
}

// ExecuteBatch prepares, mints, and JSON-encodes a cache presign batch response.
func ExecuteBatch(
	ctx context.Context,
	presigner CachePresigner,
	entities domain.EntityStore,
	loadJSON func(context.Context, domain.EntityKind, string, any) error,
	attemptID, poolID, jobID string,
	items []CachePresignItem,
	translateErr func(error) error,
	errs ErrorSentinels,
) (CachePresignBatchResponse, []byte, error) {
	input, err := PrepareInput(ctx, entities, loadJSON, attemptID, poolID, jobID, items, errs)
	if err != nil {
		return CachePresignBatchResponse{}, nil, err
	}
	minted, err := presigner.PresignCacheBatch(ctx, input)
	if err != nil {
		return CachePresignBatchResponse{}, nil, translateErr(err)
	}
	resp := CachePresignBatchResponse{CacheStoreID: input.CacheStore.ID, Items: minted}
	body, err := json.Marshal(resp)
	if err != nil {
		return CachePresignBatchResponse{}, nil, err
	}
	return resp, body, nil
}

// CompletionInput holds decoded optional fields from an HTTP Completion body.
type CompletionInput struct {
	MeasuredUsage      *int64
	MeasuredDurationMS *int64
	OutcomeClass       string
	ExecutorDigest     string
	Outputs            map[string]string
	CacheTelemetry     *domain.AttemptCacheTelemetry
	Summary            string
	Annotations        []domain.AttemptAnnotation
}

// DecodeCompletionBody validates and unpacks optional fields of an HTTP Completion payload.
func DecodeCompletionBody(body nodehttp.Completion, errUnprocessable error) (CompletionInput, error) {
	var out CompletionInput
	if body.MeasuredUsage != nil {
		v := int64(*body.MeasuredUsage)
		if v > 1<<53-1 {
			return CompletionInput{}, errUnprocessable
		}
		out.MeasuredUsage = &v
	}
	if body.MeasuredDurationMs != nil {
		v := *body.MeasuredDurationMs
		if v < 0 || v > 1<<53-1 {
			return CompletionInput{}, errUnprocessable
		}
		out.MeasuredDurationMS = &v
	}
	if body.OutcomeClass != nil {
		out.OutcomeClass = string(*body.OutcomeClass)
	}
	if body.ExecutorDigest != nil {
		out.ExecutorDigest = *body.ExecutorDigest
	}
	if body.Outputs != nil {
		out.Outputs = *body.Outputs
	}
	if body.Summary != nil {
		out.Summary = *body.Summary
	}
	out.Annotations = DecodeAttemptAnnotations(body.Annotations)
	out.CacheTelemetry = DecodeCacheTelemetry(body.CacheTelemetry)
	return out, nil
}

// OutcomeLearning holds quantized ILB learning inputs for a terminal attempt.
type OutcomeLearning struct {
	LatencyMS          int64
	CostMicro          int64
	GammaMicro         int64
	PeakGammaMicro     int64
	CacheHitRatioMicro int64
	HasCacheOutcome    bool
}

// BuildOutcomeLearning computes ILB latency, cost, decay, and cache hit ratio metrics.
func BuildOutcomeLearning(measuredDurationMS *int64, claimedAtMs, nowMs int64, measuredUsage *int64, ewmaDecay, peakDecay float64, ct *domain.AttemptCacheTelemetry) OutcomeLearning {
	const microScale int64 = 1_000_000
	var out OutcomeLearning
	switch {
	case measuredDurationMS != nil && *measuredDurationMS >= 0:
		out.LatencyMS = *measuredDurationMS
	case claimedAtMs > 0 && nowMs >= claimedAtMs:
		out.LatencyMS = nowMs - claimedAtMs
	}
	if measuredUsage != nil && *measuredUsage > 0 {
		out.CostMicro = min(*measuredUsage, math.MaxInt64/microScale) * microScale
	}
	if ewmaDecay > 0 && ewmaDecay < 1 {
		out.GammaMicro = ilb.Quantize(ewmaDecay)
	}
	if peakDecay > 0 && peakDecay < 1 {
		out.PeakGammaMicro = ilb.Quantize(peakDecay)
	}
	out.CacheHitRatioMicro, out.HasCacheOutcome = AttemptCacheHitRatioMicro(ct, microScale)
	return out
}
