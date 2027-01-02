package nodeapi

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi/cachepresign"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi/ilbexec"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetryapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/wsticket"
)

// Config carries Class-C node-plane policy. No operational timer or limit is
// defaulted here; chef-server injects bootstrap/policy values explicitly.
type Config struct {
	AcceptLeaseTTL            time.Duration
	RunningLeaseTTL           time.Duration
	IdempotencyTTL            time.Duration
	IdempotencyTenant         string
	TicketTTL                 time.Duration
	TicketTenant              string
	ChannelPollInterval       time.Duration
	SettlementRetryInterval   time.Duration
	SettlementScanPageSize    int
	ChannelPageLimit          int
	ReaperBatchSize           int
	MaxBodyBytes              int64
	MaxLogMessages            int
	MaxLogMessageBytes        int64
	MaxStoredLogLines         int64
	LogRetentionTTL           time.Duration
	EventShardCount           int
	LearnEWMADecay            float64
	LearnPeakDecay            float64
	ILBExecLatencyThresholdMS int64
	WritePin                  redisstore.Pin
	Logger                    *slog.Logger
}

func (c Config) validate() error {
	checks := []struct {
		invalid bool
		msg     string
	}{
		{c.AcceptLeaseTTL < time.Millisecond, "nodeapi: accept lease TTL must be positive"},
		{c.RunningLeaseTTL < time.Millisecond, "nodeapi: running lease TTL must be positive"},
		{c.IdempotencyTTL < time.Millisecond, "nodeapi: idempotency TTL must be positive"},
		{c.IdempotencyTenant == "", "nodeapi: idempotency tenant is required"},
		{c.TicketTTL < time.Millisecond, "nodeapi: ticket TTL must be positive"},
		{c.TicketTenant == "", "nodeapi: ticket tenant is required"},
		{c.ChannelPollInterval < time.Millisecond, "nodeapi: channel poll interval must be positive"},
		{c.SettlementRetryInterval < time.Millisecond, "nodeapi: settlement retry interval must be positive"},
		{c.SettlementScanPageSize < 1, "nodeapi: settlement scan page size must be positive"},
		{c.ChannelPageLimit < 1, "nodeapi: channel page limit must be positive"},
		{c.ReaperBatchSize < 1, "nodeapi: reaper batch size must be positive"},
		{c.MaxBodyBytes < 1, "nodeapi: max body bytes must be positive"},
		{c.MaxLogMessages < 1, "nodeapi: max log messages must be positive"},
		{c.MaxLogMessageBytes < 1, "nodeapi: max log message bytes must be positive"},
		{c.MaxStoredLogLines < 1, "nodeapi: max stored log lines must be positive"},
		{c.LogRetentionTTL < time.Millisecond, "nodeapi: log retention TTL must be positive"},
		{!domain.ValidEventShardCount(c.EventShardCount), fmt.Sprintf("nodeapi: event shard count must be between 1 and %d", domain.EventShardCount)},
	}
	for _, check := range checks {
		if check.invalid {
			return errors.New(check.msg)
		}
	}
	return nil
}

// ArtifactPresignRequest carries the resolved attempt/job storage context for
// one presigned artifact transfer.
type ArtifactPresignRequest struct {
	AttemptID    string
	JobID        string
	TenantID     string
	TrustTier    string
	ArtifactPath string
	Method       string
	SHA256       string
	SizeBytes    int64
	HasSizeBytes bool
}

// PresignedArtifact is a time-bounded presigned object storage URL.
// StorageKey carries the resolved Guard object key internally for Valkey
// artifact indexing and is never serialized into the HTTP response.
type PresignedArtifact struct {
	URL        string            `json:"url"`
	ExpiresAt  time.Time         `json:"expires_at"`
	Headers    map[string]string `json:"headers,omitempty"`
	UploadID   string            `json:"upload_id,omitempty"`
	StorageKey string            `json:"-"`
}

// CommittedArtifact is the verified artifact metadata returned once a
// presigned PUT upload has been committed to the attempt artifact index.
type CommittedArtifact struct {
	ArtifactPath string    `json:"artifact_path"`
	SHA256       string    `json:"sha256,omitempty"`
	SizeBytes    int64     `json:"size_bytes,omitempty"`
	RecordedAt   time.Time `json:"recorded_at"`
}

// ArtifactVerifyRequest carries the server-side coordinates needed to verify a
// completed upload against object storage before committing the artifact index.
type ArtifactVerifyRequest struct {
	AttemptID    string
	JobID        string
	TenantID     string
	TrustTier    string
	ArtifactPath string
	StorageKey   string
}

// VerifiedArtifact carries server-observed object metadata returned by storage
// verification (such as HeadObject).
type VerifiedArtifact struct {
	ContentLength    int64
	HasContentLength bool
	SHA256Hex        string
}

// ArtifactVerifier verifies that a staged artifact upload exists in object
// storage and returns server-observed size and optional checksum metadata.
type ArtifactVerifier interface {
	VerifyArtifact(ctx context.Context, req ArtifactVerifyRequest) (VerifiedArtifact, error)
}

// ArtifactPresigner signs STS-scoped GET/PUT artifact URLs for an active
// attempt.
type ArtifactPresigner interface {
	PresignArtifact(ctx context.Context, req ArtifactPresignRequest) (PresignedArtifact, error)
}

// CredentialRequest carries the validated attempt, job, source, profile, and
// SecretRef metadata required to mint a single-repository ephemeral token.
type CredentialRequest struct {
	AttemptID  string
	JobID      string
	TenantID   string
	SourceID   string
	ProfileID  string
	Repository string
	SecretRef  domain.SecretRef
	LeaseTTL   time.Duration
}

// IssuedCredential is the ephemeral, revocable credential returned for an
// active attempt. HandleID and RuntimeHandleID are internal metadata for the
// revocation ledger and are never serialized into the HTTP response.
type IssuedCredential struct {
	SecretRef       string          `json:"secret_ref"`
	Token           string          `json:"token"`
	ExpiresAt       time.Time       `json:"expires_at"`
	RuntimeSecrets  []RuntimeSecret `json:"runtime_secrets,omitempty"`
	HandleID        string          `json:"-"`
	RuntimeHandleID string          `json:"-"`
}

// CredentialsRequest optionally requests attempt-scoped runtime secrets
// alongside or instead of repository checkout credentials.
type CredentialsRequest struct {
	SecretRefs []string `json:"secret_refs,omitempty"`
	Delivery   string   `json:"delivery,omitempty"`
}

// RuntimeSecret is one attempt-scoped, lease-bounded runtime secret delivered
// to a trusted workload via scoped env or mode-0600 tmpfs file.
type RuntimeSecret struct {
	SecretRef string    `json:"secret_ref"`
	Name      string    `json:"name"`
	Delivery  string    `json:"delivery"`
	Value     string    `json:"value"`
	ExpiresAt time.Time `json:"expires_at"`
}

// RuntimeSecretRequest carries validated attempt, job, trust-tier, and
// allowlisted SecretRef entities for minting a runtime secret bundle.
type RuntimeSecretRequest struct {
	AttemptID  string
	JobID      string
	TenantID   string
	ProfileID  string
	TrustTier  string
	Delivery   string
	SecretRefs []domain.SecretRef
	LeaseTTL   time.Duration
}

// IssuedRuntimeSecretBundle is the lease-bounded runtime secret bundle minted
// for one attempt.
type IssuedRuntimeSecretBundle struct {
	Secrets   []RuntimeSecret
	ExpiresAt time.Time
	HandleID  string
}

// RuntimeSecretBroker resolves allowlisted runtime SecretRefs for trusted
// attempts, binds them to LeaseTTL, and revokes revocable handles on exit.
type RuntimeSecretBroker interface {
	IssueRuntimeSecrets(ctx context.Context, req RuntimeSecretRequest) (IssuedRuntimeSecretBundle, error)
	RevokeRuntimeSecretsWithOutcome(ctx context.Context, attemptID string) (RevocationOutcome, error)
}

// RuntimeSecretHandleLoader reloads a sealed runtime secret bundle for
// idempotent replay during a live lease without writing plaintext to
// IdempotencyStore.
type RuntimeSecretHandleLoader interface {
	LoadRuntimeSecrets(ctx context.Context, attemptID, handleID string) (IssuedRuntimeSecretBundle, error)
}

// RuntimeSecretHandleRevoker revokes a single newly minted runtime secret
// handle during compensating cleanup.
type RuntimeSecretHandleRevoker interface {
	RevokeRuntimeSecretHandle(ctx context.Context, attemptID, handleID string) error
}

// RevocationOutcome identifies the result of revoking an attempt's minted
// credentials.
type RevocationOutcome string

const (
	// RevocationRevoked indicates one or more minted handles were confirmed
	// revoked and removed from the ledger.
	RevocationRevoked RevocationOutcome = "revoked"
	// RevocationNoneIssued indicates no handles existed for the attempt.
	RevocationNoneIssued RevocationOutcome = "none_issued"
	// RevocationFailed indicates a store, decryption, or upstream revocation
	// error occurred; unrevoked handles remain in the ledger.
	RevocationFailed RevocationOutcome = "failed"
)

// DynamicCredentialBroker mints single-repository, lease-bounded tokens for
// active attempts and revokes them on completion or lease reaping.
type DynamicCredentialBroker interface {
	IssueAttemptToken(ctx context.Context, req CredentialRequest) (IssuedCredential, error)
	RevokeAttemptToken(ctx context.Context, attemptID string) error
}

// CredentialRevocationReporter is optionally implemented by a
// DynamicCredentialBroker to distinguish confirmed revocation, absence of
// issued handles, and revocation failures so attempt completion and lease
// reaping avoid false-positive revocation audit events.
type CredentialRevocationReporter interface {
	RevokeAttemptTokenWithOutcome(ctx context.Context, attemptID string) (RevocationOutcome, error)
}

// CredentialHandleLoader is optionally implemented by a DynamicCredentialBroker
// to resolve a previously minted token from the encrypted revocation ledger on
// idempotent replay during a live lease without storing plaintext tokens in
// IdempotencyStore.
type CredentialHandleLoader interface {
	LoadAttemptToken(ctx context.Context, attemptID, handleID string) (string, error)
}

// CredentialHandleRevoker is optionally implemented by a DynamicCredentialBroker
// to revoke a single newly minted handle (such as during compensating cleanup
// when persisting an idempotency receipt fails) without revoking earlier valid
// handles for the same attempt.
type CredentialHandleRevoker interface {
	RevokeAttemptHandle(ctx context.Context, attemptID, handleID string) error
}

// Dependencies are the production ports the node plane uses. The lease
// mutations themselves stay inside redisstore Lua; entity documents remain in
// the control-plane entity store. Presigner and Credentials are optional; when
// nil, the corresponding Plane 2 routes fail closed with ErrNotImplemented.
type Dependencies struct {
	Entities           domain.EntityStore
	Outbox             domain.EventOutbox
	Store              *redisstore.Store
	Slots              redisstore.SlotClientProvider
	Idempotency        *redisstore.IdempotencyStore
	Tickets            wsticket.Store
	Presigner          ArtifactPresigner
	CachePresigner     CachePresigner
	ArtifactVerifier   ArtifactVerifier
	DownloadPresigner  telemetryapi.ArtifactDownloadPresigner
	Credentials        DynamicCredentialBroker
	RuntimeSecrets     RuntimeSecretBroker
	Push               redisstore.PushFabric
	Clock              domain.Clock
	IDs                *domain.ULIDGenerator
	OnPoolCapacityWake func(ctx context.Context, poolID string)
	ILBCounters        ILBCounterRecorder
}

// PopulateCoreStores initializes any unset standard Valkey-backed Idempotency,
// IDs, Tickets, and Outbox ports on d using Slots, Clock, writePin,
// ticketTenant, and eventShardCount without overwriting caller-supplied ports.
func (d *Dependencies) PopulateCoreStores(writePin redisstore.Pin, ticketTenant string, eventShardCount int) error {
	var (
		idem    *redisstore.IdempotencyStore
		ids     *domain.ULIDGenerator
		tickets wsticket.Store
		outbox  domain.EventOutbox
		err     error
	)
	if d.Idempotency == nil {
		if idem, err = redisstore.NewIdempotencyStore(d.Slots, d.Clock, writePin); err != nil {
			return err
		}
	}
	if d.IDs == nil {
		if ids, err = domain.NewULIDGenerator(d.Clock, rand.Reader); err != nil {
			return err
		}
	}
	if d.Tickets == nil {
		if tickets, err = wsticket.NewRedisStore(d.Slots, ticketTenant, d.Clock); err != nil {
			return err
		}
	}
	if d.Outbox == nil {
		if outbox, err = redisstore.NewOutboxStore(d.Slots, d.Clock, eventShardCount, writePin); err != nil {
			return err
		}
	}
	if d.Idempotency == nil {
		d.Idempotency = idem
	}
	if d.IDs == nil {
		d.IDs = ids
	}
	if d.Tickets == nil {
		d.Tickets = tickets
	}
	if d.Outbox == nil {
		d.Outbox = outbox
	}
	if d.Push == nil && d.Slots != nil {
		d.Push = redisstore.NewPushFabric(d.Slots)
	}
	return nil
}

func (d Dependencies) validate() error {
	switch {
	case d.Entities == nil:
		return errors.New("nodeapi: nil entity store")
	case d.Outbox == nil:
		return errors.New("nodeapi: nil event outbox")
	case d.Store == nil:
		return errors.New("nodeapi: nil redis store")
	case d.Slots == nil:
		return errors.New("nodeapi: nil slot client provider")
	case d.Idempotency == nil:
		return errors.New("nodeapi: nil idempotency store")
	case d.Tickets == nil:
		return errors.New("nodeapi: nil ticket store")
	case d.Clock == nil:
		return errors.New("nodeapi: nil clock")
	case d.IDs == nil:
		return errors.New("nodeapi: nil ID generator")
	default:
		return nil
	}
}

// ILBCounterRecorder writes epoch-scoped ILB execution counters to Valkey.
type ILBCounterRecorder = ilbexec.CounterRecorder

// Service is the transport-neutral plane-2 application service.
type Service struct {
	cfg           Config
	deps          Dependencies
	ilbExecMetric ilbexec.Limiter

	enrollmentService
	credentialService
	attemptLifecycleService
	attemptQueryService
	reconciliationService
	drainReconciliationService
}

func NewService(cfg Config, deps Dependencies) (*Service, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if err := deps.validate(); err != nil {
		return nil, err
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if deps.Push == nil && deps.Slots != nil {
		deps.Push = redisstore.NewPushFabric(deps.Slots)
	}
	if deps.Push != nil && deps.Store != nil {
		deps.Store.SetPushPublisher(deps.Push)
	}
	s := &Service{cfg: cfg, deps: deps}
	s.initCollaborators()
	return s, nil
}

var (
	ErrNotFound       = errors.New("nodeapi: not found")
	ErrForbidden      = errors.New("nodeapi: forbidden")
	ErrConflict       = errors.New("nodeapi: conflict")
	ErrBadRequest     = errors.New("nodeapi: bad request")
	ErrUnprocessable  = errors.New("nodeapi: unprocessable entity")
	ErrIdempotency    = errors.New("nodeapi: idempotency key conflict")
	ErrNotImplemented = errors.New("nodeapi: backing service unavailable")
)

type Enrollment struct {
	ID               string                    `json:"id"`
	Capabilities     []string                  `json:"capabilities"`
	Resources        domain.Resources          `json:"resources"`
	Status           domain.RegistrationStatus `json:"status"`
	SystemID         *string                   `json:"system_id,omitempty"`
	EnrollingSubject string                    `json:"enrolling_subject,omitempty"`
	CreatedAt        time.Time                 `json:"created_at"`
	UpdatedAt        time.Time                 `json:"updated_at"`
	Revision         int64                     `json:"revision"`
}

// AttemptJob is the exact execution identity exposed to the current lease
// holder. It deliberately carries no secret material and no execution result;
// it is input provenance only.
type AttemptJob struct {
	JobID                 string                            `json:"job_id"`
	SourceID              string                            `json:"source_id"`
	ProfileID             string                            `json:"profile_id"`
	TrustTier             string                            `json:"trust_tier"`
	HandoffMode           domain.HandoffMode                `json:"handoff_mode"`
	CancelRequested       bool                              `json:"cancel_requested,omitempty"`
	Resources             *domain.Resources                 `json:"resources,omitempty"`
	CachePolicy           string                            `json:"cache_policy,omitempty"`
	Cache                 *AttemptCacheConfig               `json:"cache,omitempty"`
	IsolationSpec         map[string]any                    `json:"isolation_spec,omitempty"`
	RunnerImageMaxAgeDays int64                             `json:"runner_image_max_age_days,omitempty"`
	ServiceRefs           []string                          `json:"service_refs,omitempty"`
	ServiceTemplates      map[string]domain.ServiceTemplate `json:"service_templates,omitempty"`
	DependsOn             []domain.JobDependency            `json:"depends_on,omitempty"`
	ResolvedOutputs       *domain.ResolvedJobOutputs        `json:"resolved_outputs,omitempty"`
	Impact                domain.JobImpact                  `json:"impact"`
	ToolchainBindings     []domain.ToolchainBinding         `json:"toolchain_bindings,omitempty"`
	TriggerContext        *domain.TriggerContext            `json:"trigger_context,omitempty"`
	Services              []domain.ServiceContainer         `json:"services,omitempty"`
}

type attemptState struct {
	budgetAction    string
	cancelRequested bool
	drainReaped     bool
	budgetID        *string // Nil denotes a legacy attempt without reservation ownership.
	claimedAtMs     int64
	renewedAtMs     int64
	reconciledAtMs  int64
}

type Attempt struct {
	attemptState
	policyMeta         ilbexec.PolicyMeta
	ID                 string                        `json:"id"`
	JobID              string                        `json:"job_id"`
	SystemID           string                        `json:"system_id"`
	PoolID             string                        `json:"-"`
	FenceToken         int64                         `json:"fence_token"`
	LeaseExpiresAtMs   int64                         `json:"lease_expires_at_ms"`
	CancelRequested    *bool                         `json:"cancel_requested,omitempty"`
	HandoffMode        domain.HandoffMode            `json:"handoff_mode"`
	IsolationClass     string                        `json:"isolation_class"`
	EstimatedUnits     int64                         `json:"estimated_units"`
	MeasuredUsage      *int64                        `json:"measured_usage,omitempty"`
	MeasuredDurationMS *int64                        `json:"measured_duration_ms,omitempty"`
	LogComplete        *bool                         `json:"log_complete,omitempty"`
	ExecutorDigest     *string                       `json:"executor_digest,omitempty"`
	CacheTelemetry     *domain.AttemptCacheTelemetry `json:"cache_telemetry,omitempty"`
	State              domain.AttemptState           `json:"state"`
	OutcomeClass       *domain.OutcomeClass          `json:"outcome_class,omitempty"`
	Outputs            map[string]string             `json:"outputs,omitempty"`
	cachepresign.AttemptEvidence
	Revision           int64                         `json:"revision"`
	CreatedAt          time.Time                     `json:"created_at"`
	UpdatedAt          time.Time                     `json:"updated_at"`
	SchemaVersion      string                        `json:"schema_version"`
}

func (s *Service) ChannelPollInterval() time.Duration { return s.cfg.ChannelPollInterval }

func (s *Service) MaxBodyBytes() int64 { return s.cfg.MaxBodyBytes }
