package main

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now().UTC() }

type controlPlaneFile struct {
	SchemaVersion            int                     `json:"schema_version"`
	IdempotencyInflightTTLMS int64                   `json:"idempotency_inflight_ttl_ms"`
	IdempotencyDoneTTLMS     int64                   `json:"idempotency_done_ttl_ms"`
	DefaultPageLimit         int                     `json:"default_page_limit"`
	MaxPageLimit             int                     `json:"max_page_limit"`
	EventShardCount          int                     `json:"event_shard_count"`
	DefaultDispatchMode      string                  `json:"default_dispatch_mode"`
	DefaultDedupePolicy      string                  `json:"default_dedupe_policy"`
	ApprovalRequiredActions  []string                `json:"approval_required_actions"`
	ApprovalReviewerScopes   []string                `json:"approval_reviewer_scopes"`
	Scopes                   controlhttp.ScopePolicy `json:"scopes"`
	WAF                      struct {
		MaxBodyBytes      int64 `json:"max_body_bytes"`
		RateLimitRequests int   `json:"rate_limit_requests"`
		RateLimitWindowMS int64 `json:"rate_limit_window_ms"`
	} `json:"waf"`
	WaitAOF struct {
		Local     int   `json:"local"`
		Replicas  int   `json:"replicas"`
		TimeoutMS int64 `json:"timeout_ms"`
	} `json:"waitaof"`
	Auth struct {
		Audience                  string `json:"audience"`
		IntrospectionTimeoutMS    int64  `json:"introspection_timeout_ms"`
		IntrospectionMaxBodyBytes int64  `json:"introspection_max_body_bytes"`
		JWKSTimeoutMS             int64  `json:"jwks_timeout_ms"`
		JWKSMaxDocumentBytes      int64  `json:"jwks_max_document_bytes"`
		JWKSMaxKeys               int    `json:"jwks_max_keys"`
		JWKSMinRefreshIntervalMS  int64  `json:"jwks_min_refresh_interval_ms"`
	} `json:"auth"`
	ILB struct {
		EWMADecay               float64          `json:"ewma_decay"`
		PeakDecay               float64          `json:"peak_decay"`
		UCB1Mu                  float64          `json:"ucb1_mu"`
		DiscountGamma           float64          `json:"discount_gamma"`
		Weights                 ilb.Weights      `json:"weights"`
		PSILimits               ilb.PSILimits    `json:"psi_limits"`
		MaxErrorStreak          int64            `json:"max_error_streak"`
		ErrorStreakCooldownMS   int64            `json:"error_streak_cooldown_ms"`
		LatencySaturationMS     int64            `json:"latency_saturation_ms"`
		CostSaturationUnits     float64          `json:"cost_saturation_units"`
		FitSaturation           float64          `json:"fit_saturation"`
		TierHysteresis          float64          `json:"tier_hysteresis"`
		TopKPerBudget           int              `json:"top_k_per_budget"`
		MaxBurstStartsPerMinute int64            `json:"max_burst_starts_per_minute"`
		SourceClassCaps         map[string]int64 `json:"source_class_caps"`
		MinEstimatedUnits       int64            `json:"min_estimated_units"`
	} `json:"ilb"`
}

func loadControlPlaneFile(path string) (controlPlaneFile, error) {
	var cfg controlPlaneFile
	raw, err := os.ReadFile(path)
	if err != nil {
		return cfg, fmt.Errorf("read control plane config %s: %w", path, err)
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return cfg, fmt.Errorf("parse control plane config %s: %w", path, err)
	}
	if cfg.SchemaVersion != 1 {
		return cfg, fmt.Errorf("control plane config schema_version must be 1")
	}
	return cfg, nil
}

type handlerCloser struct {
	handler http.Handler
	closer  interface{ Close() error }
}

func buildControlPlaneHandler(configPath, schemaDir string, contract offlineContract) (handlerCloser, error) {
	cfg, err := loadControlPlaneFile(configPath)
	if err != nil {
		return handlerCloser{}, err
	}
	client, err := valkeyClient()
	if err != nil {
		return handlerCloser{}, err
	}
	clock := systemClock{}
	pin := redisstore.NewStandalonePin(client)
	writePin := redisstore.Pin{Local: cfg.WaitAOF.Local, Replicas: cfg.WaitAOF.Replicas, Timeout: time.Duration(cfg.WaitAOF.TimeoutMS) * time.Millisecond}
	entities, err := redisstore.NewEntityStore(pin, clock, writePin)
	if err != nil {
		return handlerCloser{}, err
	}
	leases, err := redisstore.NewExclusiveLeaseStore(pin, clock, writePin)
	if err != nil {
		return handlerCloser{}, err
	}
	outbox, err := redisstore.NewOutboxStore(pin, clock, cfg.EventShardCount, writePin)
	if err != nil {
		return handlerCloser{}, err
	}
	idem, err := redisstore.NewIdempotencyStore(pin, clock, writePin)
	if err != nil {
		return handlerCloser{}, err
	}
	validator, err := bootstrap.CompileSchemas(schemaDir)
	if err != nil {
		return handlerCloser{}, err
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		return handlerCloser{}, err
	}
	authenticator, err := controlAuthenticator(cfg, contract)
	if err != nil {
		return handlerCloser{}, err
	}
	required := map[domain.ApprovalAction]bool{}
	for _, action := range cfg.ApprovalRequiredActions {
		required[domain.ApprovalAction(action)] = true
	}
	svc, err := controlsvc.NewService(controlsvc.Config{
		Planes:              []string{domain.Control},
		SchemaCount:         len(domain.EntityKinds()),
		IdemInflightTTL:     time.Duration(cfg.IdempotencyInflightTTLMS) * time.Millisecond,
		IdemDoneTTL:         time.Duration(cfg.IdempotencyDoneTTLMS) * time.Millisecond,
		DefaultPageLimit:    cfg.DefaultPageLimit,
		MaxPageLimit:        cfg.MaxPageLimit,
		EventShardCount:     cfg.EventShardCount,
		DefaultDispatchMode: domain.DispatchMode(cfg.DefaultDispatchMode),
		DefaultDedupePolicy: domain.DedupePolicy(cfg.DefaultDedupePolicy),
		ApprovalPolicy:      controlsvc.ApprovalPolicy{Required: required, ReviewerScopes: cfg.ApprovalReviewerScopes},
		ILBPolicy: ilb.PolicyConfig{
			EWMADecay: cfg.ILB.EWMADecay, PeakDecay: cfg.ILB.PeakDecay, UCB1Mu: cfg.ILB.UCB1Mu,
			DiscountGamma: cfg.ILB.DiscountGamma, Weights: cfg.ILB.Weights, PSILimits: cfg.ILB.PSILimits,
			MaxErrorStreak: cfg.ILB.MaxErrorStreak, ErrorStreakCooldownMs: cfg.ILB.ErrorStreakCooldownMS,
			LatencySaturationMs: cfg.ILB.LatencySaturationMS, CostSaturationUnits: cfg.ILB.CostSaturationUnits,
			FitSaturation: cfg.ILB.FitSaturation, TierHysteresis: cfg.ILB.TierHysteresis,
			TopKPerBudget: cfg.ILB.TopKPerBudget, MaxBurstStartsPerMinute: cfg.ILB.MaxBurstStartsPerMinute,
			SourceClassCaps: cfg.ILB.SourceClassCaps, MinEstimatedUnits: cfg.ILB.MinEstimatedUnits,
		},
	}, controlsvc.Dependencies{
		Entities: entities, Aux: entities, Leases: leases, Outbox: outbox,
		Idempotency: idem, Validator: validator, Clock: clock, IDs: ids,
	})
	if err != nil {
		return handlerCloser{}, err
	}
	handler, err := controlhttp.NewHandler(controlhttp.HandlerConfig{
		Service:          svc,
		Authenticator:    authenticator,
		DefaultPageLimit: cfg.DefaultPageLimit,
		Scopes:           cfg.Scopes,
		WAF: controlhttp.WAFConfig{
			MaxBodyBytes:      cfg.WAF.MaxBodyBytes,
			RateLimitRequests: cfg.WAF.RateLimitRequests,
			RateLimitWindow:   time.Duration(cfg.WAF.RateLimitWindowMS) * time.Millisecond,
		},
	})
	if err != nil {
		return handlerCloser{}, err
	}
	return handlerCloser{handler: handler, closer: client}, nil
}

func controlAuthenticator(cfg controlPlaneFile, contract offlineContract) (auth.Authenticator, error) {
	issuer := os.Getenv("CHEF_BOOTSTRAP_OIDC_ISSUER")
	jwksURL := os.Getenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL")
	if issuer == "" || jwksURL == "" {
		return nil, fmt.Errorf("CHEF_BOOTSTRAP_OIDC_ISSUER and CHEF_BOOTSTRAP_OIDC_JWKS_URL are required for the control plane")
	}
	client, err := httpclient.New("server", version)
	if err != nil {
		return nil, err
	}
	jwks, err := auth.NewHTTPJWKSSource(auth.HTTPJWKSSource{
		URL:              jwksURL,
		Client:           client,
		Timeout:          time.Duration(cfg.Auth.JWKSTimeoutMS) * time.Millisecond,
		MaxDocumentBytes: cfg.Auth.JWKSMaxDocumentBytes,
		MaxKeys:          cfg.Auth.JWKSMaxKeys,
	})
	if err != nil {
		return nil, err
	}
	verifier, err := auth.NewVerifier(jwks, auth.VerifierConfig{
		Audience:           cfg.Auth.Audience,
		Issuer:             issuer,
		MaxTokenTTL:        time.Duration(contract.NodeJWTMaxTTLSec) * time.Second,
		MinRefreshInterval: time.Duration(cfg.Auth.JWKSMinRefreshIntervalMS) * time.Millisecond,
	})
	if err != nil {
		return nil, err
	}
	var introspector *auth.Introspector
	if url := os.Getenv("CHEF_AUTH_INTROSPECT_URL"); url != "" {
		introspector, err = auth.NewIntrospector(auth.IntrospectorConfig{
			URL:          url,
			Client:       client,
			Timeout:      time.Duration(cfg.Auth.IntrospectionTimeoutMS) * time.Millisecond,
			MaxBodyBytes: cfg.Auth.IntrospectionMaxBodyBytes,
			Audience:     cfg.Auth.Audience,
		})
		if err != nil {
			return nil, err
		}
	}
	return auth.NewIntrospectingAuthenticator(introspector, verifier)
}

func buildPlaneHandlers(planes []string, contract offlineContract, controlConfig, schemaDir string) (planeHandlers, interface{ Close() error }, error) {
	var handlers planeHandlers
	for _, plane := range planes {
		if plane != domain.Control {
			continue
		}
		if controlConfig == "" {
			controlConfig = "configs/control-plane.json"
		}
		if schemaDir == "" {
			schemaDir = "schemas"
		}
		built, err := buildControlPlaneHandler(controlConfig, schemaDir, contract)
		if err != nil {
			return planeHandlers{}, nil, err
		}
		handlers.control = built.handler
		return handlers, built.closer, nil
	}
	return handlers, nopCloser{}, nil
}

type nopCloser struct{}

func (nopCloser) Close() error { return nil }
