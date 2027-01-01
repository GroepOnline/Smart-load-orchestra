package centralconfig

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
	statussdk "github.com/GroepOnline/chefgroep-status/sdk/go"
)

// CentralConfigBindings holds environment bindings for the chefgroep-status
// central-config API consumer.
type CentralConfigBindings struct {
	Enabled       bool
	BaseURL       string
	App           string
	Environment   string
	BearerToken   string
	WebhookSecret string
	TTL           time.Duration
}

// CentralConfigPolicyPatch contains typed policy values resolved from central
// configuration. Zero values indicate the key was not present in the snapshot.
type CentralConfigPolicyPatch struct {
	HeartbeatIntervalMS int64
	AcceptTTLMS         int64
	RunningLeaseTTLMS   int64
	ReaperIntervalMS    int64
	FailoverBudgetMS    int64
	SelfFenceMarginMS   int64
	NodeJWTMaxTTLSec    int64
	LogLevel            string
	ControlOrigin       string
	Revision            int
}

// ParseCentralConfigBindings parses CHEF_CENTRAL_CONFIG_* bindings and fails
// closed whenever partial configuration is supplied. Never includes secret
// values in error messages.
func ParseCentralConfigBindings(getenv func(string) string) (CentralConfigBindings, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	baseURL := strings.TrimSpace(getenv("CHEF_CENTRAL_CONFIG_URL"))
	app := strings.TrimSpace(getenv("CHEF_CENTRAL_CONFIG_APP"))
	environment := strings.TrimSpace(getenv("CHEF_CENTRAL_CONFIG_ENVIRONMENT"))
	token := strings.TrimSpace(getenv("CHEF_CENTRAL_CONFIG_TOKEN"))
	webhookSecret := strings.TrimSpace(getenv("CHEF_CENTRAL_CONFIG_WEBHOOK_SECRET"))

	required := []namedBinding{
		{"CHEF_CENTRAL_CONFIG_URL", baseURL},
		{"CHEF_CENTRAL_CONFIG_APP", app},
		{"CHEF_CENTRAL_CONFIG_ENVIRONMENT", environment},
		{"CHEF_CENTRAL_CONFIG_TOKEN", token},
	}
	missing := missingCentralConfigBindings(required)
	if len(missing) == len(required) && webhookSecret == "" {
		return CentralConfigBindings{Enabled: false}, nil
	}
	if len(missing) > 0 {
		return CentralConfigBindings{}, fmt.Errorf(
			"control: partial central-config bindings; missing required variables: %s",
			strings.Join(missing, ", "),
		)
	}
	if err := validateCentralConfigURL(baseURL); err != nil {
		return CentralConfigBindings{}, err
	}
	return CentralConfigBindings{
		Enabled:       true,
		BaseURL:       strings.TrimRight(baseURL, "/"),
		App:           app,
		Environment:   environment,
		BearerToken:   token,
		WebhookSecret: webhookSecret,
		TTL:           statussdk.DefaultCentralConfigTTL,
	}, nil
}

type namedBinding struct {
	name  string
	value string
}

func missingCentralConfigBindings(required []namedBinding) []string {
	missing := make([]string, 0, len(required))
	for _, b := range required {
		if b.value == "" {
			missing = append(missing, b.name)
		}
	}
	return missing
}

func validateCentralConfigURL(raw string) error {
	parsed, err := url.Parse(raw)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return errors.New("control: CHEF_CENTRAL_CONFIG_URL must be a valid http(s) URL")
	}
	if parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" {
		return errors.New("control: CHEF_CENTRAL_CONFIG_URL must not include a query string or fragment")
	}
	return nil
}

// CentralConfigSync wraps the generated chefgroep-status Go SDK cache and
// Standard Webhooks verifier with last-known-good outage continuity.
type CentralConfigSync struct {
	bindings CentralConfigBindings
	cache    *statussdk.CentralConfigCache
}

// NewCentralConfigSync constructs a CentralConfigSync from validated bindings.
func NewCentralConfigSync(bindings CentralConfigBindings, httpClient *httpclient.Client) (*CentralConfigSync, error) {
	if !bindings.Enabled {
		return nil, errors.New("control: central-config bindings are not enabled")
	}
	if httpClient == nil {
		var err error
		httpClient, err = httpclient.New("control", "1.0")
		if err != nil {
			return nil, fmt.Errorf("control: build central-config http client: %w", err)
		}
	}
	clientOpts := []statussdk.Option{
		statussdk.WithTokenProvider(func(context.Context) (string, error) {
			return bindings.BearerToken, nil
		}),
		statussdk.WithHTTPClient(httpClient),
	}
	client, err := statussdk.NewClient(bindings.BaseURL, clientOpts...)
	if err != nil {
		return nil, err
	}
	cacheOpts := make([]statussdk.CentralConfigCacheOption, 0, 1)
	if bindings.TTL > 0 {
		cacheOpts = append(cacheOpts, statussdk.WithCacheTTL(bindings.TTL))
	}
	cache, err := statussdk.NewCentralConfigCache(client, bindings.App, bindings.Environment, cacheOpts...)
	if err != nil {
		return nil, err
	}
	return &CentralConfigSync{
		bindings: bindings,
		cache:    cache,
	}, nil
}

// ResolvePatch fetches or returns the cached central-config snapshot (or LKG
// during transient outages) and extracts typed Orchestra policy overrides.
func (s *CentralConfigSync) ResolvePatch(ctx context.Context) (CentralConfigPolicyPatch, error) {
	snap, err := s.cache.Get(ctx)
	if err != nil {
		return CentralConfigPolicyPatch{}, err
	}
	return ExtractCentralConfigPolicyPatch(snap)
}

// HandleWebhook verifies a Standard Webhooks v1 invalidation event and
// refreshes the cached snapshot when it matches this app and environment.
func (s *CentralConfigSync) HandleWebhook(
	ctx context.Context,
	msgID, timestamp, signature string,
	rawBody []byte,
	now time.Time,
) (*statussdk.CentralConfigWebhookEvent, bool, error) {
	if s.bindings.WebhookSecret == "" {
		return nil, false, errors.New("control: CHEF_CENTRAL_CONFIG_WEBHOOK_SECRET is not configured")
	}
	ev, err := statussdk.VerifyStandardWebhook(
		s.bindings.WebhookSecret,
		msgID,
		timestamp,
		signature,
		rawBody,
		now,
		statussdk.DefaultWebhookMaxSkew,
	)
	if err != nil {
		return nil, false, err
	}
	if ev.App != s.bindings.App || ev.Environment != s.bindings.Environment {
		return ev, false, nil
	}
	s.cache.Invalidate()
	snap, err := s.cache.Refresh(ctx)
	if err != nil {
		return ev, false, err
	}
	if snap == nil || snap.Revision < ev.Revision {
		s.cache.Invalidate()
		gotRev := 0
		if snap != nil {
			gotRev = snap.Revision
		}
		return ev, false, fmt.Errorf(
			"control: central-config webhook refresh kept stale revision %d (expected >= %d)",
			gotRev,
			ev.Revision,
		)
	}
	return ev, true, nil
}

// ExtractCentralConfigPolicyPatch maps resolved central-config keys to typed
// Orchestra policy overrides. Present numeric policy keys that are zero,
// negative, or non-integer fail closed instead of being silently dropped.
func ExtractCentralConfigPolicyPatch(snap *statussdk.CentralConfigResolved) (CentralConfigPolicyPatch, error) {
	if snap == nil {
		return CentralConfigPolicyPatch{}, errors.New("control: nil central-config snapshot")
	}
	patch := CentralConfigPolicyPatch{
		Revision: snap.Revision,
	}
	fields := []struct {
		key string
		dst *int64
	}{
		{"policy.heartbeat_interval_ms", &patch.HeartbeatIntervalMS},
		{"policy.accept_ttl_ms", &patch.AcceptTTLMS},
		{"policy.running_lease_ttl_ms", &patch.RunningLeaseTTLMS},
		{"policy.reaper_interval_ms", &patch.ReaperIntervalMS},
		{"policy.failover_budget_ms", &patch.FailoverBudgetMS},
		{"policy.self_fence_margin_ms", &patch.SelfFenceMarginMS},
		{"policy.node_jwt_max_ttl_sec", &patch.NodeJWTMaxTTLSec},
	}
	for _, field := range fields {
		if err := parsePositiveInt64(snap.Values, field.key, field.dst); err != nil {
			return CentralConfigPolicyPatch{}, err
		}
	}
	assignString(snap.Values, "runtime.log_level", &patch.LogLevel)
	assignString(snap.Values, "runtime.control_origin", &patch.ControlOrigin)
	return patch, nil
}

func parsePositiveInt64(values map[string]any, key string, dst *int64) error {
	raw, ok := values[key]
	if !ok {
		return nil
	}
	v, ok := toExactInt64(raw)
	if !ok || v <= 0 {
		return fmt.Errorf("control: central-config %s must be a positive integer", key)
	}
	*dst = v
	return nil
}

func toExactInt64(raw any) (int64, bool) {
	switch v := raw.(type) {
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) || v != math.Trunc(v) {
			return 0, false
		}
		if v < float64(math.MinInt64) || v >= float64(math.MaxInt64) {
			return 0, false
		}
		return int64(v), true
	case int64:
		return v, true
	case int:
		return int64(v), true
	default:
		return 0, false
	}
}

func assignString(values map[string]any, key string, dst *string) {
	raw, ok := values[key]
	if !ok {
		return
	}
	if s, ok := raw.(string); ok && strings.TrimSpace(s) != "" {
		*dst = strings.TrimSpace(s)
	}
}

// PolicyPatchTargets holds pointers to numeric policy fields updated by a patch.
type PolicyPatchTargets struct {
	HeartbeatIntervalMS *int64
	AcceptTTLMS         *int64
	RunningLeaseTTLMS   *int64
	ReaperIntervalMS    *int64
	FailoverBudgetMS    *int64
	SelfFenceMarginMS   *int64
	NodeJWTMaxTTLSec    *int64
}

// ResolveCentralConfigPatchFromEnv parses central-config bindings from getenv
// and resolves the active policy patch when enabled.
func ResolveCentralConfigPatchFromEnv(
	ctx context.Context,
	getenv func(string) string,
) (CentralConfigPolicyPatch, bool, error) {
	bindings, err := ParseCentralConfigBindings(getenv)
	if err != nil {
		return CentralConfigPolicyPatch{}, false, err
	}
	if !bindings.Enabled {
		return CentralConfigPolicyPatch{}, false, nil
	}
	syncer, err := NewCentralConfigSync(bindings, nil)
	if err != nil {
		return CentralConfigPolicyPatch{}, false, err
	}
	patch, err := syncer.ResolvePatch(ctx)
	if err != nil {
		return CentralConfigPolicyPatch{}, false, err
	}
	return patch, true, nil
}

// Apply writes positive numeric policy overrides into targets and rejects
// negative values.
func (p CentralConfigPolicyPatch) Apply(targets PolicyPatchTargets) error {
	for _, field := range []struct {
		name  string
		value int64
		dst   *int64
	}{
		{"heartbeat_interval_ms", p.HeartbeatIntervalMS, targets.HeartbeatIntervalMS},
		{"accept_ttl_ms", p.AcceptTTLMS, targets.AcceptTTLMS},
		{"running_lease_ttl_ms", p.RunningLeaseTTLMS, targets.RunningLeaseTTLMS},
		{"reaper_interval_ms", p.ReaperIntervalMS, targets.ReaperIntervalMS},
		{"failover_budget_ms", p.FailoverBudgetMS, targets.FailoverBudgetMS},
		{"self_fence_margin_ms", p.SelfFenceMarginMS, targets.SelfFenceMarginMS},
		{"node_jwt_max_ttl_sec", p.NodeJWTMaxTTLSec, targets.NodeJWTMaxTTLSec},
	} {
		if field.value < 0 {
			return fmt.Errorf("central config %s must be positive, got %d", field.name, field.value)
		}
		if field.value > 0 && field.dst != nil {
			*field.dst = field.value
		}
	}
	return nil
}

// ApplyCentralConfigPolicyPatch overlays non-zero policy fields from a
// central-config snapshot onto a target PlatformPolicy without mutating
// unrelated fields.
func ApplyCentralConfigPolicyPatch(policy *domain.PlatformPolicy, patch CentralConfigPolicyPatch) {
	if policy == nil {
		return
	}
	if patch.HeartbeatIntervalMS > 0 {
		policy.HeartbeatIntervalMs = patch.HeartbeatIntervalMS
	}
	if patch.AcceptTTLMS > 0 {
		policy.AcceptTTLMs = patch.AcceptTTLMS
	}
	if patch.RunningLeaseTTLMS > 0 {
		policy.RunningLeaseTTLMs = patch.RunningLeaseTTLMS
	}
	if patch.ReaperIntervalMS > 0 {
		policy.ReaperIntervalMs = patch.ReaperIntervalMS
	}
	if patch.FailoverBudgetMS > 0 {
		policy.FailoverBudgetMs = patch.FailoverBudgetMS
	}
	if patch.SelfFenceMarginMS > 0 {
		policy.SelfFenceMarginMs = patch.SelfFenceMarginMS
	}
	if patch.NodeJWTMaxTTLSec > 0 {
		policy.NodeJWTMaxTTLSec = patch.NodeJWTMaxTTLSec
	}
}
