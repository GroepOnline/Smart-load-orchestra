package auth

import (
	"crypto/subtle"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth/dpopfast"
	"github.com/GroepOnline/Smart-load-orchestra/internal/auth/dpopproxy"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

// DPoPVerifierConfig configures server-side RFC 9449 DPoP proof verification.
type DPoPVerifierConfig struct {
	// ClockSkew bounds how far a proof's iat claim may deviate from Now
	// (Class-C policy, required > 0).
	ClockSkew time.Duration
	// ReplayStore optionally tracks seen (jti, thumbprint) tuples to block
	// proof replays within the configured replay TTL.
	ReplayStore DPoPReplayStore
	// ReplayMetrics optionally records replay rejections, capacity rejections,
	// and store errors for Prometheus exposition.
	ReplayMetrics *DPoPReplayMetrics
	// Plane identifies the server plane label used when recording ReplayMetrics.
	Plane string
	// PublicBaseURL, when non-empty, supplies the canonical scheme, host, and
	// optional base path prefix used to normalize expected htu values behind a
	// reverse proxy.
	PublicBaseURL string
	// TrustProxyHeaders, when true and PublicBaseURL is empty, uses
	// X-Forwarded-Proto and X-Forwarded-Host from trusted reverse proxies to
	// reconstruct the external URL for htu validation.
	TrustProxyHeaders bool
	// TrustedProxyCIDRs restricts which direct peer IP addresses/CIDRs may
	// supply forwarded proxy headers when TrustProxyHeaders is true. Empty
	// defaults fail-closed to loopback (127.0.0.1/32 and ::1/128).
	TrustedProxyCIDRs []string
	// Now returns the current time; nil uses clock.Now.
	Now func() time.Time
}

// DPoPVerifier verifies RFC 9449 DPoP proof JWTs (ES256 and EdDSA only) and
// enforces cnf.jkt key-binding and replay protection.
type DPoPVerifier struct {
	cfg              DPoPVerifierConfig
	publicBase       *url.URL
	publicBaseOrigin string
	publicBasePath   string
	trustedProxies   []netip.Prefix
}

// NewDPoPVerifier validates cfg and returns a DPoPVerifier.
func NewDPoPVerifier(cfg DPoPVerifierConfig) (*DPoPVerifier, error) {
	if cfg.ClockSkew <= 0 {
		return nil, fmt.Errorf("auth: DPoP clock skew must be positive (Class-C policy)")
	}
	trustedProxies, err := dpopproxy.ParseTrustedProxyCIDRs(cfg.TrustedProxyCIDRs, cfg.TrustProxyHeaders)
	if err != nil {
		return nil, err
	}
	var publicBase *url.URL
	var publicBaseOrigin, publicBasePath string
	if trimmed := strings.TrimSpace(cfg.PublicBaseURL); trimmed != "" {
		normalized, err := pkgauth.NormalizeDPoPHTU(trimmed)
		if err != nil {
			return nil, fmt.Errorf("auth: invalid DPoP public base URL: %w", err)
		}
		parsed, err := url.Parse(normalized)
		if err != nil {
			return nil, fmt.Errorf("auth: invalid DPoP public base URL: %w", err)
		}
		publicBase = parsed
		publicBaseOrigin = parsed.Scheme + "://" + parsed.Host
		publicBasePath = strings.TrimRight(parsed.Path, "/")
	}
	if cfg.Now == nil {
		cfg.Now = clock.Now
	}
	return &DPoPVerifier{
		cfg:              cfg,
		publicBase:       publicBase,
		publicBaseOrigin: publicBaseOrigin,
		publicBasePath:   publicBasePath,
		trustedProxies:   trustedProxies,
	}, nil
}

// VerifyProof validates an RFC 9449 DPoP proof JWT against request r,
// accessToken (ath), and expectedJKT (cnf.jkt).
func (v *DPoPVerifier) VerifyProof(r *http.Request, proof, accessToken, expectedJKT string) error {
	if v == nil || r == nil {
		return fmt.Errorf("%w: missing verifier or request", ErrInvalidDPoPProof)
	}
	hdrB64, payloadB64, sigB64, signingInput, ok := dpopfast.SplitCompactJWS(proof)
	if !ok {
		return fmt.Errorf("%w: proof must be a compact JWS", ErrInvalidDPoPProof)
	}
	thumbprint, err := dpopfast.VerifyHeaderAndSignature(hdrB64, sigB64, signingInput)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidDPoPProof, err)
	}
	expectedHTU, err := v.canonicalRequestHTU(r)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidDPoPProof, err)
	}
	jti, err := dpopfast.VerifyClaims(payloadB64, r.Method, expectedHTU, accessToken, v.cfg.Now(), v.cfg.ClockSkew)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidDPoPProof, err)
	}
	if expectedJKT != "" && subtle.ConstantTimeCompare([]byte(thumbprint), []byte(expectedJKT)) != 1 {
		return fmt.Errorf("%w: proof thumbprint does not match cnf.jkt", ErrDPoPBindingMismatch)
	}
	return v.checkReplay(r, jti, thumbprint)
}

func (v *DPoPVerifier) checkReplay(r *http.Request, jti, thumbprint string) error {
	if v.cfg.ReplayStore == nil {
		return nil
	}
	outcome, err := v.cfg.ReplayStore.CheckAndRecord(r.Context(), jti, thumbprint)
	if errors.Is(err, ErrInvalidDPoPProof) {
		return err
	}
	switch outcome {
	case DPoPReplayFresh:
		if err != nil {
			v.cfg.ReplayMetrics.RecordStoreError(v.cfg.Plane)
			return fmt.Errorf("%w: %w", ErrDPoPReplayUnavailable, err)
		}
		return nil
	case DPoPReplayDuplicate:
		v.cfg.ReplayMetrics.RecordReplayRejection(v.cfg.Plane)
		return fmt.Errorf("%w: duplicate jti", ErrDPoPProofReplayed)
	case DPoPReplayCapacityExceeded:
		v.cfg.ReplayMetrics.RecordCapacityRejection(v.cfg.Plane)
		return fmt.Errorf("%w: replay store at capacity", ErrDPoPReplayCapacityExceeded)
	case DPoPReplayUnavailable:
		v.cfg.ReplayMetrics.RecordStoreError(v.cfg.Plane)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrDPoPReplayUnavailable, err)
		}
		return ErrDPoPReplayUnavailable
	default:
		v.cfg.ReplayMetrics.RecordStoreError(v.cfg.Plane)
		return fmt.Errorf("%w: unknown replay store outcome", ErrDPoPReplayUnavailable)
	}
}

func (v *DPoPVerifier) canonicalRequestHTU(r *http.Request) (string, error) {
	reqPath := "/"
	if r.URL != nil && r.URL.Path != "" {
		reqPath = r.URL.Path
	}
	if v.publicBase != nil {
		return v.normalizeWithPublicBase(reqPath)
	}
	scheme, host := dpopproxy.ResolveRequestSchemeAndHost(r, v.cfg.TrustProxyHeaders, v.trustedProxies)
	if host == "" {
		return "", fmt.Errorf("request host is empty")
	}
	return dpopfast.NormalizeHTU(scheme + "://" + host + reqPath)
}

func (v *DPoPVerifier) normalizeWithPublicBase(reqPath string) (string, error) {
	path := reqPath
	if v.publicBasePath != "" && path != v.publicBasePath && !strings.HasPrefix(path, v.publicBasePath+"/") {
		if !strings.HasPrefix(path, "/") {
			path = "/" + path
		}
		path = v.publicBasePath + path
	}
	return dpopfast.NormalizeHTU(v.publicBaseOrigin + path)
}
