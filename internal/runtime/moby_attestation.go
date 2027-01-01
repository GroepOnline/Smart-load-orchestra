package runtime

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/sigstoreverify"
	"github.com/sigstore/sigstore-go/pkg/root"
)

type mobySigstorePolicy struct {
	trustedMaterial              root.TrustedMaterial
	attestationDir               string
	expectedIssuer               string
	expectedRepo                 string
	expectedSignerWorkflow       string
	allowInlineAttestationBundle bool
}

func resolveMobyTrustedMaterial(cfg MobyRootlessConfig) (root.TrustedMaterial, error) {
	if cfg.TrustedMaterial != nil {
		return cfg.TrustedMaterial, nil
	}
	if strings.TrimSpace(cfg.TrustedRootFile) != "" {
		return sigstoreverify.LoadTrustedRootFile(strings.TrimSpace(cfg.TrustedRootFile))
	}
	return nil, nil
}

func (p mobySigstorePolicy) validate() error {
	if p.trustedMaterial == nil {
		return errors.New("runtime: moby-rootless requires Sigstore TrustedMaterial or TrustedRootFile")
	}
	if strings.TrimSpace(p.expectedIssuer) == "" {
		return errors.New("runtime: moby-rootless requires ExpectedIssuer")
	}
	if strings.TrimSpace(p.expectedRepo) == "" {
		return errors.New("runtime: moby-rootless requires ExpectedRepo")
	}
	attDir := strings.TrimSpace(p.attestationDir)
	if attDir == "" {
		return errors.New("runtime: moby-rootless requires AttestationDir")
	}
	if strings.ContainsAny(attDir, "\x00\r\n") {
		return errors.New("runtime: moby-rootless AttestationDir contains a control character")
	}
	if !filepath.IsAbs(attDir) {
		return fmt.Errorf("runtime: moby-rootless AttestationDir %q must be an absolute path", attDir)
	}
	return nil
}

func (p mobySigstorePolicy) verifyImageAttestationOffline(spec map[string]any, imageDigest string) (sigstoreverify.VerifiedBundle, error) {
	if err := p.validate(); err != nil {
		return sigstoreverify.VerifiedBundle{}, fmt.Errorf("%w: %w", ErrImageUnverified, err)
	}
	if err := p.validatePinnedSpecOverrides(spec); err != nil {
		return sigstoreverify.VerifiedBundle{}, err
	}
	sourceSHA, err := optionalSpecString(spec, "expected_source_sha")
	if err != nil {
		return sigstoreverify.VerifiedBundle{}, err
	}
	sourceRef, err := optionalSpecString(spec, "expected_source_ref")
	if err != nil {
		return sigstoreverify.VerifiedBundle{}, err
	}
	rawBundle, err := p.loadAttestationBundle(spec, imageDigest)
	if err != nil {
		return sigstoreverify.VerifiedBundle{}, fmt.Errorf("%w: %w", ErrImageUnverified, err)
	}
	opts := sigstoreverify.BundleOptions{
		ExpectedDigest:         imageDigest,
		ExpectedIssuer:         p.expectedIssuer,
		ExpectedRepo:           p.expectedRepo,
		ExpectedSignerWorkflow: p.expectedSignerWorkflow,
		ExpectedSourceSHA:      sourceSHA,
		ExpectedSourceRef:      sourceRef,
		TrustedMaterial:        p.trustedMaterial,
	}
	verified, err := sigstoreverify.VerifyOfflineBundle(rawBundle, opts)
	if err != nil {
		return sigstoreverify.VerifiedBundle{}, fmt.Errorf("%w: %w", ErrImageUnverified, err)
	}
	return verified, nil
}

func (p mobySigstorePolicy) validatePinnedSpecOverrides(spec map[string]any) error {
	if spec == nil {
		return nil
	}
	for _, check := range []struct {
		key    string
		pinned string
	}{
		{key: "oidc_issuer", pinned: p.expectedIssuer},
		{key: "expected_repo", pinned: p.expectedRepo},
		{key: "expected_signer_workflow", pinned: p.expectedSignerWorkflow},
	} {
		val, err := optionalSpecString(spec, check.key)
		if err != nil {
			return err
		}
		if val != "" && val != check.pinned {
			return fmt.Errorf("%w: isolation spec %s %q does not match operator-pinned value", ErrImageUnverified, check.key, val)
		}
	}
	return nil
}

func optionalSpecString(spec map[string]any, key string) (string, error) {
	if spec == nil {
		return "", nil
	}
	raw, exists := spec[key]
	if !exists || raw == nil {
		return "", nil
	}
	val, ok := raw.(string)
	if !ok {
		return "", fmt.Errorf("%w: isolation spec %s must be a string", ErrImageUnverified, key)
	}
	return strings.TrimSpace(val), nil
}

func (p mobySigstorePolicy) loadAttestationBundle(spec map[string]any, imageDigest string) (json.RawMessage, error) {
	if spec != nil {
		if raw, exists := spec["attestation_bundle"]; exists && raw != nil {
			if !p.allowInlineAttestationBundle {
				return nil, errors.New("inline attestation_bundle is rejected by operator policy")
			}
			switch v := raw.(type) {
			case string:
				if strings.TrimSpace(v) != "" {
					return json.RawMessage(v), nil
				}
			default:
				encoded, err := json.Marshal(v)
				if err != nil {
					return nil, fmt.Errorf("encode inline attestation bundle: %w", err)
				}
				return encoded, nil
			}
		}
	}
	if p.attestationDir == "" {
		return nil, errors.New("local attestation directory is required")
	}
	hexDigest := strings.TrimPrefix(imageDigest, "sha256:")
	bundlePath := filepath.Join(p.attestationDir, hexDigest+".sigstore.json")
	raw, err := os.ReadFile(bundlePath) //nolint:gosec // digest-derived path under operator-configured attestation directory
	if err != nil {
		return nil, fmt.Errorf("read local attestation bundle %q: %w", bundlePath, err)
	}
	return raw, nil
}
