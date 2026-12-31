package release

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/sigstoreverify"
	"github.com/sigstore/sigstore-go/pkg/root"
)

func resolveTrustedMaterial(ctx context.Context, cfg AttestationConfig) (root.TrustedMaterial, error) {
	if cfg.TrustedMaterial != nil {
		return cfg.TrustedMaterial, nil
	}
	if cfg.TrustedRootFile != "" {
		raw, err := os.ReadFile(cfg.TrustedRootFile)
		if err != nil {
			return nil, fmt.Errorf("read trusted root file %q: %w", cfg.TrustedRootFile, err)
		}
		return parseTrustedRootMaterial(raw)
	}
	return loadTrustedRootFromGH(ctx)
}

func loadTrustedRootFromGH(ctx context.Context) (root.TrustedMaterial, error) {
	cmd := exec.CommandContext(ctx, "gh", "attestation", "trusted-root")
	out, err := cmd.Output()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && len(exitErr.Stderr) > 0 {
			return nil, fmt.Errorf("gh attestation trusted-root failed: %s", strings.TrimSpace(string(exitErr.Stderr)))
		}
		return nil, fmt.Errorf("gh attestation trusted-root failed: %w", err)
	}
	return parseTrustedRootMaterial(out)
}

func parseTrustedRootMaterial(raw []byte) (root.TrustedMaterial, error) {
	return sigstoreverify.ParseTrustedRootJSON(raw)
}
