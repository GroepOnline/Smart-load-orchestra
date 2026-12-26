package main

import (
	"context"
	"fmt"
	"io"
	"os"

	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/release"
)

func runCheckAttestations(args []string, stderr io.Writer) int {
	fs := newFlagSet("check-attestations", stderr)
	repo := fs.String("repo", "", "GitHub repository in owner/repo format")
	digests := fs.StringSlice("digest", nil, "Subject sha256:<hex> digest(s) to verify")
	tag := fs.String("tag", "", "Release tag (e.g. v0.1.0-m4) for full release and OCI attestation check")
	owner := fs.String("owner", "", "Lowercase GHCR repository owner (required with --tag)")
	version := fs.String("version", "", "OCI image version tag without v prefix (required with --tag)")
	apiURL := fs.String("api-url", "", "Optional GitHub API base URL override")
	ghcrBaseURL := fs.String("ghcr-base-url", "", "Optional GHCR base URL override")
	signerWorkflow := fs.String("signer-workflow", "", "Expected signer workflow in owner/repo/.github/workflows/<file> format (default: <repo>/.github/workflows/release.yml)")
	trustedRoot := fs.String("trusted-root", "", "Optional path to Sigstore trusted_root.json or PEM root bundle (default: gh attestation trusted-root)")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	if *repo == "" {
		_, _ = fmt.Fprintln(stderr, "check-attestations: --repo is required")
		return 2
	}
	if len(*digests) == 0 && (*tag == "" || *owner == "" || *version == "") {
		_, _ = fmt.Fprintln(stderr, "check-attestations: specify --digest or all of --tag, --owner, and --version")
		return 2
	}
	token := os.Getenv("GH_TOKEN")
	if token == "" {
		token = os.Getenv("GITHUB_TOKEN")
	}
	cfg := release.AttestationConfig{
		Repo:            *repo,
		Tag:             *tag,
		Owner:           *owner,
		ImageVersion:    *version,
		Digests:         *digests,
		SignerWorkflow:  *signerWorkflow,
		TrustedRootFile: *trustedRoot,
		Actor:           os.Getenv("GITHUB_ACTOR"),
		Token:           token,
		APIBaseURL:      *apiURL,
		GHCRBaseURL:     *ghcrBaseURL,
	}
	return release.CheckAttestations(context.Background(), cfg, stderr)
}
