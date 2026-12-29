package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

const minOCIPublishTimeoutMinutes = 35

func TestChefRelayDockerfileUsesNativeCrossCompile(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	raw, err := os.ReadFile(filepath.Join(root, "Dockerfile.chef-relay"))
	if err != nil {
		t.Fatalf("read Dockerfile.chef-relay: %v", err)
	}
	content := string(raw)

	builderStage, runtimeStage := splitChefRelayStages(t, content)

	builderFromRe := regexp.MustCompile(`(?m)^FROM\s+--platform=\$BUILDPLATFORM\s+\S+@sha256:[0-9a-f]{64}\s+AS\s+builder\s*$`)
	if !builderFromRe.MatchString(builderStage) {
		t.Errorf("builder stage must use FROM --platform=$BUILDPLATFORM <image>@sha256:<digest> AS builder")
	}

	modDownloadIdx := strings.Index(builderStage, "RUN go mod download")
	targetOSIdx := strings.Index(builderStage, "ARG TARGETOS")
	targetArchIdx := strings.Index(builderStage, "ARG TARGETARCH")
	if modDownloadIdx < 0 || targetOSIdx < 0 || targetArchIdx < 0 {
		t.Fatalf("builder stage missing required directives (modDownload=%d targetOS=%d targetArch=%d)", modDownloadIdx, targetOSIdx, targetArchIdx)
	}
	if modDownloadIdx > targetOSIdx || modDownloadIdx > targetArchIdx {
		t.Errorf("RUN go mod download (idx=%d) must appear before ARG TARGETOS (%d) and ARG TARGETARCH (%d) so module download runs once on $BUILDPLATFORM", modDownloadIdx, targetOSIdx, targetArchIdx)
	}

	for _, want := range []string{
		"CGO_ENABLED=0",
		"GOOS=${TARGETOS}",
		"GOARCH=${TARGETARCH}",
		"go build -trimpath",
		"-o /out/chef-relay ./cmd/chef-relay",
	} {
		if !strings.Contains(builderStage, want) {
			t.Errorf("builder stage missing native cross-compile directive %q", want)
		}
	}

	verifyChefRelayRuntimeStage(t, runtimeStage)
}

func splitChefRelayStages(t *testing.T, content string) (string, string) {
	t.Helper()
	fromRe := regexp.MustCompile(`(?m)^FROM\s+`)
	locs := fromRe.FindAllStringIndex(content, -1)
	if len(locs) != 2 {
		t.Fatalf("expected exactly 2 FROM stages in Dockerfile.chef-relay, got %d", len(locs))
	}
	return content[locs[0][0]:locs[1][0]], content[locs[1][0]:]
}

func verifyChefRelayRuntimeStage(t *testing.T, runtimeStage string) {
	t.Helper()
	runtimeFromRe := regexp.MustCompile(`(?m)^FROM\s+\S+@sha256:[0-9a-f]{64}\s*$`)
	if !runtimeFromRe.MatchString(runtimeStage) {
		t.Errorf("runtime stage must use a @sha256-pinned base image")
	}
	runtimeRunRe := regexp.MustCompile(`(?m)^RUN\s+`)
	if runtimeRunRe.MatchString(runtimeStage) {
		t.Errorf("runtime stage must not contain RUN instructions (avoids QEMU emulation during multi-arch packaging)")
	}
	for _, want := range []string{
		`org.opencontainers.image.version="${VERSION}"`,
		`org.opencontainers.image.revision="${COMMIT}"`,
		`org.opencontainers.image.created="${BUILD_DATE}"`,
		"COPY --from=builder /out/chef-relay /usr/local/bin/chef-relay",
	} {
		if !strings.Contains(runtimeStage, want) {
			t.Errorf("runtime stage missing %q", want)
		}
	}
}

func TestPublishOCIImageWorkflowTimeoutAndBuildxContract(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	releaseDoc := loadYAMLMap(t, filepath.Join(root, ".github/workflows/release.yml"))
	jobs := releaseDoc["jobs"].(map[string]any)
	publishJob := jobs["publish-oci-image"].(map[string]any)

	timeoutVal, ok := publishJob["timeout-minutes"].(int)
	if !ok {
		t.Fatalf("publish-oci-image timeout-minutes must be an integer, got %T (%v)", publishJob["timeout-minutes"], publishJob["timeout-minutes"])
	}
	if timeoutVal < minOCIPublishTimeoutMinutes {
		t.Errorf("publish-oci-image timeout-minutes=%d, want >= %d for cold multi-arch build + push + attest headroom", timeoutVal, minOCIPublishTimeoutMinutes)
	}

	publishStep := workflowStepByID(t, publishJob, "oci_publish")
	script, _ := publishStep["run"].(string)
	for _, want := range []string{
		"--platform linux/amd64,linux/arm64",
		"--file Dockerfile.chef-relay",
		"--provenance=mode=max",
		"--sbom=true",
		`docker buildx rm -f "$builder"`,
	} {
		if !strings.Contains(script, want) {
			t.Errorf("oci_publish step missing %q", want)
		}
	}
}
