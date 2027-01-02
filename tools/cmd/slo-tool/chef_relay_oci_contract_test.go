package main

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

const minOCIPublishTimeoutMinutes = 35

var expectedOCIServices = []string{
	"chef-server",
	"chef-relay",
	"chef-runner",
	"chef-bridge",
	"chef-otlp-gateway",
}

func TestAllServiceDockerfilesUseNativeCrossCompile(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	builderFromRe := regexp.MustCompile(`(?m)^FROM\s+--platform=\$BUILDPLATFORM\s+\S+@sha256:[0-9a-f]{64}\s+AS\s+builder\s*$`)

	for _, svc := range expectedOCIServices {
		t.Run(svc, func(t *testing.T) {
			t.Parallel()
			filename := "Dockerfile." + svc
			raw, err := os.ReadFile(filepath.Join(root, filename))
			if err != nil {
				t.Fatalf("read %s: %v", filename, err)
			}
			content := string(raw)
			builderStage, runtimeStage := splitDockerfileStages(t, filename, content)

			if !builderFromRe.MatchString(builderStage) {
				t.Errorf("%s builder stage must use FROM --platform=$BUILDPLATFORM <image>@sha256:<digest> AS builder", filename)
			}

			modDownloadIdx := strings.Index(builderStage, "RUN go mod download")
			targetOSIdx := strings.Index(builderStage, "ARG TARGETOS")
			targetArchIdx := strings.Index(builderStage, "ARG TARGETARCH")
			if modDownloadIdx < 0 || targetOSIdx < 0 || targetArchIdx < 0 {
				t.Fatalf("%s builder stage missing required directives (modDownload=%d targetOS=%d targetArch=%d)", filename, modDownloadIdx, targetOSIdx, targetArchIdx)
			}
			if modDownloadIdx > targetOSIdx || modDownloadIdx > targetArchIdx {
				t.Errorf("%s RUN go mod download (idx=%d) must appear before ARG TARGETOS (%d) and ARG TARGETARCH (%d)", filename, modDownloadIdx, targetOSIdx, targetArchIdx)
			}

			for _, want := range []string{
				"CGO_ENABLED=0",
				"GOOS=${TARGETOS}",
				"GOARCH=${TARGETARCH}",
				"go build -trimpath",
				"-o /out/" + svc + " ./cmd/" + svc,
			} {
				if !strings.Contains(builderStage, want) {
					t.Errorf("%s builder stage missing native cross-compile directive %q", filename, want)
				}
			}
			for _, unusedArg := range []string{"ARG COMMIT=", "ARG BUILD_DATE="} {
				if strings.Contains(builderStage, unusedArg) && !strings.Contains(builderStage, "${COMMIT}") && !strings.Contains(builderStage, "${BUILD_DATE}") {
					t.Errorf("%s builder stage declares unused %s", filename, unusedArg)
				}
			}

			verifyServiceRuntimeStage(t, filename, svc, runtimeStage)
		})
	}
}

func splitDockerfileStages(t *testing.T, filename, content string) (string, string) {
	t.Helper()
	fromRe := regexp.MustCompile(`(?m)^FROM\s+`)
	locs := fromRe.FindAllStringIndex(content, -1)
	if len(locs) != 2 {
		t.Fatalf("expected exactly 2 FROM stages in %s, got %d", filename, len(locs))
	}
	return content[locs[0][0]:locs[1][0]], content[locs[1][0]:]
}

func verifyServiceRuntimeStage(t *testing.T, filename, svc, runtimeStage string) {
	t.Helper()
	runtimeFromRe := regexp.MustCompile(`(?m)^FROM\s+\S+@sha256:[0-9a-f]{64}\s*$`)
	if !runtimeFromRe.MatchString(runtimeStage) {
		t.Errorf("%s runtime stage must use a @sha256-pinned base image", filename)
	}
	runtimeRunRe := regexp.MustCompile(`(?m)^RUN\s+`)
	if runtimeRunRe.MatchString(runtimeStage) {
		t.Errorf("%s runtime stage must not contain RUN instructions (avoids QEMU emulation during multi-arch packaging)", filename)
	}
	for _, want := range []string{
		`org.opencontainers.image.title="` + svc + `"`,
		`org.opencontainers.image.version="${VERSION}"`,
		`org.opencontainers.image.revision="${COMMIT}"`,
		`org.opencontainers.image.created="${BUILD_DATE}"`,
		"COPY --from=builder /out/" + svc + " /usr/local/bin/" + svc,
		"USER 10001:10001",
	} {
		if !strings.Contains(runtimeStage, want) {
			t.Errorf("%s runtime stage missing %q", filename, want)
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

	strategy, _ := publishJob["strategy"].(map[string]any)
	matrix, _ := strategy["matrix"].(map[string]any)
	rawServices, _ := matrix["service"].([]any)
	gotServices := make([]string, 0, len(rawServices))
	for _, s := range rawServices {
		if str, ok := s.(string); ok {
			gotServices = append(gotServices, str)
		}
	}
	if !slices.Equal(gotServices, expectedOCIServices) {
		t.Errorf("publish-oci-image matrix.service=%v, want %v", gotServices, expectedOCIServices)
	}

	publishStep := workflowStepByID(t, publishJob, "oci_publish")
	script, _ := publishStep["run"].(string)
	for _, want := range []string{
		`dockerfile="Dockerfile.${SERVICE}"`,
		"--platform linux/amd64,linux/arm64",
		`--file "$dockerfile"`,
		"--provenance=mode=max",
		"--sbom=true",
		`docker buildx rm -f "$builder"`,
	} {
		if !strings.Contains(script, want) {
			t.Errorf("oci_publish step missing %q", want)
		}
	}
}

func TestDeployComposeDefinitionsAndRetiredDeployScript(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	if _, err := os.Stat(filepath.Join(root, "deploy", "orchestra-dev", "deploy.sh")); !os.IsNotExist(err) {
		t.Errorf("deploy/orchestra-dev/deploy.sh must be retired in favor of slo-tool deploy")
	}
	for _, rel := range []string{
		"deploy/orchestra-dev/compose.yaml",
		"deploy/staging/compose.yaml",
		"deploy/production/compose.yaml",
	} {
		verifyComposeManifestContract(t, root, rel)
	}

	releaseDoc := loadYAMLMap(t, filepath.Join(root, ".github/workflows/release.yml"))
	jobs := releaseDoc["jobs"].(map[string]any)
	prodJob, ok := jobs["promote-production"].(map[string]any)
	if !ok {
		t.Fatal("release.yml missing promote-production job")
	}
	if prodJob["environment"] != "production" {
		t.Errorf("promote-production environment=%v, want \"production\"", prodJob["environment"])
	}
	if prodJob["if"] != "needs.validate-and-build.outputs.milestone_profile == 'm4' && needs.stage-m4-release.outputs.staging_verified == 'true'" {
		t.Errorf("promote-production if=%v", prodJob["if"])
	}
	prodStep := workflowStepByName(t, prodJob, "Promote attested images to production")
	prodRun, _ := prodStep["run"].(string)
	if !strings.Contains(prodRun, `slo-tool deploy promote`) || !strings.Contains(prodRun, `--dispatch-mode live`) || strings.Contains(prodRun, `--dispatch-mode active`) || !strings.Contains(prodRun, `slo-tool deploy verify-production`) || !strings.Contains(prodRun, `production_admission=true`) {
		t.Errorf("promote-production must run slo-tool deploy promote with --dispatch-mode live, verify-production, and record production_admission=true only after verification")
	}
	if strings.Contains(prodRun, `--dry-run`) || !strings.Contains(prodRun, `if [ -z "$PROD_SSH_TARGET" ]`) || !strings.Contains(prodRun, `production_admission=false`) {
		t.Errorf("promote-production must fail closed without --dry-run when PROD_SSH_TARGET is empty")
	}
	stageJob, ok := jobs["stage-m4-release"].(map[string]any)
	if !ok {
		t.Fatal("release.yml missing stage-m4-release job")
	}
	stageStep := workflowStepByName(t, stageJob, "Assemble manifest and execute staging blue-green rollout")
	stageRun, _ := stageStep["run"].(string)
	if !strings.Contains(stageRun, `slo-tool deploy verify-staging`) || !strings.Contains(stageRun, `staging_verified=false`) {
		t.Errorf("stage-m4-release must independently verify live staging report and emit staging_verified=false when target is missing")
	}
}

func verifyComposeManifestContract(t *testing.T, root, rel string) {
	t.Helper()
	doc := loadYAMLMap(t, filepath.Join(root, filepath.FromSlash(rel)))
	services, _ := doc["services"].(map[string]any)
	for _, svc := range []string{"valkey", "chef-server", "chef-relay", "chef-runner", "chef-bridge", "chef-otlp-gateway"} {
		if _, ok := services[svc]; !ok {
			t.Errorf("%s missing service %q", rel, svc)
		}
	}
	raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
	if err != nil {
		t.Fatalf("read %s: %v", rel, err)
	}
	text := string(raw)
	if strings.Contains(text, "/opt/orchestra/bin") {
		t.Errorf("%s must not bind-mount tarball binaries", rel)
	}
	if strings.Contains(text, "--pass health") || strings.Contains(text, ">health") {
		t.Errorf("%s must not hardcode plaintext health password", rel)
	}
	for _, want := range []string{
		"/run/secrets/valkey-health-password:ro",
		"REDISCLI_AUTH=",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("%s missing %q", rel, want)
		}
	}
	if rel == "deploy/production/compose.yaml" {
		if strings.Contains(text, ":-valkey:6379") {
			t.Errorf("%s must fail closed on ORCHESTRA_REDIS_ADDR instead of falling back to local valkey:6379", rel)
		}
		if strings.Contains(text, "orchestra-production-${ORCHESTRA_COLOR:-blue}-valkey-data") {
			t.Errorf("%s must not mount a color-named Valkey volume", rel)
		}
		if strings.Contains(text, "ORCHESTRA_DISPATCH_MODE:-active") {
			t.Errorf("%s must not default CHEF_DISPATCH_MODE to invalid active mode", rel)
		}
		for _, want := range []string{
			"profiles: [local-valkey]",
			"${ORCHESTRA_REDIS_ADDR:?",
			"name: orchestra-production-valkey-data",
			"CHEF_DISPATCH_MODE: ${ORCHESTRA_DISPATCH_MODE:-live}",
		} {
			if !strings.Contains(text, want) {
				t.Errorf("%s missing %q", rel, want)
			}
		}
	} else if !strings.Contains(text, "${ORCHESTRA_REDIS_ADDR:-valkey:6379}") {
		t.Errorf("%s missing %q", rel, "${ORCHESTRA_REDIS_ADDR:-valkey:6379}")
	}
}
