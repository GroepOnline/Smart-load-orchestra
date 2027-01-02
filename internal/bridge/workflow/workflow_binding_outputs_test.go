package workflow

import (
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestPortableWorkflowOutputsAndNeedsTranslation(t *testing.T) {
	content := []byte(`name: cloudflare-pr19-deployment-verifier-ci
on:
  push:
    branches: [main]
jobs:
  deploy:
    runs-on: ubuntu-latest
    outputs:
      preview_url: ${{ steps.emit.outputs.preview_url }}
      release_sha: ${{ steps.emit.outputs.release_sha }}
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - id: emit
        name: Emit preview URL
        run: echo "preview_url=https://pr19.workers.dev" >> "$GITHUB_OUTPUT"
  verify:
    runs-on: ubuntu-latest
    needs: deploy
    env:
      PREVIEW_URL: ${{ needs.deploy.outputs.preview_url }}
      RELEASE_SHA: ${{ needs.deploy.outputs.release_sha }}
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - name: Verify deployment
        run: curl -fsS "$PREVIEW_URL/health" && echo "$RELEASE_SHA"
`)
	blobSHA := gitBlobSHA1(content)

	deployBinding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(
		content, blobSHA, "deploy", `echo "preview_url=https://pr19.workers.dev" >> "$GITHUB_OUTPUT"`, nil, nil,
	)
	if err != nil {
		t.Fatalf("deploy job binding failed: %v", err)
	}
	if deployBinding.Outputs["preview_url"] != "${{ steps.emit.outputs.preview_url }}" {
		t.Fatalf("deploy outputs=%#v", deployBinding.Outputs)
	}

	verifyCmd := `curl -fsS "$PREVIEW_URL/health" && echo "$RELEASE_SHA"`
	verifyBinding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(
		content, blobSHA, "verify", verifyCmd, nil, nil,
	)
	if err != nil {
		t.Fatalf("verify job binding failed: %v", err)
	}
	gotInputs := verifyBinding.OutputInputsByNeed["deploy"]
	if len(gotInputs) < 2 {
		t.Fatalf("expected >=2 OutputInputs for deploy, got %#v", gotInputs)
	}
	deps, err := BuildWorkflowDependsOn(verifyBinding.Needs, map[string]string{"deploy": "job_01J00000000000000000000001"}, verifyBinding.OutputInputsByNeed)
	if err != nil {
		t.Fatalf("BuildWorkflowDependsOn: %v", err)
	}
	if len(deps) != 1 || deps[0].JobID != "job_01J00000000000000000000001" {
		t.Fatalf("unexpected deps: %#v", deps)
	}
	wantEnvBinding := domain.OutputInput{Key: "preview_url", Env: "PREVIEW_URL", NeedsJobID: "deploy", Required: true}
	foundEnv := false
	for _, in := range deps[0].OutputInputs {
		if in == wantEnvBinding {
			foundEnv = true
		}
	}
	if !foundEnv {
		t.Fatalf("missing expected env output binding %#v in %#v", wantEnvBinding, deps[0].OutputInputs)
	}
}

func TestPortableWorkflowOutputsFailClosedOnUnsupportedRefs(t *testing.T) {
	cases := map[string]struct {
		yaml    string
		jobID   string
		command string
	}{
		"undeclared need in env": {
			yaml: `jobs:
  build:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: echo ok
  verify:
    env:
      URL: ${{ needs.build.outputs.url }}
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: echo ok
`,
			jobID: "verify", command: "echo ok",
		},
		"unsupported GITHUB_ENV still rejected": {
			yaml: `jobs:
  build:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: echo "A=1" >> "$GITHUB_ENV"
`,
			jobID: "build", command: `echo "A=1" >> "$GITHUB_ENV"`,
		},
		"unsupported GITHUB_OUTPUT_EXTRA still rejected": {
			yaml: `jobs:
  build:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: echo "$GITHUB_OUTPUT_EXTRA"
`,
			jobID: "build", command: `echo "$GITHUB_OUTPUT_EXTRA"`,
		},
		"inline needs expression in run rejected": {
			yaml: `jobs:
  deploy:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: echo "preview_url=https://pr19.workers.dev" >> "$GITHUB_OUTPUT"
  verify:
    needs: deploy
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: curl -fsS "${{ needs.deploy.outputs.preview_url }}/health"
`,
			jobID: "verify", command: `curl -fsS "${{ needs.deploy.outputs.preview_url }}/health"`,
		},
		"secrets expression in run still rejected": {
			yaml: `jobs:
  build:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: echo "${{ secrets.API_KEY }}"
`,
			jobID: "build", command: `echo "${{ secrets.API_KEY }}"`,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			content := []byte(tc.yaml)
			_, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), tc.jobID, tc.command, nil, nil)
			if err == nil {
				t.Fatalf("expected %s to fail closed", name)
			}
			if name == "inline needs expression in run rejected" && !strings.Contains(err.Error(), "env:") {
				t.Fatalf("expected actionable env: migration guidance, got %v", err)
			}
		})
	}
}
