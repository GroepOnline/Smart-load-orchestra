package workflow

import (
	"slices"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestPortableWorkflowServicesBinding(t *testing.T) {
	t.Parallel()
	const (
		pgImg     = "ghcr.io/groeponline/postgres@sha256:1111111111111111111111111111111111111111111111111111111111111111"
		valkeyImg = "ghcr.io/groeponline/valkey@sha256:2222222222222222222222222222222222222222222222222222222222222222"
	)
	approved := map[string]domain.ServiceTemplate{
		"postgres-16": {
			Image:     pgImg,
			Ports:     []int{5432},
			Resources: domain.Resources{CPUMillis: 1000, MemoryBytes: 512 << 20},
		},
		"valkey-8": {
			Image:     valkeyImg,
			Ports:     []int{6379},
			Resources: domain.Resources{CPUMillis: 500, MemoryBytes: 256 << 20},
		},
		"postgres-alt": {
			Image:     pgImg,
			Ports:     []int{5432},
			Resources: domain.Resources{CPUMillis: 500, MemoryBytes: 256 << 20},
		},
	}

	validYAML := []byte("jobs:\n" +
		"  integration:\n" +
		"    runs-on: ubuntu-latest\n" +
		"    services:\n" +
		"      valkey-8:\n" +
		"        image: " + valkeyImg + "\n" +
		"      postgres-16:\n" +
		"        image: " + pgImg + "\n" +
		"    steps:\n" +
		"      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1\n" +
		"        with:\n" +
		"          persist-credentials: false\n" +
		"      - run: go test ./...\n")

	binding, err := derivePortableWorkflowExecutionBindingWithServices(validYAML, gitBlobSHA1(validYAML), "integration", "go test ./...", nil, nil, approved)
	if err != nil {
		t.Fatalf("expected approved services workflow to bind: %v", err)
	}
	if !slices.Equal(binding.ServiceRefs, []string{"postgres-16", "valkey-8"}) {
		t.Fatalf("ServiceRefs = %v, want [postgres-16 valkey-8]", binding.ServiceRefs)
	}

	// Default binding without approved profile templates fails closed.
	if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(validYAML, gitBlobSHA1(validYAML), "integration", "go test ./...", nil, nil); err == nil {
		t.Fatal("expected services to fail closed when no approved templates are provided")
	}

	failCases := map[string]string{
		"unapproved service name": "services:\n      mysql-8:\n        image: " + pgImg + "\n",
		"mismatched digest":       "services:\n      postgres-16:\n        image: " + valkeyImg + "\n",
		"tag-only image":          "services:\n      postgres-16:\n        image: postgres:16\n",
		"custom ports option":     "services:\n      postgres-16:\n        image: " + pgImg + "\n        ports:\n          - 5432:5432\n",
		"custom env option":       "services:\n      postgres-16:\n        image: " + pgImg + "\n        env:\n          FOO: bar\n",
		"custom options key":      "services:\n      postgres-16:\n        image: " + pgImg + "\n        options: --health-cmd pg_isready\n",
		"colliding loopback port": "services:\n      postgres-16:\n        image: " + pgImg + "\n      postgres-alt:\n        image: " + pgImg + "\n",
	}
	for name, svcBlock := range failCases {
		t.Run(name, func(t *testing.T) {
			raw := []byte("jobs:\n" +
				"  integration:\n" +
				"    runs-on: ubuntu-latest\n" +
				"    " + svcBlock +
				"    steps:\n" +
				"      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1\n" +
				"        with:\n" +
				"          persist-credentials: false\n" +
				"      - run: go test ./...\n")
			if _, err := derivePortableWorkflowExecutionBindingWithServices(raw, gitBlobSHA1(raw), "integration", "go test ./...", nil, nil, approved); err == nil {
				t.Fatalf("%s: expected workflow services binding to fail closed", name)
			}
		})
	}
}
