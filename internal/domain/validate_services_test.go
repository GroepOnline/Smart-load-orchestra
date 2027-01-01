package domain

import (
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain/services"
)

const testPinnedPGImage = "ghcr.io/groeponline/postgres@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func TestValidateJobServicesAcceptsValidServices(t *testing.T) {
	t.Parallel()
	svcs := []JobService{
		{
			Name:  "postgres",
			Image: testPinnedPGImage,
			Env:   map[string]string{"POSTGRES_PASSWORD": "test", "POSTGRES_DB": "app"},
			Ports: []int32{5432},
			Readiness: &services.JobServiceReadiness{
				TCPPort:         5432,
				TimeoutSeconds:  30,
				IntervalSeconds: 1,
			},
			Resources: &JobServiceResources{
				CPUMillis:   1000,
				MemoryBytes: 1 << 30,
			},
		},
		{
			Name:  "valkey-cache",
			Image: "ghcr.io/groeponline/valkey@sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789",
			Ports: []int32{6379},
		},
	}
	if err := ValidateJobServices(svcs); err != nil {
		t.Fatalf("ValidateJobServices unexpected error: %v", err)
	}
	cloned := CloneJobServices(svcs)
	cloned[0].Env["POSTGRES_PASSWORD"] = "mutated"
	cloned[0].Ports[0] = 9999
	if svcs[0].Env["POSTGRES_PASSWORD"] != "test" || svcs[0].Ports[0] != 5432 {
		t.Fatal("CloneJobServices did not deep-copy env and ports")
	}
}

func TestValidateJobServicesRejectsInvalidInputs(t *testing.T) {
	t.Parallel()
	tooMany := make([]JobService, services.MaxJobServices+1)
	for i := range tooMany {
		tooMany[i] = JobService{Name: "svc-" + string(rune('a'+i)), Image: testPinnedPGImage}
	}
	cases := []struct {
		name     string
		services []JobService
	}{
		{name: "too many services", services: tooMany},
		{name: "invalid DNS alias uppercase", services: []JobService{{Name: "Postgres", Image: testPinnedPGImage}}},
		{name: "invalid DNS alias leading hyphen", services: []JobService{{Name: "-db", Image: testPinnedPGImage}}},
		{name: "reserved localhost", services: []JobService{{Name: "localhost", Image: testPinnedPGImage}}},
		{name: "duplicate names", services: []JobService{{Name: "db", Image: testPinnedPGImage}, {Name: "db", Image: testPinnedPGImage}}},
		{name: "unpinned tag image", services: []JobService{{Name: "db", Image: "postgres:16"}}},
		{name: "expression in image", services: []JobService{{Name: "db", Image: "ghcr.io/${{ inputs.img }}@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}}},
		{name: "forbidden env name", services: []JobService{{Name: "db", Image: testPinnedPGImage, Env: map[string]string{"GITHUB_TOKEN": "x"}}}},
		{name: "dynamic env value", services: []JobService{{Name: "db", Image: testPinnedPGImage, Env: map[string]string{"DB_PASS": "${{ secrets.PW }}"}}}},
		{name: "duplicate port", services: []JobService{{Name: "db", Image: testPinnedPGImage, Ports: []int32{5432, 5432}}}},
		{name: "port out of range", services: []JobService{{Name: "db", Image: testPinnedPGImage, Ports: []int32{0}}}},
		{name: "readiness interval exceeds timeout", services: []JobService{{Name: "db", Image: testPinnedPGImage, Readiness: &services.JobServiceReadiness{TimeoutSeconds: 5, IntervalSeconds: 10}}}},
		{name: "cpu exceeds per-sidecar cap", services: []JobService{{Name: "db", Image: testPinnedPGImage, Resources: &JobServiceResources{CPUMillis: services.MaxJobServiceCPUMillis + 1}}}},
		{name: "memory exceeds per-sidecar cap", services: []JobService{{Name: "db", Image: testPinnedPGImage, Resources: &JobServiceResources{MemoryBytes: services.MaxJobServiceMemoryBytes + 1}}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if err := ValidateJobServices(tc.services); err == nil {
				t.Fatalf("%s: expected validation error, got nil", tc.name)
			}
		})
	}
}

func TestValidateCombinedServiceResourcesCapsAgainstHostCeiling(t *testing.T) {
	t.Parallel()
	svcs := []JobService{
		{Name: "db", Image: testPinnedPGImage, Resources: &JobServiceResources{CPUMillis: 1500, MemoryBytes: 2 << 30}},
		{Name: "cache", Image: testPinnedPGImage, Resources: &JobServiceResources{CPUMillis: 1000, MemoryBytes: 1 << 30}},
	}
	if f, msg := services.ValidateCombinedResources(2000, 2<<30, svcs, 5000, 6<<30); f != "" {
		t.Fatalf("within ceiling unexpectedly failed: %s: %s", f, msg)
	}
	if f, msg := services.ValidateCombinedResources(2000, 2<<30, svcs, 4000, 6<<30); f == "" || !strings.Contains(msg, "CPU") {
		t.Fatalf("expected CPU ceiling error, got %q: %q", f, msg)
	}
	if f, msg := services.ValidateCombinedResources(2000, 2<<30, svcs, 5000, 4<<30); f == "" || !strings.Contains(msg, "memory") {
		t.Fatalf("expected memory ceiling error, got %q: %q", f, msg)
	}
}
