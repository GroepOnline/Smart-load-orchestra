package sidecar_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain/sidecar"
)

const testPinnedPGImage = "ghcr.io/groeponline/postgres@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func TestValidateServiceContainersValidAndClone(t *testing.T) {
	t.Parallel()
	services := []sidecar.ServiceContainer{
		{
			Name:  "postgres",
			Image: testPinnedPGImage,
			Env:   map[string]string{"POSTGRES_DB": "app_test"},
			Ports: []int32{5432},
			Readiness: &sidecar.ServiceReadinessCheck{
				TCPPort:    5432,
				TimeoutSec: 30,
				IntervalMs: 200,
			},
			Resources: &sidecar.ServiceResources{
				CPUMillis:   1000,
				MemoryBytes: 512 << 20,
			},
		},
	}
	if err := sidecar.ValidateServiceContainers(services, 2000, 2<<30); err != nil {
		t.Fatalf("ValidateServiceContainers valid case failed: %v", err)
	}
	cloned := sidecar.CloneServiceContainers(services)
	cloned[0].Env["POSTGRES_DB"] = "mutated"
	cloned[0].Ports[0] = 9999
	cloned[0].Readiness.TCPPort = 9999
	cloned[0].Resources.CPUMillis = 9999
	if services[0].Env["POSTGRES_DB"] != "app_test" || services[0].Ports[0] != 5432 || services[0].Readiness.TCPPort != 5432 || services[0].Resources.CPUMillis != 1000 {
		t.Fatalf("CloneServiceContainers aliased original slice: %+v", services[0])
	}
	if sidecar.CloneServiceContainers(nil) != nil {
		t.Fatal("CloneServiceContainers(nil) must return nil")
	}
}

func TestValidateServiceContainersRejections(t *testing.T) {
	t.Parallel()
	tooMany := make([]sidecar.ServiceContainer, 9)
	for i := range tooMany {
		tooMany[i] = sidecar.ServiceContainer{Name: fmt.Sprintf("svc-%d", i), Image: testPinnedPGImage}
	}
	cases := []struct {
		name       string
		services   []sidecar.ServiceContainer
		primaryCPU int64
		primaryMem int64
		wantSub    string
	}{
		{name: "too many services", services: tooMany, wantSub: "at most 8"},
		{name: "duplicate name", services: []sidecar.ServiceContainer{{Name: "db", Image: testPinnedPGImage}, {Name: "db", Image: testPinnedPGImage}}, wantSub: "duplicate service name"},
		{name: "invalid dns name uppercase", services: []sidecar.ServiceContainer{{Name: "Postgres", Image: testPinnedPGImage}}, wantSub: "invalid DNS alias"},
		{name: "reserved localhost name", services: []sidecar.ServiceContainer{{Name: "localhost", Image: testPinnedPGImage}}, wantSub: "invalid DNS alias"},
		{name: "unpinned tag image", services: []sidecar.ServiceContainer{{Name: "db", Image: "postgres:18"}}, wantSub: "immutable @sha256"},
		{name: "dynamic expression in image", services: []sidecar.ServiceContainer{{Name: "db", Image: "postgres@${{ inputs.digest }}"}}, wantSub: "dynamic workflow expressions"},
		{name: "dynamic expression in env", services: []sidecar.ServiceContainer{{Name: "db", Image: testPinnedPGImage, Env: map[string]string{"PW": "${{ secrets.PW }}"}}}, wantSub: "literal string"},
		{name: "invalid env key", services: []sidecar.ServiceContainer{{Name: "db", Image: testPinnedPGImage, Env: map[string]string{"1BAD": "x"}}}, wantSub: "invalid environment variable name"},
		{name: "duplicate port", services: []sidecar.ServiceContainer{{Name: "db", Image: testPinnedPGImage, Ports: []int32{5432, 5432}}}, wantSub: "duplicate port"},
		{name: "invalid readiness interval", services: []sidecar.ServiceContainer{{Name: "db", Image: testPinnedPGImage, Readiness: &sidecar.ServiceReadinessCheck{IntervalMs: 10}}}, wantSub: "interval_ms"},
		{name: "sidecar cpu exceeds cap", services: []sidecar.ServiceContainer{{Name: "db", Image: testPinnedPGImage, Resources: &sidecar.ServiceResources{CPUMillis: 20000}}}, wantSub: "cpu_millis"},
		{name: "combined cpu exceeds ceiling", services: []sidecar.ServiceContainer{{Name: "db1", Image: testPinnedPGImage, Resources: &sidecar.ServiceResources{CPUMillis: 16000}}}, primaryCPU: 50000, primaryMem: 1 << 30, wantSub: "combined cpu_millis exceeds ceiling"},
		{name: "combined memory exceeds ceiling", services: []sidecar.ServiceContainer{{Name: "db1", Image: testPinnedPGImage, Resources: &sidecar.ServiceResources{MemoryBytes: 32 << 30}}}, primaryCPU: 1000, primaryMem: 100 << 30, wantSub: "combined memory_bytes exceeds ceiling"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := sidecar.ValidateServiceContainers(tc.services, tc.primaryCPU, tc.primaryMem)
			if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("ValidateServiceContainers err=%v, want substring %q", err, tc.wantSub)
			}
		})
	}
}
