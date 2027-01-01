package domain

import (
	"fmt"
	"strings"
	"testing"
)

func TestJobValidateServices(t *testing.T) {
	const digest = "postgres@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

	baseJob := func(svcs []ServiceContainer) *Job {
		j := sampleArtifactJob()
		j.Services = svcs
		return &j
	}

	validSvc := ServiceContainer{
		Name:  "postgres",
		Image: digest,
		Env:   map[string]string{"POSTGRES_DB": "test"},
		Ports: []int32{5432},
		Readiness: &ServiceReadinessCheck{
			TCPPort:    5432,
			TimeoutSec: 30,
			IntervalMs: 250,
		},
		Resources: &ServiceResources{
			CPUMillis:   1000,
			MemoryBytes: 512 << 20,
		},
	}

	if err := baseJob([]ServiceContainer{validSvc}).Validate(); err != nil {
		t.Fatalf("valid services rejected: %v", err)
	}

	tooMany := make([]ServiceContainer, 9)
	for i := range tooMany {
		tooMany[i] = ServiceContainer{Name: fmt.Sprintf("svc-%d", i), Image: digest}
	}

	cases := []struct {
		name string
		svcs []ServiceContainer
	}{
		{name: "too many services", svcs: tooMany},
		{name: "empty name", svcs: []ServiceContainer{{Name: "", Image: digest}}},
		{name: "localhost name", svcs: []ServiceContainer{{Name: "localhost", Image: digest}}},
		{name: "uppercase name", svcs: []ServiceContainer{{Name: "DB", Image: digest}}},
		{name: "leading hyphen name", svcs: []ServiceContainer{{Name: "-db", Image: digest}}},
		{name: "duplicate name", svcs: []ServiceContainer{{Name: "db", Image: digest}, {Name: "db", Image: digest}}},
		{name: "unpinned image", svcs: []ServiceContainer{{Name: "db", Image: "postgres:16"}}},
		{name: "expr in image", svcs: []ServiceContainer{{Name: "db", Image: "${{ env.IMG }}@" + strings.Split(digest, "@")[1]}}},
		{name: "bad env name", svcs: []ServiceContainer{{Name: "db", Image: digest, Env: map[string]string{"1BAD": "x"}}}},
		{name: "empty env name", svcs: []ServiceContainer{{Name: "db", Image: digest, Env: map[string]string{"": "x"}}}},
		{name: "expr in env value", svcs: []ServiceContainer{{Name: "db", Image: digest, Env: map[string]string{"A": "${{ secrets.X }}"}}}},
		{name: "duplicate port", svcs: []ServiceContainer{{Name: "db", Image: digest, Ports: []int32{5432, 5432}}}},
		{name: "zero port", svcs: []ServiceContainer{{Name: "db", Image: digest, Ports: []int32{0}}}},
		{name: "too many ports", svcs: []ServiceContainer{{Name: "db", Image: digest, Ports: make([]int32, 17)}}},
		{name: "readiness timeout too high", svcs: []ServiceContainer{{Name: "db", Image: digest, Readiness: &ServiceReadinessCheck{TimeoutSec: 301}}}},
		{name: "readiness interval too low", svcs: []ServiceContainer{{Name: "db", Image: digest, Readiness: &ServiceReadinessCheck{IntervalMs: 10}}}},
		{name: "service cpu over cap", svcs: []ServiceContainer{{Name: "db", Image: digest, Resources: &ServiceResources{CPUMillis: 16_001}}}},
		{name: "combined cpu over ceiling", svcs: []ServiceContainer{
			{Name: "s1", Image: digest, Resources: &ServiceResources{CPUMillis: 16_000}},
			{Name: "s2", Image: digest, Resources: &ServiceResources{CPUMillis: 16_000}},
			{Name: "s3", Image: digest, Resources: &ServiceResources{CPUMillis: 16_000}},
			{Name: "s4", Image: digest, Resources: &ServiceResources{CPUMillis: 16_000}},
			{Name: "s5", Image: digest, Resources: &ServiceResources{CPUMillis: 1_000}},
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := baseJob(tc.svcs).Validate(); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}
