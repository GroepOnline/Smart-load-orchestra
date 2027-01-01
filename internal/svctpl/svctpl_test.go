package svctpl

import (
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func sampleTemplates() map[string]domain.ServiceTemplate {
	disk := int64(1024 * 1024)
	pids := int64(64)
	return map[string]domain.ServiceTemplate{
		"postgres": {
			Image: "ghcr.io/example/postgres@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			Env:   map[string]string{"POSTGRES_DB": "app"},
			Ports: []int{5432},
			Readiness: &domain.ServiceReadinessProbe{
				Port:           5432,
				InitialDelayMs: 50,
				IntervalMs:     100,
				TimeoutMs:      1000,
			},
			Resources: domain.Resources{
				CPUMillis:   500,
				MemoryBytes: 256 * 1024 * 1024,
				DiskBytes:   &disk,
			},
			Cmd:       []string{"postgres", "-c", "fsync=off"},
			PidsLimit: &pids,
		},
		"valkey": {
			Image: "ghcr.io/example/valkey@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
			Ports: []int{6379},
			Resources: domain.Resources{
				CPUMillis:   250,
				MemoryBytes: 128 * 1024 * 1024,
			},
		},
	}
}

func TestCloneDeepCopyIsolation(t *testing.T) {
	orig := sampleTemplates()["postgres"]
	cloned := Clone(orig)

	cloned.Env["POSTGRES_DB"] = "mutated"
	cloned.Ports[0] = 9999
	cloned.Readiness.Port = 9999
	*cloned.Resources.DiskBytes = 42
	cloned.Cmd[0] = "other"
	*cloned.PidsLimit = 1

	if orig.Env["POSTGRES_DB"] != "app" || orig.Ports[0] != 5432 || orig.Readiness.Port != 5432 {
		t.Fatalf("Clone mutated original map/slice/readiness: %+v", orig)
	}
	if *orig.Resources.DiskBytes != 1024*1024 || orig.Cmd[0] != "postgres" || *orig.PidsLimit != 64 {
		t.Fatalf("Clone mutated original disk/cmd/pids: %+v", orig)
	}
}

func TestCloneResources(t *testing.T) {
	disk := int64(2048)
	orig := domain.Resources{CPUMillis: 1000, MemoryBytes: 512, DiskBytes: &disk}
	copied := CloneResources(orig)
	*copied.DiskBytes = 1
	if *orig.DiskBytes != 2048 {
		t.Fatalf("CloneResources mutated original DiskBytes: %d", *orig.DiskBytes)
	}

	noDisk := CloneResources(domain.Resources{CPUMillis: 500, MemoryBytes: 256})
	if noDisk.DiskBytes != nil || noDisk.CPUMillis != 500 {
		t.Fatalf("unexpected CloneResources without DiskBytes: %+v", noDisk)
	}
}

func TestResolveSelected(t *testing.T) {
	tpls := sampleTemplates()

	empty, err := ResolveSelected(nil, tpls)
	if err != nil || empty != nil {
		t.Fatalf("ResolveSelected(nil) = (%v, %v), want (nil, nil)", empty, err)
	}

	resolved, err := ResolveSelected([]string{"valkey"}, tpls)
	if err != nil {
		t.Fatalf("ResolveSelected(valkey) unexpected error: %v", err)
	}
	if len(resolved) != 1 || resolved["valkey"].Ports[0] != 6379 {
		t.Fatalf("unexpected resolved map: %+v", resolved)
	}
	resolved["valkey"].Ports[0] = 1
	if tpls["valkey"].Ports[0] != 6379 {
		t.Fatal("ResolveSelected did not deep-copy template")
	}

	if _, err := ResolveSelected([]string{"missing"}, tpls); err == nil {
		t.Fatal("ResolveSelected expected error for unknown ref")
	}
}

func TestOrderedSelected(t *testing.T) {
	tpls := sampleTemplates()

	empty, err := OrderedSelected(nil, tpls)
	if err != nil || empty != nil {
		t.Fatalf("OrderedSelected(nil) = (%v, %v), want (nil, nil)", empty, err)
	}

	ordered, err := OrderedSelected([]string{"valkey", "postgres"}, tpls)
	if err != nil {
		t.Fatalf("OrderedSelected unexpected error: %v", err)
	}
	if len(ordered) != 2 || ordered[0].Name != "postgres" || ordered[1].Name != "valkey" {
		t.Fatalf("OrderedSelected not sorted: %+v", ordered)
	}

	if _, err := OrderedSelected([]string{"unknown"}, tpls); err == nil {
		t.Fatal("OrderedSelected expected error for unknown ref")
	}
}
