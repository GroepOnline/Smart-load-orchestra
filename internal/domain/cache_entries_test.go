package domain

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

func TestJobImpactCacheEntriesValidation(t *testing.T) {
	valid := sampleArtifactJob()
	valid.Impact.CacheEntries = []ImpactCacheEntry{
		{
			Key:           "Linux-node-abc123",
			RestoreKeys:   []string{"Linux-node-", "Linux-"},
			Paths:         []string{"node_modules", ".npm"},
			FailurePolicy: CacheFailurePolicyFail,
		},
		{
			Key:   "go-v1-linux-amd64",
			Paths: []string{".go/pkg/mod"},
		},
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("expected valid job with cache_entries, got %v", err)
	}

	cases := []struct {
		name  string
		entry ImpactCacheEntry
	}{
		{"empty key", ImpactCacheEntry{Key: "", Paths: []string{"node_modules"}}},
		{"key whitespace", ImpactCacheEntry{Key: "bad key", Paths: []string{"node_modules"}}},
		{"key traversal", ImpactCacheEntry{Key: "a/../b", Paths: []string{"node_modules"}}},
		{"key leading slash", ImpactCacheEntry{Key: "/abs", Paths: []string{"node_modules"}}},
		{"key trailing slash", ImpactCacheEntry{Key: "trail/", Paths: []string{"node_modules"}}},
		{"key backslash", ImpactCacheEntry{Key: `a\b`, Paths: []string{"node_modules"}}},
		{"key control char", ImpactCacheEntry{Key: "k\n1", Paths: []string{"node_modules"}}},
		{"key too long", ImpactCacheEntry{Key: strings.Repeat("a", 513), Paths: []string{"node_modules"}}},
		{"invalid restore key", ImpactCacheEntry{Key: "ok", RestoreKeys: []string{"../escape"}, Paths: []string{"node_modules"}}},
		{"empty paths", ImpactCacheEntry{Key: "ok", Paths: []string{}}},
		{"absolute path", ImpactCacheEntry{Key: "ok", Paths: []string{"/etc/passwd"}}},
		{"tilde path", ImpactCacheEntry{Key: "ok", Paths: []string{"~/.cache/uv"}}},
		{"traversal path", ImpactCacheEntry{Key: "ok", Paths: []string{"deps/../secret"}}},
		{"dot path", ImpactCacheEntry{Key: "ok", Paths: []string{"./node_modules"}}},
		{"empty segment path", ImpactCacheEntry{Key: "ok", Paths: []string{"a//b"}}},
		{"glob path", ImpactCacheEntry{Key: "ok", Paths: []string{"dist/*"}}},
		{"backslash path", ImpactCacheEntry{Key: "ok", Paths: []string{`a\b`}}},
		{"control char path", ImpactCacheEntry{Key: "ok", Paths: []string{"a\nb"}}},
		{"path too long", ImpactCacheEntry{Key: "ok", Paths: []string{strings.Repeat("p", 1025)}}},
		{"invalid policy", ImpactCacheEntry{Key: "ok", Paths: []string{"node_modules"}, FailurePolicy: "panic"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			j := sampleArtifactJob()
			j.Impact.CacheEntries = []ImpactCacheEntry{tc.entry}
			if err := j.Validate(); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestJobSchemaCacheEntriesValidation(t *testing.T) {
	abs, err := filepath.Abs("../../schemas/job.schema.json")
	if err != nil {
		t.Fatalf("abs schema: %v", err)
	}
	sch, err := jsonschema.NewCompiler().Compile("file://" + abs)
	if err != nil {
		t.Fatalf("compile job.schema.json: %v", err)
	}

	validateJob := func(j Job) error {
		raw, err := json.Marshal(j)
		if err != nil {
			t.Fatalf("marshal job: %v", err)
		}
		var obj map[string]any
		if err := json.Unmarshal(raw, &obj); err != nil {
			t.Fatalf("unmarshal job: %v", err)
		}
		return sch.Validate(obj)
	}

	valid := sampleArtifactJob()
	valid.Impact.CacheEntries = []ImpactCacheEntry{
		{
			Key:           "Linux-node-sha256",
			RestoreKeys:   []string{"Linux-node-"},
			Paths:         []string{"node_modules"},
			FailurePolicy: CacheFailurePolicyWarn,
		},
	}
	if err := validateJob(valid); err != nil {
		t.Fatalf("job.schema.json rejected valid cache_entries: %v", err)
	}

	invalidCases := []struct {
		name  string
		entry ImpactCacheEntry
	}{
		{"invalid key with space", ImpactCacheEntry{Key: "bad key", Paths: []string{"node_modules"}}},
		{"key traversal", ImpactCacheEntry{Key: "a/../b", Paths: []string{"node_modules"}}},
		{"traversal path", ImpactCacheEntry{Key: "ok-key", Paths: []string{"a/../b"}}},
		{"absolute path", ImpactCacheEntry{Key: "ok-key", Paths: []string{"/etc/passwd"}}},
		{"invalid policy", ImpactCacheEntry{Key: "ok-key", Paths: []string{"node_modules"}, FailurePolicy: "invalid"}},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			j := sampleArtifactJob()
			j.Impact.CacheEntries = []ImpactCacheEntry{tc.entry}
			if err := validateJob(j); err == nil {
				t.Fatalf("job.schema.json failed to reject %s", tc.name)
			}
		})
	}
}

func TestImpactIdentityCanonicalizesCacheEntries(t *testing.T) {
	base := sampleArtifactJob()
	withWarn := sampleArtifactJob()
	withWarn.Impact.CacheEntries = []ImpactCacheEntry{
		{Key: "node-1", Paths: []string{"node_modules"}, FailurePolicy: CacheFailurePolicyWarn},
	}
	withDefault := sampleArtifactJob()
	withDefault.Impact.CacheEntries = []ImpactCacheEntry{
		{Key: "node-1", Paths: []string{"node_modules"}},
	}
	if withWarn.ImpactIdentitySHA256() != withDefault.ImpactIdentitySHA256() {
		t.Fatal("expected explicit warn and omitted failure_policy to canonicalize identically")
	}
	if base.ImpactIdentitySHA256() == withDefault.ImpactIdentitySHA256() {
		t.Fatal("expected cache_entries to change canonical impact identity")
	}
}
