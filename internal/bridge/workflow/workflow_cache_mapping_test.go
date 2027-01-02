package workflow

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestPortableWorkflowActionsCacheStepTranslation(t *testing.T) {
	lockContent := []byte("lockfile-v1-content\n")
	fileSum := sha256.Sum256(lockContent)
	outer := sha256.Sum256(fileSum[:])
	expectedHash := hex.EncodeToString(outer[:])

	content := []byte(`jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - uses: actions/cache@5a3ec84eff668545956fd18022155c47e93e2684
        with:
          path: |
            node_modules
            .next/cache
          key: ${{ runner.os }}-node-${{ hashFiles('package-lock.json') }}
          restore-keys: |
            ${{ runner.os }}-node-
          fail-on-cache-miss: true
      - run: npm test
`)
	resolver := func(path string) ([]byte, string, error) {
		if path == "package-lock.json" {
			return lockContent, gitBlobSHA1(lockContent), nil
		}
		return nil, "", errors.New("not found")
	}

	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "npm test", resolver, nil)
	if err != nil {
		t.Fatalf("pinned actions/cache workflow rejected: %v", err)
	}
	if len(binding.CacheEntries) != 1 {
		t.Fatalf("cache_entries=%+v, want 1 entry", binding.CacheEntries)
	}
	entry := binding.CacheEntries[0]
	wantKey := "Linux-node-" + expectedHash
	if entry.Key != wantKey {
		t.Fatalf("key=%q, want %q", entry.Key, wantKey)
	}
	if len(entry.RestoreKeys) != 1 || entry.RestoreKeys[0] != "Linux-node-" {
		t.Fatalf("restore_keys=%+v, want [Linux-node-]", entry.RestoreKeys)
	}
	if len(entry.Paths) != 2 || entry.Paths[0] != "node_modules" || entry.Paths[1] != ".next/cache" {
		t.Fatalf("paths=%+v, want [node_modules .next/cache]", entry.Paths)
	}
	if entry.FailurePolicy != domain.CacheFailurePolicyFail {
		t.Fatalf("failure_policy=%q, want %q", entry.FailurePolicy, domain.CacheFailurePolicyFail)
	}
	if err := domain.ValidateCacheKey(entry.Key); err != nil {
		t.Fatalf("translated cache key invalid: %v", err)
	}
}

func TestPortableWorkflowActionsCacheRejectsUnsafeShapes(t *testing.T) {
	base := `jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
%s      - run: npm test
`
	cases := map[string]string{
		"unpinned tag": `      - uses: actions/cache@v4
        with:
          path: node_modules
          key: static-key
`,
		"absolute path": `      - uses: actions/cache@5a3ec84eff668545956fd18022155c47e93e2684
        with:
          path: /tmp/cache
          key: static-key
`,
		"traversal path": `      - uses: actions/cache@5a3ec84eff668545956fd18022155c47e93e2684
        with:
          path: ../escape
          key: static-key
`,
		"unsupported expression": `      - uses: actions/cache@5a3ec84eff668545956fd18022155c47e93e2684
        with:
          path: node_modules
          key: ${{ github.sha }}
`,
		"missing key": `      - uses: actions/cache@5a3ec84eff668545956fd18022155c47e93e2684
        with:
          path: node_modules
`,
		"missing path": `      - uses: actions/cache@5a3ec84eff668545956fd18022155c47e93e2684
        with:
          key: static-key
`,
		"extra input": `      - uses: actions/cache@5a3ec84eff668545956fd18022155c47e93e2684
        with:
          path: node_modules
          key: static-key
          lookup-only: true
`,
	}
	for name, step := range cases {
		t.Run(name, func(t *testing.T) {
			content := []byte(strings.ReplaceAll(base, "%s", step))
			if _, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "npm test", nil, nil); err == nil {
				t.Fatalf("expected unsafe actions/cache shape %q to be rejected", name)
			}
		})
	}
}

func TestPortableWorkflowSetupGoCacheEnabledMapsToCacheEntries(t *testing.T) {
	goSum := []byte("example.com/dep v1.0.0 h1:abc=\n")
	content := []byte(`jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - uses: actions/setup-go@40f1582b2485089dde7abd97c1529aa768e1baff
        with:
          go-version: '1.23.0'
          cache: true
          cache-dependency-path: sub/go.sum
      - run: go test ./...
`)
	resolver := func(path string) ([]byte, string, error) {
		if path == "sub/go.sum" {
			return goSum, gitBlobSHA1(goSum), nil
		}
		return nil, "", errors.New("not found")
	}
	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "go test ./...", resolver, nil)
	if err != nil {
		t.Fatalf("setup-go cache: true rejected: %v", err)
	}
	if len(binding.CacheEntries) != 1 {
		t.Fatalf("cache_entries=%+v, want 1", binding.CacheEntries)
	}
	entry := binding.CacheEntries[0]
	if !strings.HasPrefix(entry.Key, "go-1.23.0-") {
		t.Fatalf("unexpected setup-go cache key: %q", entry.Key)
	}
	if len(entry.RestoreKeys) != 2 || entry.RestoreKeys[0] != "go-1.23.0-" || entry.RestoreKeys[1] != "go-" {
		t.Fatalf("unexpected restore_keys: %+v", entry.RestoreKeys)
	}
	if entry.FailurePolicy != "" && entry.FailurePolicy != domain.CacheFailurePolicyWarn {
		t.Fatalf("failure_policy=%q, want default/warn", entry.FailurePolicy)
	}
	if err := domain.ValidateCacheKey(entry.Key); err != nil {
		t.Fatalf("setup-go cache key invalid: %v", err)
	}
}

func TestPortableWorkflowSetupUVCacheEnabledMapsToCacheEntries(t *testing.T) {
	uvLock := []byte("version = 1\n")
	content := []byte(`jobs:
  test:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - uses: astral-sh/setup-uv@36300bab3f61b84e19f32b6bd26b7897f3c7e951
        with:
          version: '0.13.15'
          enable-cache: true
      - run: uv run --locked pytest
`)
	resolver := func(path string) ([]byte, string, error) {
		if path == "uv.lock" {
			return uvLock, gitBlobSHA1(uvLock), nil
		}
		return nil, "", errors.New("not found")
	}
	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "test", "uv run --locked pytest", resolver, nil)
	if err != nil {
		t.Fatalf("setup-uv enable-cache: true rejected: %v", err)
	}
	if len(binding.CacheEntries) != 1 {
		t.Fatalf("cache_entries=%+v, want 1", binding.CacheEntries)
	}
	entry := binding.CacheEntries[0]
	if !strings.HasPrefix(entry.Key, "uv-0.13.15-") {
		t.Fatalf("unexpected setup-uv cache key: %q", entry.Key)
	}
	if len(entry.RestoreKeys) != 2 || entry.RestoreKeys[0] != "uv-0.13.15-" || entry.RestoreKeys[1] != "uv-" {
		t.Fatalf("unexpected restore_keys: %+v", entry.RestoreKeys)
	}
	if err := domain.ValidateCacheKey(entry.Key); err != nil {
		t.Fatalf("setup-uv cache key invalid: %v", err)
	}
}
