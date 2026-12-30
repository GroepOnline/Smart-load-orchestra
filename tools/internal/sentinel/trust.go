// Package sentinel implements the fail-open draft-PR verification sentinel
// classifier, trust verifier, and error-to-insight collector.
package sentinel

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	// MaxWorkflowBytes bounds workflow file reads and GitHub raw workflow fetches.
	MaxWorkflowBytes = 1024 * 1024
	// MaxTrustConfigBytes bounds sentinel-workflow-trust.json reads.
	MaxTrustConfigBytes = 64 * 1024
	// MaxJobsBytes bounds GitHub Actions jobs API responses.
	MaxJobsBytes = 8 * 1024 * 1024
	// MaxJobsPages bounds pagination on the GitHub Actions jobs API.
	MaxJobsPages = 10
	// SentinelTrustConfigPath is the repository-relative trust pin manifest path.
	SentinelTrustConfigPath = "configs/sentinel-workflow-trust.json"
	// GitHubAPIVersion must stay in sync with internal/github/constants.go.
	GitHubAPIVersion = "2026-03-10"
	// UserAgent identifies error-to-insight API calls.
	UserAgent = "chefgroep-exec-insight/0.1.0"
	// DefaultGitHubAPIBase is the default GitHub REST API origin.
	DefaultGitHubAPIBase = "https://api.github.com"

	maxJSONDepth = 64
)

// WorkflowPaths maps canonical workflow names to their repository-relative paths.
var WorkflowPaths = map[string]string{
	"Milestone verification": ".github/workflows/verify.yml",
	"Hygiene Gates":          ".github/workflows/hygiene.yml",
}

// ContractWorkflowPaths lists workflows pinned in contract_workflows.
var ContractWorkflowPaths = []string{
	".github/workflows/error-to-insight.yml",
}

// ContractScriptPaths lists Go sentinel files pinned in contract_scripts.
var ContractScriptPaths = []string{
	"tools/internal/sentinel/trust.go",
	"tools/internal/sentinel/classify.go",
	"tools/internal/sentinel/collect.go",
}

// NewNoRedirectClient returns an HTTP client that rejects all 3xx redirects.
func NewNoRedirectClient(timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	return &http.Client{
		Timeout: timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return errors.New("redirects are not allowed")
		},
	}
}

// GitHubRequest issues a bounded, no-redirect GitHub REST request.
func GitHubRequest(ctx context.Context, client *http.Client, rawURL, token, accept string, maxBytes int64) ([]byte, error) {
	if client == nil {
		client = NewNoRedirectClient(30 * time.Second)
	} else {
		clientCopy := *client
		clientCopy.CheckRedirect = func(*http.Request, []*http.Request) error {
			return errors.New("redirects are not allowed")
		}
		client = &clientCopy
	}
	if accept == "" {
		accept = "application/vnd.github+json"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", accept)
	req.Header.Set("X-GitHub-Api-Version", GitHubAPIVersion)
	req.Header.Set("User-Agent", UserAgent)

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("GitHub API returned status %d", resp.StatusCode)
	}
	payload, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(payload)) > maxBytes {
		return nil, errors.New("GitHub response exceeds bounded size")
	}
	return payload, nil
}

// ReadBoundedFile reads at most maxBytes from path, failing if the file is larger.
func ReadBoundedFile(path string, maxBytes int64, description string) ([]byte, error) {
	f, err := os.Open(path) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	raw, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > maxBytes {
		return nil, errors.New(description + " exceeds bounded size")
	}
	return raw, nil
}

// DecodeStrictJSONObject decodes a JSON object while rejecting duplicate keys,
// excessive nesting depth, and trailing data.
func DecodeStrictJSONObject(raw []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	val, err := decodeStrictValue(dec, 0)
	if err != nil {
		return nil, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("sentinel workflow trust config contains trailing data")
	}
	obj, ok := val.(map[string]any)
	if !ok {
		return nil, errors.New("sentinel workflow trust config has an unsupported object shape")
	}
	return obj, nil
}

func decodeStrictObject(dec *json.Decoder, depth int) (map[string]any, error) {
	obj := make(map[string]any)
	for dec.More() {
		kTok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key, ok := kTok.(string)
		if !ok {
			return nil, errors.New("JSON object key is not a string")
		}
		if _, dup := obj[key]; dup {
			return nil, errors.New("sentinel workflow trust config contains a duplicate key")
		}
		v, err := decodeStrictValue(dec, depth+1)
		if err != nil {
			return nil, err
		}
		obj[key] = v
	}
	if _, err := dec.Token(); err != nil {
		return nil, err
	}
	return obj, nil
}

func decodeStrictArray(dec *json.Decoder, depth int) ([]any, error) {
	arr := make([]any, 0)
	for dec.More() {
		v, err := decodeStrictValue(dec, depth+1)
		if err != nil {
			return nil, err
		}
		arr = append(arr, v)
	}
	if _, err := dec.Token(); err != nil {
		return nil, err
	}
	return arr, nil
}

func decodeStrictValue(dec *json.Decoder, depth int) (any, error) {
	if depth > maxJSONDepth {
		return nil, errors.New("JSON exceeds maximum nesting depth")
	}
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return tok, nil
	}
	switch delim {
	case '{':
		return decodeStrictObject(dec, depth)
	case '[':
		return decodeStrictArray(dec, depth)
	default:
		return nil, fmt.Errorf("unexpected JSON delimiter %q", delim)
	}
}

func isLowerHex(s string, exactLen int) bool {
	if len(s) != exactLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// ValidateTrustDigestMap validates that value maps exactly expectedPaths to 64-char hex SHA-256 digests.
func ValidateTrustDigestMap(value any, expectedPaths map[string]struct{}) (map[string]string, error) {
	rawMap, ok := value.(map[string]any)
	if !ok {
		return nil, errors.New("sentinel workflow trust config digest map is not an object")
	}
	if len(rawMap) != len(expectedPaths) {
		return nil, errors.New("sentinel workflow trust config does not cover exactly the canonical workflows")
	}
	out := make(map[string]string, len(rawMap))
	for k, v := range rawMap {
		if _, ok := expectedPaths[k]; !ok {
			return nil, errors.New("sentinel workflow trust config does not cover exactly the canonical workflows")
		}
		digest, ok := v.(string)
		if !ok || !isLowerHex(digest, 64) {
			return nil, errors.New("sentinel workflow trust config contains an invalid digest")
		}
		out[k] = digest
	}
	return out, nil
}

// VerifyPinnedFileDigest reads root/relPath and verifies its SHA-256 matches expectedDigest.
func VerifyPinnedFileDigest(relPath, expectedDigest, root, description string) ([]byte, error) {
	raw, err := ReadBoundedFile(filepath.Join(root, filepath.FromSlash(relPath)), MaxWorkflowBytes, description)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(raw)
	if hex.EncodeToString(sum[:]) != expectedDigest {
		return nil, fmt.Errorf("%s does not match the pinned trusted digest", description)
	}
	return raw, nil
}

func stringSet(items []string) map[string]struct{} {
	s := make(map[string]struct{}, len(items))
	for _, item := range items {
		s[item] = struct{}{}
	}
	return s
}

func mapValueSet(m map[string]string) map[string]struct{} {
	s := make(map[string]struct{}, len(m))
	for _, v := range m {
		s[v] = struct{}{}
	}
	return s
}

func verifyDigestGroup(digests map[string]string, root, description string) error {
	for p, digest := range digests {
		if _, err := VerifyPinnedFileDigest(p, digest, root, description); err != nil {
			return err
		}
	}
	return nil
}

func mergeDigestMaps(groups ...map[string]string) map[string]string {
	merged := make(map[string]string)
	for _, g := range groups {
		maps.Copy(merged, g)
	}
	return merged
}

// TrustedWorkflowDigests loads and verifies configs/sentinel-workflow-trust.json
// and checks all pinned contract workflow and script digests on disk.
func TrustedWorkflowDigests(root string) (map[string]string, error) {
	raw, err := ReadBoundedFile(filepath.Join(root, filepath.FromSlash(SentinelTrustConfigPath)), MaxTrustConfigBytes, "sentinel workflow trust config")
	if err != nil {
		return nil, err
	}
	data, err := DecodeStrictJSONObject(raw)
	if err != nil {
		return nil, err
	}
	if len(data) != 4 {
		return nil, errors.New("sentinel workflow trust config has an unsupported object shape")
	}
	for _, key := range []string{"schema_version", "workflows", "contract_workflows", "contract_scripts"} {
		if _, ok := data[key]; !ok {
			return nil, errors.New("sentinel workflow trust config has an unsupported object shape")
		}
	}
	if n, ok := data["schema_version"].(json.Number); !ok || n.String() != "1" {
		return nil, errors.New("sentinel workflow trust config has an unsupported schema")
	}
	contractWorkflows, err := ValidateTrustDigestMap(data["contract_workflows"], stringSet(ContractWorkflowPaths))
	if err != nil {
		return nil, err
	}
	contractScripts, err := ValidateTrustDigestMap(data["contract_scripts"], stringSet(ContractScriptPaths))
	if err != nil {
		return nil, err
	}
	workflows, err := ValidateTrustDigestMap(data["workflows"], mapValueSet(WorkflowPaths))
	if err != nil {
		return nil, err
	}
	if err := verifyDigestGroup(contractWorkflows, root, "contract workflow"); err != nil {
		return nil, err
	}
	if err := verifyDigestGroup(contractScripts, root, "contract script"); err != nil {
		return nil, err
	}
	return mergeDigestMaps(workflows, contractWorkflows, contractScripts), nil
}

// TrustedDefaultWorkflow verifies and returns the canonical default-branch workflow bytes.
func TrustedDefaultWorkflow(relPath, root string) ([]byte, error) {
	digests, err := TrustedWorkflowDigests(root)
	if err != nil {
		return nil, err
	}
	expected, ok := digests[relPath]
	if !ok {
		return nil, errors.New("default-branch workflow does not match the pinned trusted digest")
	}
	return VerifyPinnedFileDigest(relPath, expected, root, "default-branch workflow")
}

// CanonicalSentinelPath returns the expected workflow path if run matches a canonical sentinel workflow.
func CanonicalSentinelPath(run map[string]any) string {
	if run == nil {
		return ""
	}
	name, _ := run["name"].(string)
	path, _ := run["path"].(string)
	expected, ok := WorkflowPaths[name]
	if !ok || path != expected {
		return ""
	}
	return expected
}

// FetchHeadWorkflow fetches raw workflow bytes at an exact 40-char lowercase hex commit SHA.
func FetchHeadWorkflow(ctx context.Context, client *http.Client, apiBase, repo, relPath, headSHA, token string) ([]byte, error) {
	if !isLowerHex(headSHA, 40) {
		return nil, errors.New("workflow run head SHA is not an exact commit SHA")
	}
	if apiBase == "" {
		apiBase = DefaultGitHubAPIBase
	}
	parts := strings.Split(relPath, "/")
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	reqURL := fmt.Sprintf("%s/repos/%s/contents/%s?ref=%s",
		strings.TrimRight(apiBase, "/"), repo, strings.Join(parts, "/"), url.QueryEscape(headSHA))
	return GitHubRequest(ctx, client, reqURL, token, "application/vnd.github.raw+json", MaxWorkflowBytes)
}

// SentinelTrustFor returns true only when the PR head workflow bytes exactly match
// the pinned default-branch workflow bytes. Any error fails open to false.
func SentinelTrustFor(ctx context.Context, client *http.Client, apiBase string, run map[string]any, repo, token, root string) bool {
	relPath := CanonicalSentinelPath(run)
	if relPath == "" {
		return false
	}
	defaultBlob, err := TrustedDefaultWorkflow(relPath, root)
	if err != nil {
		return false
	}
	headSHA, _ := run["head_sha"].(string)
	headBlob, err := FetchHeadWorkflow(ctx, client, apiBase, repo, relPath, headSHA, token)
	if err != nil {
		return false
	}
	return bytes.Equal(headBlob, defaultBlob)
}

// SentinelTrustEvidence returns structured trust metadata for workflow insight payloads.
func SentinelTrustEvidence(ctx context.Context, client *http.Client, apiBase string, run map[string]any, repo, token, root string) map[string]any {
	trusted := SentinelTrustFor(ctx, client, apiBase, run, repo, token, root)
	evidence := map[string]any{"sentinel_trusted": trusted}
	if prs, ok := run["pull_requests"].([]any); ok && len(prs) > 0 {
		if pr, ok := prs[0].(map[string]any); ok {
			if n, ok := strictPositiveInt(pr["number"]); ok {
				evidence["pull_request_number"] = n
			}
		}
	}
	if relPath := CanonicalSentinelPath(run); relPath != "" {
		raw, err := ReadBoundedFile(filepath.Join(root, filepath.FromSlash(relPath)), MaxWorkflowBytes, "default-branch workflow")
		if err != nil {
			evidence["sentinel_workflow_evidence_error"] = fmt.Sprintf("%T", err)
		} else {
			sum := sha256.Sum256(raw)
			evidence["sentinel_workflow_sha256"] = hex.EncodeToString(sum[:])
			evidence["sentinel_workflow_path"] = relPath
		}
	}
	return evidence
}
