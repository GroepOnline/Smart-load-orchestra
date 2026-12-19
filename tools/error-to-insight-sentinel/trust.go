package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const (
	sentinelTrustConfigPath = "configs/sentinel-workflow-trust.json"
	maxWorkflowBytes        = 1024 * 1024
	maxTrustConfigBytes     = 64 * 1024
	maxJobsBytes            = 8 * 1024 * 1024
	maxJobsPages            = 10
)

var (
	workflowPaths = map[string]string{
		"Milestone verification": ".github/workflows/verify.yml",
		"Hygiene Gates":          ".github/workflows/hygiene.yml",
	}
	contractWorkflowPaths = map[string]bool{
		".github/workflows/error-to-insight.yml": true,
	}
	contractScriptPaths = map[string]bool{
		"tools/error-to-insight-sentinel/sentinel.go": true,
		"tools/error-to-insight-sentinel/trust.go":    true,
		"tools/error-to-insight-sentinel/collect.go":  true,
		"tools/error-to-insight-sentinel/main.go":     true,
	}
)

func readBoundedFile(path string, maxBytes int64, description string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	raw, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > maxBytes {
		return nil, fmt.Errorf("%s exceeds bounded size", description)
	}
	return raw, nil
}

func isLowerHex(s string, length int) bool {
	if len(s) != length {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func decodeNoDuplicateObject(raw []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	val, err := decodeNoDuplicateValue(dec)
	if err != nil {
		return nil, err
	}
	obj, ok := val.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("sentinel workflow trust config is not an object")
	}
	return obj, nil
}

func decodeNoDuplicateValue(dec *json.Decoder) (any, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return tok, nil
	}
	if delim == '{' {
		obj := make(map[string]any)
		for dec.More() {
			keyTok, err := dec.Token()
			if err != nil {
				return nil, err
			}
			key, ok := keyTok.(string)
			if !ok {
				return nil, fmt.Errorf("expected string key")
			}
			if _, exists := obj[key]; exists {
				return nil, fmt.Errorf("sentinel workflow trust config contains a duplicate key")
			}
			val, err := decodeNoDuplicateValue(dec)
			if err != nil {
				return nil, err
			}
			obj[key] = val
		}
		if _, err := dec.Token(); err != nil {
			return nil, err
		}
		return obj, nil
	}
	if delim == '[' {
		var arr []any
		for dec.More() {
			val, err := decodeNoDuplicateValue(dec)
			if err != nil {
				return nil, err
			}
			arr = append(arr, val)
		}
		if _, err := dec.Token(); err != nil {
			return nil, err
		}
		return arr, nil
	}
	return nil, fmt.Errorf("unexpected delimiter %v", delim)
}

func validateTrustDigestMap(value any, expectedPaths map[string]bool) (map[string]string, error) {
	rawMap, ok := value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("sentinel workflow trust config digest map is not an object")
	}
	if len(rawMap) != len(expectedPaths) {
		return nil, fmt.Errorf("sentinel workflow trust config does not cover exactly the canonical workflows")
	}
	out := make(map[string]string, len(rawMap))
	for path, rawDigest := range rawMap {
		if !expectedPaths[path] {
			return nil, fmt.Errorf("sentinel workflow trust config does not cover exactly the canonical workflows")
		}
		digest, ok := rawDigest.(string)
		if !ok || !isLowerHex(digest, 64) {
			return nil, fmt.Errorf("sentinel workflow trust config contains an invalid digest")
		}
		out[path] = digest
	}
	return out, nil
}

func verifyPinnedFileDigest(path, expectedDigest, root, description string) ([]byte, error) {
	raw, err := readBoundedFile(filepath.Join(root, filepath.FromSlash(path)), maxWorkflowBytes, description)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(raw)
	if hex.EncodeToString(sum[:]) != expectedDigest {
		return nil, fmt.Errorf("%s does not match the pinned trusted digest", description)
	}
	return raw, nil
}

func canonicalWorkflowPathSet() map[string]bool {
	set := make(map[string]bool, len(workflowPaths))
	for _, p := range workflowPaths {
		set[p] = true
	}
	return set
}

func validateTrustConfigShape(data map[string]any) error {
	expectedKeys := map[string]bool{
		"schema_version":     true,
		"workflows":          true,
		"contract_workflows": true,
		"contract_scripts":   true,
	}
	if len(data) != len(expectedKeys) {
		return fmt.Errorf("sentinel workflow trust config has an unsupported object shape")
	}
	for k := range data {
		if !expectedKeys[k] {
			return fmt.Errorf("sentinel workflow trust config has an unsupported object shape")
		}
	}
	verNum, ok := data["schema_version"].(json.Number)
	if !ok || verNum.String() != "1" {
		return fmt.Errorf("sentinel workflow trust config has an unsupported schema")
	}
	return nil
}

func verifyDigestGroup(digests map[string]string, root, label string) error {
	for p, digest := range digests {
		if _, err := verifyPinnedFileDigest(p, digest, root, label); err != nil {
			return err
		}
	}
	return nil
}

func trustedWorkflowDigests(root string) (map[string]string, error) {
	raw, err := readBoundedFile(filepath.Join(root, filepath.FromSlash(sentinelTrustConfigPath)), maxTrustConfigBytes, "sentinel workflow trust config")
	if err != nil {
		return nil, err
	}
	data, err := decodeNoDuplicateObject(raw)
	if err != nil {
		return nil, err
	}
	if err := validateTrustConfigShape(data); err != nil {
		return nil, err
	}
	contractWorkflows, err := validateTrustDigestMap(data["contract_workflows"], contractWorkflowPaths)
	if err != nil {
		return nil, err
	}
	contractScripts, err := validateTrustDigestMap(data["contract_scripts"], contractScriptPaths)
	if err != nil {
		return nil, err
	}
	workflows, err := validateTrustDigestMap(data["workflows"], canonicalWorkflowPathSet())
	if err != nil {
		return nil, err
	}
	if err := verifyDigestGroup(contractWorkflows, root, "contract workflow"); err != nil {
		return nil, err
	}
	if err := verifyDigestGroup(contractScripts, root, "contract script"); err != nil {
		return nil, err
	}
	merged := make(map[string]string, len(workflows)+len(contractWorkflows)+len(contractScripts))
	for _, m := range []map[string]string{workflows, contractWorkflows, contractScripts} {
		for k, v := range m {
			merged[k] = v
		}
	}
	return merged, nil
}

func trustedDefaultWorkflow(path, root string) ([]byte, error) {
	digests, err := trustedWorkflowDigests(root)
	if err != nil {
		return nil, err
	}
	expected, ok := digests[path]
	if !ok {
		return nil, fmt.Errorf("default-branch workflow does not match the pinned trusted digest")
	}
	return verifyPinnedFileDigest(path, expected, root, "default-branch workflow")
}
