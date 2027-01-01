package outputs

import (
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
)

const (
	// MaxKeys bounds the number of structured key-value outputs per attempt.
	MaxKeys = 64
	// MaxKeyBytes bounds the UTF-8 byte length of a single output key.
	MaxKeyBytes = 128
	// MaxValueBytes bounds the UTF-8 byte length of a single output value (8 KiB).
	MaxValueBytes = 8 * 1024
	// MaxTotalBytes bounds the combined UTF-8 byte length of all output keys and values (64 KiB).
	MaxTotalBytes = 64 * 1024
	// MaxDependencyInputs bounds output_inputs entries per depends_on edge.
	MaxDependencyInputs = 64
)

// Input and Resolved alias the canonical domain types.
type (
	Input    = domain.OutputInput
	Resolved = domain.ResolvedJobOutputs
)

// ValidateKey checks that key is a valid bounded UTF-8 output key.
func ValidateKey(key string) error {
	if key == "" {
		return fmt.Errorf("output key must not be empty")
	}
	if len(key) > MaxKeyBytes {
		return fmt.Errorf("output key %q exceeds %d bytes", key, MaxKeyBytes)
	}
	if !utf8.ValidString(key) {
		return fmt.Errorf("output key must be valid UTF-8")
	}
	for _, r := range key {
		if r < 0x20 || r == 0x7f || r == '=' {
			return fmt.Errorf("output key %q contains forbidden character", key)
		}
	}
	return nil
}

// ValidateEnvName checks that name is a safe POSIX environment variable name
// that cannot override runtime, sandbox, cache, or trigger variables.
func ValidateEnvName(name, triggerPrefix string) error {
	if name == "" {
		return fmt.Errorf("env name must not be empty")
	}
	if len(name) > MaxKeyBytes {
		return fmt.Errorf("env name %q exceeds %d bytes", name, MaxKeyBytes)
	}
	for i, r := range name {
		if r == '_' || (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || (i > 0 && r >= '0' && r <= '9') {
			continue
		}
		return fmt.Errorf("env name %q is not a valid POSIX identifier", name)
	}
	if isForbiddenEnvName(name, triggerPrefix) {
		return fmt.Errorf("env name %q overrides a reserved runtime variable", name)
	}
	return nil
}

func isForbiddenEnvName(name, triggerPrefix string) bool {
	upper := strings.ToUpper(name)
	switch upper {
	case "PATH", "HOME", "TMPDIR", "TEMP", "TMP", "CI", "GIT_TERMINAL_PROMPT",
		"CHEF_ARTIFACT_DIR", "CHEF_OUTPUT", "GITHUB_OUTPUT",
		"GOPATH", "GOMODCACHE", "GOFLAGS", "CARGO_HOME", "RUSTUP_HOME",
		"PWD", "OLDPWD", "SHLVL", "_":
		return true
	}
	return (triggerPrefix != "" && strings.HasPrefix(upper, triggerPrefix)) ||
		strings.HasPrefix(upper, "GITHUB_") ||
		strings.HasPrefix(upper, "RUNNER_") ||
		strings.Contains(upper, "CACHE")
}

// ValidateMap enforces strict key count, key/value UTF-8 byte lengths, and
// total payload size bounds on a map of attempt/job outputs.
func ValidateMap(m map[string]string) error {
	if len(m) == 0 {
		return nil
	}
	if len(m) > MaxKeys {
		return fmt.Errorf("outputs exceed maximum of %d keys", MaxKeys)
	}
	total := 0
	for k, v := range m {
		if err := ValidateKey(k); err != nil {
			return err
		}
		if len(v) > MaxValueBytes {
			return fmt.Errorf("output value for key %q exceeds %d bytes", k, MaxValueBytes)
		}
		if !utf8.ValidString(v) {
			return fmt.Errorf("output value for key %q is not valid UTF-8", k)
		}
		if strings.ContainsRune(v, '\x00') {
			return fmt.Errorf("output value for key %q contains NUL byte", k)
		}
		total += len(k) + len(v)
		if total > MaxTotalBytes {
			return fmt.Errorf("outputs exceed maximum total size of %d bytes", MaxTotalBytes)
		}
	}
	return nil
}

// SanitizeMap validates raw outputs, redacts sensitive keys and secret-like
// values via internal/redact, and re-validates the redacted map against bounds.
func SanitizeMap(raw map[string]string) (map[string]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if err := ValidateMap(raw); err != nil {
		return nil, err
	}
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		if redact.IsSensitiveKey(k) {
			out[k] = redact.RedactedValue
			continue
		}
		if scrubbed, changed := redact.ScrubStringValue(v); changed {
			out[k] = scrubbed
		} else {
			out[k] = v
		}
	}
	if err := ValidateMap(out); err != nil {
		return nil, err
	}
	return out, nil
}

// ValidateInputs validates output_inputs bindings declared on a dependency edge.
func ValidateInputs(inputs []Input, triggerPrefix string) (string, error) {
	if len(inputs) > MaxDependencyInputs {
		return "", fmt.Errorf("must have at most %d output inputs", MaxDependencyInputs)
	}
	for i, in := range inputs {
		prefix := fmt.Sprintf("[%d]", i)
		if err := ValidateKey(in.Key); err != nil {
			return prefix + ".key", err
		}
		if in.Env != "" {
			if err := ValidateEnvName(in.Env, triggerPrefix); err != nil {
				return prefix + ".env", err
			}
		}
		if in.NeedsJobID != "" {
			if len(in.NeedsJobID) > MaxKeyBytes || strings.ContainsAny(in.NeedsJobID, " \t\r\n\x00.") {
				return prefix + ".needs_job_id", fmt.Errorf("must be a valid workflow job identifier")
			}
		}
		if in.Env == "" && in.NeedsJobID == "" {
			if err := ValidateEnvName(in.Key, triggerPrefix); err != nil {
				return prefix, fmt.Errorf("must specify env or needs_job_id when key is not a valid env name")
			}
		}
	}
	return "", nil
}

// ValidateResolved validates server-attached resolved upstream outputs on a Job.
func ValidateResolved(resolved *Resolved, triggerPrefix string) (string, error) {
	if resolved == nil {
		return "", nil
	}
	if err := validateResolvedMap(resolved.Env, true, triggerPrefix); err != nil {
		return ".env", err
	}
	if err := validateResolvedMap(resolved.Needs, false, triggerPrefix); err != nil {
		return ".needs", err
	}
	return "", nil
}

func validateResolvedMap(m map[string]string, checkEnv bool, triggerPrefix string) error {
	if len(m) == 0 {
		return nil
	}
	if len(m) > MaxKeys {
		return fmt.Errorf("must have at most %d entries", MaxKeys)
	}
	total := 0
	for k, v := range m {
		if checkEnv {
			if err := ValidateEnvName(k, triggerPrefix); err != nil {
				return err
			}
		} else if err := ValidateKey(k); err != nil {
			return err
		}
		if len(v) > MaxValueBytes || !utf8.ValidString(v) || strings.ContainsRune(v, '\x00') {
			return fmt.Errorf("value for %q exceeds bounds or is invalid UTF-8", k)
		}
		total += len(k) + len(v)
		if total > MaxTotalBytes {
			return fmt.Errorf("exceeds maximum total size of %d bytes", MaxTotalBytes)
		}
	}
	return nil
}

// EncodeSanitizedJSON sanitizes and marshals outputs into canonical JSON,
// returning "" for empty maps.
func EncodeSanitizedJSON(raw map[string]string) (string, error) {
	if len(raw) == 0 {
		return "", nil
	}
	sanitized, err := SanitizeMap(raw)
	if err != nil {
		return "", err
	}
	encoded, err := json.Marshal(sanitized)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

// DecodeJSON decodes and validates a canonical outputs JSON object string.
func DecodeJSON(raw string) (map[string]string, error) {
	if raw == "" {
		return nil, nil
	}
	var decoded map[string]string
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
		return nil, err
	}
	if err := ValidateMap(decoded); err != nil {
		return nil, err
	}
	return decoded, nil
}
