package outputs

import (
	"bytes"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
)

const (
	// MaxKeys bounds the number of structured key-value outputs per attempt.
	MaxKeys = 64
	// MaxKeyBytes bounds the ASCII byte length of a single output key (^[A-Za-z_][A-Za-z0-9_.-]{0,63}$).
	MaxKeyBytes = 64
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

const (
	charKeyStart       uint8 = 1 << iota // [A-Za-z_]
	charKeyBody                          // [A-Za-z0-9_.-]
	charEnvBody                          // [A-Za-z0-9_]
	charInvalidNeedsID                   // " \t\r\n\x00."
)

var (
	charClassTable = buildCharClassTable()

	githubEnvPrefixBytes = []byte("GITHUB_")
	runnerEnvPrefixBytes = []byte("RUNNER_")
	cacheEnvSubstrBytes  = []byte("CACHE")

	errOutputKeyEmpty          = errors.New("output key must not be empty")
	errOutputKeyExceedsMax     = fmt.Errorf("output key exceeds %d bytes", MaxKeyBytes)
	errOutputKeyInvalid        = errors.New("output key must match ^[A-Za-z_][A-Za-z0-9_.-]{0,63}$")
	errEnvNameEmpty            = errors.New("env name must not be empty")
	errOutputsExceedMaxKeys    = fmt.Errorf("outputs exceed maximum of %d keys", MaxKeys)
	errOutputsExceedMaxTotal   = fmt.Errorf("outputs exceed maximum total size of %d bytes", MaxTotalBytes)
	errKeyContainsCredential   = errors.New("output key rejected: contains credential pattern")
	errTooManyDependencyInputs = fmt.Errorf("must have at most %d output inputs", MaxDependencyInputs)
	errInvalidNeedsJobID       = errors.New("must be a valid workflow job identifier")
	errMissingEnvOrNeedsJobID  = errors.New("must specify env or needs_job_id when key is not a valid env name")
	errResolvedExceedsMaxKeys  = fmt.Errorf("must have at most %d entries", MaxKeys)
	errResolvedExceedsMaxTotal = fmt.Errorf("exceeds maximum total size of %d bytes", MaxTotalBytes)
)

func buildCharClassTable() [256]uint8 {
	var t [256]uint8
	for c := 'A'; c <= 'Z'; c++ {
		t[c] |= charKeyStart | charKeyBody | charEnvBody
	}
	for c := 'a'; c <= 'z'; c++ {
		t[c] |= charKeyStart | charKeyBody | charEnvBody
	}
	for c := '0'; c <= '9'; c++ {
		t[c] |= charKeyBody | charEnvBody
	}
	t['_'] |= charKeyStart | charKeyBody | charEnvBody
	t['.'] |= charKeyBody | charInvalidNeedsID
	t['-'] |= charKeyBody
	t[' '] |= charInvalidNeedsID
	t['\t'] |= charInvalidNeedsID
	t['\r'] |= charInvalidNeedsID
	t['\n'] |= charInvalidNeedsID
	t[0] |= charInvalidNeedsID
	return t
}

// ValidateKey checks that key is a bounded ASCII identifier matching
// ^[A-Za-z_][A-Za-z0-9_.-]{0,63}$.
func ValidateKey(key string) error {
	n := len(key)
	if n == 0 {
		return errOutputKeyEmpty
	}
	if n > MaxKeyBytes {
		return errOutputKeyExceedsMax
	}
	if charClassTable[key[0]]&charKeyStart == 0 {
		return errOutputKeyInvalid
	}
	for i := 1; i < n; i++ {
		if charClassTable[key[i]]&charKeyBody == 0 {
			return errOutputKeyInvalid
		}
	}
	return nil
}

// ValidateEnvName checks that name is a safe POSIX environment variable name
// that cannot override runtime, sandbox, cache, or trigger variables.
func ValidateEnvName(name, triggerPrefix string) error {
	n := len(name)
	if n == 0 {
		return errEnvNameEmpty
	}
	if n > MaxKeyBytes {
		return fmt.Errorf("env name %q exceeds %d bytes", name, MaxKeyBytes)
	}
	var upperBuf [MaxKeyBytes]byte
	b0 := name[0]
	if charClassTable[b0]&charKeyStart == 0 {
		return fmt.Errorf("env name %q is not a valid POSIX identifier", name)
	}
	if b0 >= 'a' && b0 <= 'z' {
		b0 -= 'a' - 'A'
	}
	upperBuf[0] = b0
	for i := 1; i < n; i++ {
		b := name[i]
		if charClassTable[b]&charEnvBody == 0 {
			return fmt.Errorf("env name %q is not a valid POSIX identifier", name)
		}
		if b >= 'a' && b <= 'z' {
			b -= 'a' - 'A'
		}
		upperBuf[i] = b
	}
	if isForbiddenEnvNameBytes(upperBuf[:n], triggerPrefix) {
		return fmt.Errorf("env name %q overrides a reserved runtime variable", name)
	}
	return nil
}

func isForbiddenEnvNameBytes(upper []byte, triggerPrefix string) bool {
	switch string(upper) {
	case "PATH", "HOME", "TMPDIR", "TEMP", "TMP", "CI", "GIT_TERMINAL_PROMPT",
		"CHEF_ARTIFACT_DIR", "CHEF_OUTPUT", "GITHUB_OUTPUT", "CHEF_STEP_SUMMARY", "GITHUB_STEP_SUMMARY",
		"GOPATH", "GOMODCACHE", "GOFLAGS", "CARGO_HOME", "RUSTUP_HOME",
		"PWD", "OLDPWD", "SHLVL", "_":
		return true
	}
	if triggerPrefix != "" && len(upper) >= len(triggerPrefix) && string(upper[:len(triggerPrefix)]) == triggerPrefix {
		return true
	}
	return bytes.HasPrefix(upper, githubEnvPrefixBytes) ||
		bytes.HasPrefix(upper, runnerEnvPrefixBytes) ||
		bytes.Contains(upper, cacheEnvSubstrBytes)
}

func validateOutputValue(k, v string) error {
	if len(v) > MaxValueBytes {
		return fmt.Errorf("output value for key %q exceeds %d bytes", k, MaxValueBytes)
	}
	if !utf8.ValidString(v) {
		return fmt.Errorf("output value for key %q is not valid UTF-8", k)
	}
	if strings.IndexByte(v, 0) >= 0 {
		return fmt.Errorf("output value for key %q contains NUL byte", k)
	}
	return nil
}

// ValidateMap enforces strict key count, key/value UTF-8 byte lengths, and
// total payload size bounds on a map of attempt/job outputs.
func ValidateMap(m map[string]string) error {
	if len(m) == 0 {
		return nil
	}
	if len(m) > MaxKeys {
		return errOutputsExceedMaxKeys
	}
	total := 0
	for k, v := range m {
		if err := ValidateKey(k); err != nil {
			return err
		}
		if err := validateOutputValue(k, v); err != nil {
			return err
		}
		total += len(k) + len(v)
		if total > MaxTotalBytes {
			return errOutputsExceedMaxTotal
		}
	}
	return nil
}

func checkRawKeysForCredentials(raw map[string]string, patternRedactor *redact.LogRedactor) error {
	for k := range raw {
		if _, changed := redact.ScrubStringValue(k); changed || patternRedactor.Scrub(k) != k {
			return errKeyContainsCredential
		}
	}
	return nil
}

func redactOutputValue(k, v string, patternRedactor *redact.LogRedactor) (string, bool) {
	if redact.IsSensitiveKey(k) {
		return redact.RedactedValue, false
	}
	scrubbed, changed := redact.ScrubStringValue(v)
	finalVal := patternRedactor.Scrub(scrubbed)
	return finalVal, changed || finalVal != scrubbed
}

// SanitizeMap validates raw outputs, rejects keys containing credential
// patterns, redacts sensitive keys and secret-like values via internal/redact,
// and re-validates the redacted map against bounds.
func SanitizeMap(raw map[string]string) (map[string]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	patternRedactor := redact.DefaultPatternRedactor()
	if err := checkRawKeysForCredentials(raw, patternRedactor); err != nil {
		return nil, err
	}
	if len(raw) > MaxKeys {
		return nil, errOutputsExceedMaxKeys
	}
	out := make(map[string]string, len(raw))
	rawTotal := 0
	outTotal := 0
	var outErr error
	for k, v := range raw {
		if err := ValidateKey(k); err != nil {
			return nil, err
		}
		if err := validateOutputValue(k, v); err != nil {
			return nil, err
		}
		rawTotal += len(k) + len(v)
		if rawTotal > MaxTotalBytes {
			return nil, errOutputsExceedMaxTotal
		}
		finalVal, modified := redactOutputValue(k, v, patternRedactor)
		if modified && outErr == nil {
			if err := validateOutputValue(k, finalVal); err != nil {
				outErr = err
			}
		}
		out[k] = finalVal
		outTotal += len(k) + len(finalVal)
	}
	if outErr != nil {
		return nil, outErr
	}
	if outTotal > MaxTotalBytes {
		return nil, errOutputsExceedMaxTotal
	}
	return out, nil
}

func isInvalidNeedsJobID(id string) bool {
	if len(id) > MaxKeyBytes {
		return true
	}
	for i := range len(id) {
		if charClassTable[id[i]]&charInvalidNeedsID != 0 {
			return true
		}
	}
	return false
}

// ValidateInputs validates output_inputs bindings declared on a dependency edge.
func ValidateInputs(inputs []Input, triggerPrefix string) (string, error) {
	if len(inputs) > MaxDependencyInputs {
		return "", errTooManyDependencyInputs
	}
	for i, in := range inputs {
		if err := ValidateKey(in.Key); err != nil {
			return "[" + strconv.Itoa(i) + "].key", err
		}
		if in.Env != "" {
			if err := ValidateEnvName(in.Env, triggerPrefix); err != nil {
				return "[" + strconv.Itoa(i) + "].env", err
			}
		}
		if in.NeedsJobID != "" && isInvalidNeedsJobID(in.NeedsJobID) {
			return "[" + strconv.Itoa(i) + "].needs_job_id", errInvalidNeedsJobID
		}
		if in.Env == "" && in.NeedsJobID == "" {
			if err := ValidateEnvName(in.Key, triggerPrefix); err != nil {
				return "[" + strconv.Itoa(i) + "]", errMissingEnvOrNeedsJobID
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
		return errResolvedExceedsMaxKeys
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
		if len(v) > MaxValueBytes || !utf8.ValidString(v) || strings.IndexByte(v, 0) >= 0 {
			return fmt.Errorf("value for %q exceeds bounds or is invalid UTF-8", k)
		}
		total += len(k) + len(v)
		if total > MaxTotalBytes {
			return errResolvedExceedsMaxTotal
		}
	}
	return nil
}
