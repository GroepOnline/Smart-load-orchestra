package runtime

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// Runtime-owned attempt secret directory prefix and flock(2) ownership marker.
// source: https://man7.org/linux/man-pages/man2/flock.2.html
// checked: 2026-12-31
const (
	secretDirPrefix    = "chef-secrets-"
	secretLockFileName = ".chef-runner-secrets.lock"
)

// RuntimeSecret is one attempt-scoped secret material item returned by Plane 2
// POST /v1/node/attempts/{attId}/credentials.
type RuntimeSecret struct {
	SecretRef string    `json:"secret_ref"`
	Name      string    `json:"name"`
	Value     string    `json:"value"`
	Delivery  string    `json:"delivery"`
	ExpiresAt time.Time `json:"expires_at"`
}

// CredentialsRequest is the optional request body for Plane 2
// POST /v1/node/attempts/{attId}/credentials.
type CredentialsRequest struct {
	SecretRefs []string `json:"secret_refs,omitempty"`
	Delivery   string   `json:"delivery,omitempty"`
}

// AttemptRuntimeSecretPlane is the optional Plane 2 surface used to mint
// attempt-scoped runtime secrets after lease claim. *NodeClient implements it
// in production.
type AttemptRuntimeSecretPlane interface {
	IssueAttemptRuntimeSecrets(ctx context.Context, attemptID string, fenceToken int64, secretRefs []string, delivery string) ([]RuntimeSecret, error)
}

type runtimeSecretsResponse struct {
	RuntimeSecrets []RuntimeSecret `json:"runtime_secrets"`
}

// IssueAttemptRuntimeSecrets requests attempt-scoped runtime secrets from
// Plane 2 bound to the live lease fence token.
func (c *NodeClient) IssueAttemptRuntimeSecrets(ctx context.Context, attemptID string, fenceToken int64, secretRefs []string, delivery string) ([]RuntimeSecret, error) {
	if err := validatePathID("attempt id", attemptID); err != nil {
		return nil, err
	}
	if err := validateFenceToken(fenceToken); err != nil {
		return nil, err
	}
	if len(secretRefs) == 0 {
		return nil, errors.New("runtime: at least one secret_ref is required")
	}
	req := CredentialsRequest{
		SecretRefs: append([]string(nil), secretRefs...),
		Delivery:   strings.TrimSpace(delivery),
	}
	var out runtimeSecretsResponse
	if err := c.do(ctx, http.MethodPost, "/v1/node/attempts/"+attemptID+"/credentials", req, &out, http.StatusOK, &fenceToken); err != nil {
		return nil, err
	}
	return out.RuntimeSecrets, nil
}

type preparedRuntimeSecrets struct {
	envAdditions []string
	secretDir    string
	values       [][]byte
	cleanup      func() error
}

func requestedSecretRefs(job AttemptJob) ([]string, error) {
	if job.Impact.SourceEvent == nil || job.Impact.SourceEvent.Capabilities == nil {
		return nil, nil
	}
	caps := job.Impact.SourceEvent.Capabilities
	if caps.SecretsInherit {
		return nil, errors.New("runtime: secrets_inherit is forbidden for workload execution")
	}
	if len(caps.SecretReferences) == 0 {
		return nil, nil
	}
	if !domain.IsTrustedTier(job.TrustTier) {
		return nil, fmt.Errorf("runtime: trust tier %q is not permitted to access runtime secrets", job.TrustTier)
	}
	return append([]string(nil), caps.SecretReferences...), nil
}

func (p *jobImpactPreparer) resolveAttemptRuntimeSecrets(ctx context.Context, attempt Attempt, job AttemptJob) (preparedRuntimeSecrets, error) {
	refs, err := requestedSecretRefs(job)
	if err != nil {
		return preparedRuntimeSecrets{}, err
	}
	if len(refs) == 0 {
		return preparedRuntimeSecrets{}, nil
	}
	secretPlane, ok := p.plane.(AttemptRuntimeSecretPlane)
	if !ok {
		return preparedRuntimeSecrets{}, errors.New("runtime: job requires runtime secrets but attempt plane does not support runtime secret brokering")
	}
	secrets, err := secretPlane.IssueAttemptRuntimeSecrets(ctx, attempt.ID, attempt.FenceToken, refs, p.secretDelivery)
	if err != nil {
		if errors.Is(context.Cause(ctx), errImpactExecutionTimeout) {
			return preparedRuntimeSecrets{}, fmt.Errorf("%w during runtime secret minting", errImpactExecutionTimeout)
		}
		return preparedRuntimeSecrets{}, fmt.Errorf("runtime: issue attempt runtime secrets: %w", err)
	}
	return materializeRuntimeSecrets(attempt.ID, p.secretTmpfsRoot, p.secretDelivery, secrets)
}

func resolveSecretTmpfsRoot(configured string) (string, error) {
	if root := strings.TrimSpace(configured); root != "" {
		if err := os.MkdirAll(root, 0o700); err != nil {
			return "", fmt.Errorf("runtime: create secret tmpfs root %q: %w", root, err)
		}
		return root, nil
	}
	if info, err := os.Stat("/dev/shm"); err == nil && info.IsDir() {
		if probe, err := os.MkdirTemp("/dev/shm", "chef-secret-probe-"); err == nil {
			_ = os.RemoveAll(probe)
			return "/dev/shm", nil
		}
	}
	return os.TempDir(), nil
}

func validateSecretFileName(name string) error {
	if name == "" || name == "." || name == ".." || name == secretLockFileName || isPendingLockFile(name, secretLockFileName) {
		return fmt.Errorf("runtime: invalid secret file name %q", name)
	}
	if strings.ContainsAny(name, "/\\\x00") {
		return fmt.Errorf("runtime: secret file name %q contains forbidden path character", name)
	}
	return nil
}

func validateSecretEnvName(name string) error {
	if err := validateEnvAllowlistName(name); err != nil {
		return err
	}
	upper := strings.ToUpper(name)
	if upper == "PATH" || upper == "CHEF_SECRET_DIR" || strings.HasPrefix(upper, "CHEF_SECRET_FILE_") {
		return fmt.Errorf("runtime: runtime secret may not override reserved variable %q", name)
	}
	return nil
}

func secretFileEnvKey(name string) string {
	var b strings.Builder
	b.WriteString("CHEF_SECRET_FILE_")
	for _, r := range strings.ToUpper(name) {
		if (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

func writeSecretFile0600(path string, value []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600) //nolint:gosec // path is validated inside per-attempt mode-0700 tmpfs dir
	if err != nil {
		return err
	}
	_, writeErr := f.Write(value)
	chmodErr := f.Chmod(0o600)
	closeErr := f.Close()
	return errors.Join(writeErr, chmodErr, closeErr)
}

func zeroFileContents(path string) error {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() {
		return err
	}
	f, err := os.OpenFile(path, os.O_WRONLY, 0) //nolint:gosec // overwriting per-attempt secret file prior to removal
	if err != nil {
		return err
	}
	remaining := info.Size()
	zeros := make([]byte, 4096)
	var writeErr error
	for remaining > 0 {
		chunk := min(remaining, int64(len(zeros)))
		if _, err := f.Write(zeros[:chunk]); err != nil {
			writeErr = err
			break
		}
		remaining -= chunk
	}
	closeErr := f.Close()
	return errors.Join(writeErr, closeErr)
}

func zeroAndRemoveSecretDir(secretDir string) error {
	if secretDir == "" {
		return nil
	}
	var errs []error
	entries, err := os.ReadDir(secretDir)
	if err != nil && !os.IsNotExist(err) {
		errs = append(errs, err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if err := zeroFileContents(filepath.Join(secretDir, entry.Name())); err != nil && !os.IsNotExist(err) {
			errs = append(errs, err)
		}
	}
	if err := os.RemoveAll(secretDir); err != nil && !os.IsNotExist(err) {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func zeroSecretValues(values [][]byte) {
	for i := range values {
		clear(values[i])
		values[i] = nil
	}
}

func newSecretCleanupFunc(secretDir string, lock *workspaceLock, values [][]byte) func() error {
	var once sync.Once
	var cleanupErr error
	return func() error {
		once.Do(func() {
			zeroSecretValues(values)
			if lock != nil {
				lock.releaseBeforeRemove()
			}
			rmErr := zeroAndRemoveSecretDir(secretDir)
			var closeErr error
			if lock != nil {
				closeErr = lock.Close()
			}
			cleanupErr = errors.Join(rmErr, closeErr)
		})
		return cleanupErr
	}
}

func materializeRuntimeSecrets(attemptID, tmpfsRoot, defaultDelivery string, secrets []RuntimeSecret) (preparedRuntimeSecrets, error) {
	if len(secrets) == 0 {
		return preparedRuntimeSecrets{}, nil
	}
	var (
		envAdditions []string
		secretDir    string
		secretLock   *workspaceLock
		values       [][]byte
	)
	fail := func(err error) (preparedRuntimeSecrets, error) {
		_ = newSecretCleanupFunc(secretDir, secretLock, values)()
		return preparedRuntimeSecrets{}, err
	}
	for _, s := range secrets {
		name := strings.TrimSpace(s.Name)
		if name == "" {
			return fail(fmt.Errorf("runtime: runtime secret %q has empty name", s.SecretRef))
		}
		if s.Value != "" {
			values = append(values, []byte(s.Value))
		}
		envEntry, err := materializeSingleRuntimeSecret(attemptID, tmpfsRoot, resolveSecretDelivery(s.Delivery, defaultDelivery), name, s, &secretDir, &secretLock, &envAdditions)
		if err != nil {
			return fail(err)
		}
		envAdditions = append(envAdditions, envEntry)
	}
	return preparedRuntimeSecrets{
		envAdditions: envAdditions,
		secretDir:    secretDir,
		values:       values,
		cleanup:      newSecretCleanupFunc(secretDir, secretLock, values),
	}, nil
}

func resolveSecretDelivery(secretDelivery, defaultDelivery string) string {
	if delivery := strings.ToLower(strings.TrimSpace(secretDelivery)); delivery != "" {
		return delivery
	}
	if delivery := strings.ToLower(strings.TrimSpace(defaultDelivery)); delivery != "" {
		return delivery
	}
	return "env"
}

func materializeSingleRuntimeSecret(attemptID, tmpfsRoot, delivery, name string, s RuntimeSecret, secretDir *string, secretLock **workspaceLock, envAdditions *[]string) (string, error) {
	switch delivery {
	case "env":
		if err := validateSecretEnvName(name); err != nil {
			return "", err
		}
		return name + "=" + s.Value, nil
	case "file":
		if err := validateSecretFileName(name); err != nil {
			return "", err
		}
		if err := ensureSecretAttemptDir(attemptID, tmpfsRoot, secretDir, secretLock, envAdditions); err != nil {
			return "", err
		}
		targetPath := filepath.Join(*secretDir, name)
		if err := writeSecretFile0600(targetPath, []byte(s.Value)); err != nil {
			return "", fmt.Errorf("runtime: write secret file %q: %w", name, err)
		}
		return secretFileEnvKey(name) + "=" + targetPath, nil
	default:
		return "", fmt.Errorf("runtime: unsupported runtime secret delivery %q for %q", delivery, s.SecretRef)
	}
}

func ensureSecretAttemptDir(attemptID, tmpfsRoot string, secretDir *string, secretLock **workspaceLock, envAdditions *[]string) error {
	if *secretDir != "" {
		return nil
	}
	root, err := resolveSecretTmpfsRoot(tmpfsRoot)
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp(root, secretDirPrefix+sanitizeAttemptDirPrefix(attemptID)+"-")
	if err != nil {
		return fmt.Errorf("runtime: create per-attempt secret tmpfs directory: %w", err)
	}
	// #nosec G302 -- per-attempt secret directory requires 0700 owner-only traversal permissions.
	if err := os.Chmod(dir, 0o700); err != nil {
		_ = os.RemoveAll(dir)
		return fmt.Errorf("runtime: chmod per-attempt secret tmpfs directory: %w", err)
	}
	lock, err := acquireDirLock(dir, secretLockFileName)
	if err != nil {
		_ = os.RemoveAll(dir)
		return fmt.Errorf("runtime: lock per-attempt secret tmpfs directory: %w", err)
	}
	*secretDir = dir
	if secretLock != nil {
		*secretLock = lock
	}
	*envAdditions = append(*envAdditions, "CHEF_SECRET_DIR="+dir)
	return nil
}

func collectPreparedSecretValues(runtimeValues [][]byte, gitToken string) [][]byte {
	if gitToken == "" {
		return runtimeValues
	}
	return append(runtimeValues, []byte(gitToken))
}

func cleanupPartialPrepared(secretCleanup func() error, lease *CacheLease, checkout *ExactRepoCheckout) {
	if secretCleanup != nil {
		_ = secretCleanup()
	}
	if lease != nil {
		_ = lease.Release()
	}
	if checkout != nil {
		_ = checkout.Cleanup()
	}
}

func sanitizeAttemptDirPrefix(attemptID string) string {
	var b strings.Builder
	for _, r := range attemptID {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		}
		if b.Len() >= 24 {
			break
		}
	}
	if b.Len() == 0 {
		return "att"
	}
	return b.String()
}

func cleanupPreparedSecrets(prepared PreparedCommand, onError func(error)) {
	zeroSecretValues(prepared.SecretValues)
	if prepared.SecretCleanup == nil {
		return
	}
	if err := prepared.SecretCleanup(); err != nil && onError != nil {
		onError(fmt.Errorf("runtime: cleanup attempt secrets: %w", err))
	}
}
