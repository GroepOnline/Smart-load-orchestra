//go:build linux

package credstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
)

type keychainCmdRunner func(ctx context.Context, bin string, args []string, stdin []byte) (stdout []byte, stderr []byte, exitCode int, err error)

type linuxSecretServiceStore struct {
	service string
	binPath string
	run     keychainCmdRunner
}

func newOSKeychainStore(service string) (CredentialStore, error) {
	if strings.TrimSpace(os.Getenv("DBUS_SESSION_BUS_ADDRESS")) == "" {
		return nil, fmt.Errorf("%w: DBUS_SESSION_BUS_ADDRESS is not set", ErrKeychainUnavailable)
	}
	binPath, err := exec.LookPath("secret-tool")
	if err != nil {
		return nil, fmt.Errorf("%w: secret-tool not found in PATH", ErrKeychainUnavailable)
	}
	return &linuxSecretServiceStore{
		service: service,
		binPath: binPath,
		run:     runKeychainCommand,
	}, nil
}

func (s *linuxSecretServiceStore) Backend() string { return "linux-secret-service" }

func (s *linuxSecretServiceStore) Load(ctx context.Context, key string) (*SessionCredentials, error) {
	normKey, err := NormalizeCredentialKey(key)
	if err != nil {
		return nil, err
	}
	stdout, stderr, exitCode, err := s.run(ctx, s.binPath, []string{"lookup", "service", s.service, "account", normKey}, nil)
	if err != nil {
		if exitCode == 1 && len(bytes.TrimSpace(stdout)) == 0 && len(bytes.TrimSpace(stderr)) == 0 {
			return nil, ErrCredentialsNotFound
		}
		return nil, classifyLinuxSecretErr(stderr, err)
	}
	trimmed := bytes.TrimSpace(stdout)
	if len(trimmed) == 0 {
		return nil, ErrCredentialsNotFound
	}
	return decodeSessionPayload(trimmed)
}

func (s *linuxSecretServiceStore) Save(ctx context.Context, key string, creds *SessionCredentials) error {
	normKey, err := NormalizeCredentialKey(key)
	if err != nil {
		return err
	}
	payload, err := encodeSessionPayload(creds)
	if err != nil {
		return err
	}
	label := fmt.Sprintf("chef-cli (%s)", normKey)
	_, stderr, _, err := s.run(ctx, s.binPath, []string{"store", "--label=" + label, "service", s.service, "account", normKey}, payload)
	if err != nil {
		return classifyLinuxSecretErr(stderr, err)
	}
	return nil
}

func (s *linuxSecretServiceStore) Delete(ctx context.Context, key string) error {
	normKey, err := NormalizeCredentialKey(key)
	if err != nil {
		return err
	}
	if _, err := s.Load(ctx, normKey); err != nil {
		return err
	}
	_, stderr, _, err := s.run(ctx, s.binPath, []string{"clear", "service", s.service, "account", normKey}, nil)
	if err != nil {
		return classifyLinuxSecretErr(stderr, err)
	}
	return nil
}

func classifyLinuxSecretErr(stderr []byte, err error) error {
	msg := strings.ToLower(strings.TrimSpace(string(stderr)))
	if strings.Contains(msg, "dbus") || strings.Contains(msg, "cannot autolaunch") || strings.Contains(msg, "secret service") || strings.Contains(msg, "no such interface") {
		return fmt.Errorf("%w: %s", ErrKeychainUnavailable, strings.TrimSpace(string(stderr)))
	}
	return fmt.Errorf("auth: linux secret service command failed: %w", err)
}

func runKeychainCommand(ctx context.Context, bin string, args []string, stdin []byte) ([]byte, []byte, int, error) {
	cmdCtx, cancel := context.WithTimeout(ctx, defaultKeychainTimeout)
	defer cancel()
	cmd := exec.CommandContext(cmdCtx, bin, args...) //nolint:gosec // invokes fixed secret-tool binary with controlled keyring args
	if len(stdin) > 0 {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	var stdoutBuf, stderrBuf limitedBuffer
	stdoutBuf.limit = defaultCredentialFileBytes
	stderrBuf.limit = 4096
	cmd.Stdout = &stdoutBuf
	cmd.Stderr = &stderrBuf
	err := cmd.Run()
	if stdoutBuf.overflow {
		return nil, stderrBuf.Bytes(), 0, errors.New("auth: keychain output exceeded byte limit")
	}
	exitCode := 0
	if err != nil {
		if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
			exitCode = exitErr.ExitCode()
		}
	}
	return stdoutBuf.Bytes(), stderrBuf.Bytes(), exitCode, err
}

type limitedBuffer struct {
	buf      bytes.Buffer
	limit    int64
	overflow bool
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	remaining := b.limit - int64(b.buf.Len())
	if remaining <= 0 {
		b.overflow = true
		return len(p), nil
	}
	if int64(len(p)) > remaining {
		_, _ = b.buf.Write(p[:remaining])
		b.overflow = true
		return len(p), nil
	}
	return b.buf.Write(p)
}

func (b *limitedBuffer) Bytes() []byte { return b.buf.Bytes() }

var _ io.Writer = (*limitedBuffer)(nil)
