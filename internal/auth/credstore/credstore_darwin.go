//go:build darwin

package credstore

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
)

const macOSSecurityBin = "/usr/bin/security"

type macOSKeychainStore struct {
	service string
	binPath string
}

func newOSKeychainStore(service string) (CredentialStore, error) {
	if _, err := exec.LookPath(macOSSecurityBin); err != nil {
		return nil, fmt.Errorf("%w: %s not found", ErrKeychainUnavailable, macOSSecurityBin)
	}
	return &macOSKeychainStore{
		service: service,
		binPath: macOSSecurityBin,
	}, nil
}

func (s *macOSKeychainStore) Backend() string { return "macos-keychain" }

func (s *macOSKeychainStore) Load(ctx context.Context, key string) (*SessionCredentials, error) {
	normKey, err := NormalizeCredentialKey(key)
	if err != nil {
		return nil, err
	}
	cmdCtx, cancel := context.WithTimeout(ctx, defaultKeychainTimeout)
	defer cancel()
	cmd := exec.CommandContext(cmdCtx, s.binPath, "find-generic-password", "-s", s.service, "-a", normKey, "-w")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if isMacOSKeychainNotFound(err, stderr.String()) {
			return nil, ErrCredentialsNotFound
		}
		return nil, formatKeychainCmdError("macOS keychain lookup failed", err, stderr.String())
	}
	raw := bytes.TrimSpace(stdout.Bytes())
	if len(raw) == 0 {
		return nil, ErrCredentialsNotFound
	}
	// security -w prints hex when stored with -X or non-ASCII bytes; support both.
	if decoded, decErr := hex.DecodeString(string(raw)); decErr == nil && bytes.HasPrefix(bytes.TrimSpace(decoded), []byte("{")) {
		raw = decoded
	}
	return decodeSessionPayload(raw)
}

func (s *macOSKeychainStore) Save(ctx context.Context, key string, creds *SessionCredentials) error {
	normKey, err := NormalizeCredentialKey(key)
	if err != nil {
		return err
	}
	payload, err := encodeSessionPayload(creds)
	if err != nil {
		return err
	}
	hexPayload := hex.EncodeToString(payload)
	// Pass the hex-encoded payload via stdin to `security -i` so the secret
	// never appears in process arguments (ps).
	cmdLine := fmt.Sprintf("add-generic-password -U -s %s -a %s -X %s\n",
		strconv.Quote(s.service), strconv.Quote(normKey), hexPayload)
	cmdCtx, cancel := context.WithTimeout(ctx, defaultKeychainTimeout)
	defer cancel()
	cmd := exec.CommandContext(cmdCtx, s.binPath, "-i")
	cmd.Stdin = strings.NewReader(cmdLine)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return formatKeychainCmdError("macOS keychain save failed", err, stderr.String(), hexPayload, creds.AccessToken, creds.RefreshToken, creds.DPoPPrivateKey)
	}
	return nil
}

func (s *macOSKeychainStore) Delete(ctx context.Context, key string) error {
	normKey, err := NormalizeCredentialKey(key)
	if err != nil {
		return err
	}
	cmdCtx, cancel := context.WithTimeout(ctx, defaultKeychainTimeout)
	defer cancel()
	cmd := exec.CommandContext(cmdCtx, s.binPath, "delete-generic-password", "-s", s.service, "-a", normKey)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if isMacOSKeychainNotFound(err, stderr.String()) {
			return ErrCredentialsNotFound
		}
		return formatKeychainCmdError("macOS keychain delete failed", err, stderr.String())
	}
	return nil
}

func isMacOSKeychainNotFound(err error, stderr string) bool {
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == 44 {
		return true
	}
	return strings.Contains(strings.ToLower(stderr), "could not be found")
}
