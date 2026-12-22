package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

const envAuthIssuer = "CHEF_AUTH_ISSUER"

var (
	newDeviceFlowClient = defaultNewDeviceFlowClient
	authClock           = time.Now
)

func defaultNewDeviceFlowClient() (*auth.DeviceFlowClient, error) {
	return auth.NewDeviceFlowClient(auth.DeviceFlowConfig{
		Component: "cli",
		Version:   cliVersion(),
		Clock:     authClock,
	})
}

type loginOptions struct {
	issuer   string
	clientID string
	resource string
	scope    string
}

func parseLoginOptions(args []string, stderr io.Writer) (loginOptions, error) {
	fs := pflag.NewFlagSet("login", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	issuer := fs.String("issuer", "", "OAuth authorization server issuer URL (env "+envAuthIssuer+", default "+auth.DefaultAuthIssuer+")")
	clientID := fs.String("client-id", "", "OAuth client ID (env "+auth.EnvAuthClientID+", default "+auth.DefaultDeviceClientID+")")
	resource := fs.String("resource", "", "RFC 8707 target resource (env "+auth.EnvAuthResource+", default "+auth.DefaultAuthResource+")")
	scope := fs.String("scope", "", "OAuth scopes to request (env "+auth.EnvAuthScope+")")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return loginOptions{}, errHelpShown
		}
		return loginOptions{}, err
	}
	if fs.NArg() != 0 {
		return loginOptions{}, fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	return loginOptions{
		issuer:   firstNonEmpty(*issuer, os.Getenv(envAuthIssuer), auth.DefaultAuthIssuer),
		clientID: firstNonEmpty(*clientID, os.Getenv(auth.EnvAuthClientID), auth.DefaultDeviceClientID),
		resource: firstNonEmpty(*resource, os.Getenv(auth.EnvAuthResource), auth.DefaultAuthResource),
		scope:    firstNonEmpty(*scope, os.Getenv(auth.EnvAuthScope)),
	}, nil
}

func loginCmd(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	opts, err := parseLoginOptions(args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	sessionPath, err := auth.DefaultSessionPath()
	if err != nil {
		return err
	}
	client, err := newDeviceFlowClient()
	if err != nil {
		return fmt.Errorf("init device flow client: %w", err)
	}
	meta, err := client.Discover(ctx, opts.issuer)
	if err != nil {
		return err
	}
	authz, err := client.AuthorizeDevice(ctx, meta.DeviceAuthorizationEndpoint, opts.clientID, opts.resource, opts.scope)
	if err != nil {
		return err
	}
	if err := writeDevicePrompt(stdout, authz); err != nil {
		return err
	}
	tok, err := client.PollDeviceToken(ctx, meta.TokenEndpoint, opts.clientID, authz)
	if err != nil {
		return err
	}
	expiresAt := authClock().UTC().Add(tok.ExpiresIn)
	sess := auth.Session{
		AccessToken:        tok.AccessToken,
		TokenType:          tok.TokenType,
		ExpiresAt:          expiresAt,
		Issuer:             strings.TrimRight(opts.issuer, "/"),
		ClientID:           opts.clientID,
		Resource:           opts.resource,
		Scope:              firstNonEmpty(tok.Scope, opts.scope),
		RevocationEndpoint: meta.RevocationEndpoint,
	}
	if err := auth.SaveSession(sessionPath, sess); err != nil {
		return err
	}
	_, err = fmt.Fprintf(stdout, "Logged in. Session expires at %s.\n", expiresAt.Format(time.RFC3339))
	return err
}

func writeDevicePrompt(w io.Writer, authz auth.DeviceAuthorization) error {
	if strings.TrimSpace(authz.VerificationURIComplete) != "" {
		if _, err := fmt.Fprintf(w, "Open this URL in your browser to sign in:\n  %s\n", authz.VerificationURIComplete); err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "Or visit %s and enter code: %s\n", authz.VerificationURI, authz.UserCode); err != nil {
			return err
		}
	} else {
		if _, err := fmt.Fprintf(w, "Visit %s and enter code: %s\n", authz.VerificationURI, authz.UserCode); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintln(w, "Waiting for authorization...")
	return err
}

func logoutCmd(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("logout", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	sessionPath, err := auth.DefaultSessionPath()
	if err != nil {
		return err
	}
	sess, loadErr := auth.LoadSession(sessionPath)
	if errors.Is(loadErr, os.ErrNotExist) {
		_, err = fmt.Fprintln(stdout, "Logged out (no active session).")
		return err
	}
	if loadErr == nil && sess.RevocationEndpoint != "" && sess.AccessToken != "" {
		if client, err := newDeviceFlowClient(); err != nil {
			_, _ = fmt.Fprintf(stderr, "warning: token revocation skipped: %s\n", redactCredentialWith(nil, err.Error(), sess.AccessToken))
		} else if err := client.RevokeToken(ctx, sess.RevocationEndpoint, sess.ClientID, sess.AccessToken); err != nil {
			_, _ = fmt.Fprintf(stderr, "warning: token revocation failed: %s\n", redactCredentialWith(nil, err.Error(), sess.AccessToken))
		}
	}
	if err := auth.DeleteSession(sessionPath); err != nil {
		return err
	}
	_, err = fmt.Fprintln(stdout, "Logged out.")
	return err
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
