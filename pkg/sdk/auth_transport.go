package sdk

import (
	"bytes"
	"crypto"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

type oauthRoundTripper struct {
	base http.RoundTripper
	ts   *auth.OAuthTokenSource
}

func (c Config) newOAuthRoundTripper(base http.RoundTripper) (http.RoundTripper, error) {
	ts, err := c.buildOAuthTokenSource()
	if err != nil {
		return nil, err
	}
	if base == nil {
		base = http.DefaultTransport
	}
	return &oauthRoundTripper{base: base, ts: ts}, nil
}

func (c Config) buildOAuthTokenSource() (*auth.OAuthTokenSource, error) {
	oa := c.OAuth
	clientSecret, err := resolveSecret(oa.ClientSecret, oa.ClientSecretFile)
	if err != nil {
		return nil, err
	}
	privateKeyPEM, err := resolveKeyPEM(oa.PrivateKey, oa.PrivateKeyPEM, oa.PrivateKeyFile, "PrivateKey")
	if err != nil {
		return nil, err
	}
	dpopKeyPEM, err := resolveKeyPEM(oa.DPoPKey, oa.DPoPKeyPEM, oa.DPoPKeyFile, "DPoPKey")
	if err != nil {
		return nil, err
	}
	component, version := c.resolvedIdentity()
	var tokenDoer auth.Doer
	if oa.HTTPClient != nil {
		tokenDoer = oa.HTTPClient
	}
	ts, err := auth.NewOAuthTokenSource(auth.OAuthTokenSourceConfig{
		TokenURL:               oa.TokenURL,
		ClientID:               oa.ClientID,
		AuthMethod:             oa.AuthMethod,
		ClientSecret:           clientSecret,
		ClientSecretAuthMethod: oa.ClientSecretAuthMethod,
		PrivateKey:             oa.PrivateKey,
		PrivateKeyPEM:          privateKeyPEM,
		DPoPKey:                oa.DPoPKey,
		DPoPKeyPEM:             dpopKeyPEM,
		KeyID:                  oa.KeyID,
		Audience:               oa.Audience,
		AssertionTTL:           oa.AssertionTTL,
		Resource:               oa.Resource,
		Scope:                  oa.Scope,
		RefreshSkew:            oa.RefreshSkew,
		Timeout:                oa.Timeout,
		Component:              component,
		Version:                version,
		Client:                 tokenDoer,
	})
	if err != nil {
		return nil, fmt.Errorf("sdk: configure oauth token source: %w", err)
	}
	return ts, nil
}

func resolveSecret(inline, filePath string) (string, error) {
	trimmedPath := strings.TrimSpace(filePath)
	if trimmedPath == "" {
		return inline, nil
	}
	if inline != "" {
		return "", errors.New("sdk: ClientSecret and ClientSecretFile are mutually exclusive")
	}
	raw, err := os.ReadFile(trimmedPath) //nolint:gosec // caller-configured client secret file path
	if err != nil {
		return "", fmt.Errorf("sdk: read ClientSecretFile: %w", err)
	}
	secret := strings.TrimRight(string(raw), " \t\r\n")
	if secret == "" {
		return "", errors.New("sdk: ClientSecretFile is empty")
	}
	return secret, nil
}

func resolveKeyPEM(signer crypto.Signer, pemBytes []byte, filePath, name string) ([]byte, error) {
	trimmedPath := strings.TrimSpace(filePath)
	if trimmedPath == "" {
		return pemBytes, nil
	}
	if signer != nil || len(pemBytes) > 0 {
		return nil, fmt.Errorf("sdk: %sFile cannot be combined with %s or %sPEM", name, name, name)
	}
	raw, err := os.ReadFile(trimmedPath) //nolint:gosec // caller-configured signing key file path
	if err != nil {
		return nil, fmt.Errorf("sdk: read %sFile: %w", name, err)
	}
	if strings.TrimSpace(string(raw)) == "" {
		return nil, fmt.Errorf("sdk: %sFile is empty", name)
	}
	return raw, nil
}

func (rt *oauthRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	bodyBytes, hasBufferedBody, err := snapshotRequestBody(req)
	if err != nil {
		return nil, err
	}
	var tokenSource auth.TokenSource = rt.ts
	if subj, hasDelegation := auth.SubjectTokenFromContext(req.Context()); hasDelegation {
		tokenSource = rt.ts.DelegatedTokenSource(subj)
	}
	var lastDPoPProof string
	res, usedToken, err := auth.DoWithAuthRetry(
		req.Context(),
		tokenSource,
		func(tok string) (*http.Request, error) {
			clone, cloneErr := cloneRequestWithBody(req, bodyBytes, hasBufferedBody)
			if cloneErr != nil {
				return nil, cloneErr
			}
			if tok != "" {
				clone.Header.Set("Authorization", "Bearer "+tok)
			}
			return clone, nil
		},
		func(r *http.Request) (*http.Response, error) {
			if proof := r.Header.Get("DPoP"); proof != "" {
				lastDPoPProof = proof
			}
			return rt.base.RoundTrip(r)
		},
	)
	if err != nil {
		return nil, redactTransportError(tokenSource, err, usedToken, lastDPoPProof)
	}
	return res, nil
}

func snapshotRequestBody(req *http.Request) ([]byte, bool, error) {
	if req.Body == nil || req.Body == http.NoBody || req.GetBody != nil {
		return nil, false, nil
	}
	data, err := io.ReadAll(req.Body)
	_ = req.Body.Close()
	if err != nil {
		return nil, false, fmt.Errorf("sdk: buffer request body: %w", err)
	}
	return data, true, nil
}

func cloneRequestWithBody(req *http.Request, buffered []byte, hasBuffered bool) (*http.Request, error) {
	clone := req.Clone(req.Context())
	switch {
	case hasBuffered:
		clone.Body = io.NopCloser(bytes.NewReader(buffered))
		clone.ContentLength = int64(len(buffered))
	case req.GetBody != nil:
		body, err := req.GetBody()
		if err != nil {
			return nil, fmt.Errorf("sdk: rewind request body: %w", err)
		}
		clone.Body = body
	}
	return clone, nil
}

type sdkRedactedError struct {
	msg   string
	cause error
}

func (e *sdkRedactedError) Error() string { return e.msg }
func (e *sdkRedactedError) Unwrap() error { return e.cause }

func redactTransportError(ts auth.TokenSource, err error, usedToken, dpopProof string) error {
	redacted := auth.RedactError(ts, err, usedToken)
	if dpopProof == "" {
		return redacted
	}
	msg := redacted.Error()
	if !strings.Contains(msg, dpopProof) {
		return redacted
	}
	return &sdkRedactedError{
		msg:   strings.ReplaceAll(msg, dpopProof, "[redacted]"),
		cause: redacted,
	}
}
