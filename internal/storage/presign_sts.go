package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

func iamActionForMethod(method string) (string, error) {
	switch method {
	case http.MethodGet:
		return "s3:GetObject", nil
	case http.MethodPut:
		return "s3:PutObject", nil
	default:
		return "", fmt.Errorf("%w: unsupported presign method %q", ErrInvalidPresignInput, method)
	}
}

// BuildPrefixSessionPolicy renders a least-privilege IAM session policy
// restricted to one action and one Guard-resolved tenant/tier prefix.
func BuildPrefixSessionPolicy(bucket, prefix, action string) (string, error) {
	doc := struct {
		Version   string `json:"Version"`
		Statement []struct {
			Effect   string   `json:"Effect"`
			Action   []string `json:"Action"`
			Resource string   `json:"Resource"`
		} `json:"Statement"`
	}{
		Version: "2012-10-17",
		Statement: []struct {
			Effect   string   `json:"Effect"`
			Action   []string `json:"Action"`
			Resource string   `json:"Resource"`
		}{{
			Effect:   "Allow",
			Action:   []string{action},
			Resource: "arn:aws:s3:::" + bucket + "/" + prefix + "*",
		}},
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return "", fmt.Errorf("storage: marshal session policy: %w", err)
	}
	if len(raw) > MaxSTSSessionPolicyBytes {
		return "", fmt.Errorf("storage: session policy exceeds %d bytes", MaxSTSSessionPolicyBytes)
	}
	return string(raw), nil
}

func isSafeSessionRune(r rune) bool {
	return (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || strings.ContainsRune("_-.,=@", r)
}

func sanitizeSessionName(key stsCacheKey) string {
	actionLabel := strings.ToLower(strings.TrimPrefix(key.action, "s3:"))
	switch key.action {
	case "s3:GetObject":
		actionLabel = "get"
	case "s3:PutObject":
		actionLabel = "put"
	}
	raw := "chef-" + string(key.scope) + "-" + actionLabel + "-" + key.tenant
	var b strings.Builder
	for _, r := range raw {
		if isSafeSessionRune(r) {
			b.WriteRune(r)
		}
		if b.Len() >= 64 {
			break
		}
	}
	if b.Len() < 2 {
		return "chef-storage"
	}
	return b.String()
}

func stsDurationSeconds(presignTTL, safetyMargin time.Duration) int32 {
	desired := 2*presignTTL + safetyMargin
	if desired < 0 {
		return 3600
	}
	sec := int64((desired + time.Second - 1) / time.Second)
	if sec < MinSTSSessionDurationSec {
		return MinSTSSessionDurationSec
	}
	if sec > 3600 {
		return 3600
	}
	return int32(sec)
}

type staticCredentialsProvider struct {
	creds aws.Credentials
}

func (s staticCredentialsProvider) Retrieve(_ context.Context) (aws.Credentials, error) {
	return s.creds, nil
}

// HTTPSTSAssumer calls AWS STS AssumeRole over HTTP using SigV4 signing and
// internal/httpclient.
type HTTPSTSAssumer struct {
	Endpoint    string
	Region      string
	Credentials aws.CredentialsProvider
	Client      httpDoer
	Timeout     time.Duration
	MaxBytes    int64
	Clock       func() time.Time
}

type stsAssumeRoleResponseXML struct {
	Result struct {
		Credentials struct {
			AccessKeyID     string `xml:"AccessKeyId"`
			SecretAccessKey string `xml:"SecretAccessKey"`
			SessionToken    string `xml:"SessionToken"`
			Expiration      string `xml:"Expiration"`
		} `xml:"Credentials"`
	} `xml:"AssumeRoleResult"`
}

func (a *HTTPSTSAssumer) AssumeRole(ctx context.Context, input STSAssumeRoleInput) (aws.Credentials, error) {
	baseCreds, err := a.Credentials.Retrieve(ctx)
	if err != nil {
		return aws.Credentials{}, fmt.Errorf("storage: retrieve base STS credentials: %w", err)
	}
	form := url.Values{}
	form.Set("Action", "AssumeRole")
	form.Set("Version", "2011-06-15")
	form.Set("RoleArn", input.RoleARN)
	form.Set("RoleSessionName", input.RoleSessionName)
	form.Set("Policy", input.Policy)
	form.Set("DurationSeconds", strconv.FormatInt(int64(input.DurationSeconds), 10))
	payload := []byte(form.Encode())
	sum := sha256.Sum256(payload)
	payloadHash := hex.EncodeToString(sum[:])

	reqCtx, cancel := context.WithTimeout(ctx, a.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, a.Endpoint, bytes.NewReader(payload))
	if err != nil {
		return aws.Credentials{}, fmt.Errorf("storage: build STS request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded; charset=utf-8")
	clock := a.Clock
	if clock == nil {
		clock = time.Now
	}
	signer := v4.NewSigner()
	if err := signer.SignHTTP(reqCtx, baseCreds, req, payloadHash, "sts", a.Region, clock().UTC()); err != nil {
		return aws.Credentials{}, fmt.Errorf("storage: sign STS request: %w", err)
	}
	res, err := a.Client.Do(req)
	if err != nil {
		return aws.Credentials{}, fmt.Errorf("storage: STS request failed: %w", err)
	}
	defer func() { _ = res.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(res.Body, a.MaxBytes+1))
	if err != nil {
		return aws.Credentials{}, fmt.Errorf("storage: read STS response: %w", err)
	}
	if int64(len(raw)) > a.MaxBytes {
		return aws.Credentials{}, errors.New("storage: STS response exceeds configured byte limit")
	}
	if res.StatusCode != http.StatusOK {
		return aws.Credentials{}, fmt.Errorf("storage: STS returned HTTP %d", res.StatusCode)
	}
	return parseSTSResponse(raw)
}

func parseSTSResponse(raw []byte) (aws.Credentials, error) {
	var parsed stsAssumeRoleResponseXML
	if err := xml.Unmarshal(raw, &parsed); err != nil {
		return aws.Credentials{}, fmt.Errorf("storage: decode STS XML response: %w", err)
	}
	c := parsed.Result.Credentials
	if c.AccessKeyID == "" || c.SecretAccessKey == "" || c.SessionToken == "" {
		return aws.Credentials{}, errors.New("storage: STS response missing temporary credentials")
	}
	var exp time.Time
	if c.Expiration != "" {
		var err error
		exp, err = time.Parse(time.RFC3339, c.Expiration)
		if err != nil {
			return aws.Credentials{}, fmt.Errorf("storage: parse STS expiration: %w", err)
		}
	}
	return aws.Credentials{
		AccessKeyID:     c.AccessKeyID,
		SecretAccessKey: c.SecretAccessKey,
		SessionToken:    c.SessionToken,
		Source:          "sts-session-policy",
		CanExpire:       !exp.IsZero(),
		Expires:         exp.UTC(),
	}, nil
}
