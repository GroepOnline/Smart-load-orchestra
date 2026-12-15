package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// ErrInvalidPresignInput indicates a caller-supplied presign input (scope,
// tenant, path, method, or TTL) violated storage isolation or contract rules.
var ErrInvalidPresignInput = errors.New("storage: invalid presign input")

// PresignerConfig configures SigV4 presigning against one S3-compatible bucket
// with trusted/untrusted namespace isolation.
type PresignerConfig struct {
	Endpoint     string
	Bucket       string
	Region       string
	Credentials  aws.CredentialsProvider
	Namespaces   NamespacePolicy
	UsePathStyle bool
	Version      string
	Clock        func() time.Time
}

func (c PresignerConfig) validate() error {
	u, err := url.Parse(c.Endpoint)
	if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") {
		return fmt.Errorf("storage endpoint %q is not a valid http(s) URL", c.Endpoint)
	}
	if c.Bucket == "" {
		return errors.New("storage bucket is empty")
	}
	if c.Region == "" {
		return errors.New("storage region is empty")
	}
	if c.Credentials == nil {
		return errors.New("storage credentials provider is required")
	}
	if c.Version == "" {
		return errors.New("storage version is empty")
	}
	return nil
}

// PresignAPI is the subset of *s3.PresignClient used by Presigner.
type PresignAPI interface {
	PresignGetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.PresignOptions)) (*v4.PresignedHTTPRequest, error)
	PresignPutObject(ctx context.Context, params *s3.PutObjectInput, optFns ...func(*s3.PresignOptions)) (*v4.PresignedHTTPRequest, error)
}

// PresignedURL is the signed HTTP URL, isolated object key, and UTC expiry.
type PresignedURL struct {
	URL       string
	Key       string
	ExpiresAt time.Time
}

// Presigner generates SigV4-signed GET and PUT URLs constrained to isolated
// trusted/untrusted tenant namespaces via Guard.
type Presigner struct {
	api    PresignAPI
	guard  *Guard
	bucket string
	clock  func() time.Time
}

// NewPresigner builds a SigV4 Presigner backed by s3.NewPresignClient.
func NewPresigner(cfg PresignerConfig) (*Presigner, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	guard, err := NewGuard(cfg.Namespaces)
	if err != nil {
		return nil, err
	}
	client, err := httpclient.New("storage", cfg.Version)
	if err != nil {
		return nil, fmt.Errorf("storage http client: %w", err)
	}
	awsCfg := aws.Config{
		Region:                     cfg.Region,
		Credentials:                cfg.Credentials,
		HTTPClient:                 client,
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	}
	s3Client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(cfg.Endpoint)
		o.UsePathStyle = cfg.UsePathStyle
	})
	return newPresignerWithAPI(s3.NewPresignClient(s3Client), guard, cfg.Bucket, cfg.Clock), nil
}

func newPresignerWithAPI(api PresignAPI, guard *Guard, bucket string, clock func() time.Time) *Presigner {
	if clock == nil {
		clock = func() time.Time { return time.Now().UTC() }
	}
	return &Presigner{
		api:    api,
		guard:  guard,
		bucket: bucket,
		clock:  clock,
	}
}

// Presign resolves (scope, tenant, key) through Guard and signs a time-limited
// GET or PUT URL for the isolated object key.
func (p *Presigner) Presign(ctx context.Context, scope Scope, tenant, key, method string, ttl time.Duration) (PresignedURL, error) {
	if ttl <= 0 {
		return PresignedURL{}, fmt.Errorf("%w: presign TTL must be positive", ErrInvalidPresignInput)
	}
	objectKey, err := p.guard.Resolve(scope, tenant, key)
	if err != nil {
		return PresignedURL{}, fmt.Errorf("%w: %v", ErrInvalidPresignInput, err)
	}
	var signed *v4.PresignedHTTPRequest
	switch method {
	case http.MethodGet:
		signed, err = p.api.PresignGetObject(ctx, &s3.GetObjectInput{
			Bucket: aws.String(p.bucket),
			Key:    aws.String(objectKey),
		}, s3.WithPresignExpires(ttl))
	case http.MethodPut:
		signed, err = p.api.PresignPutObject(ctx, &s3.PutObjectInput{
			Bucket: aws.String(p.bucket),
			Key:    aws.String(objectKey),
		}, s3.WithPresignExpires(ttl))
	default:
		return PresignedURL{}, fmt.Errorf("%w: unsupported presign method %q", ErrInvalidPresignInput, method)
	}
	if err != nil {
		return PresignedURL{}, fmt.Errorf("storage: presign %s object: %w", method, err)
	}
	if signed == nil || signed.URL == "" {
		return PresignedURL{}, errors.New("storage: presign returned empty URL")
	}
	return PresignedURL{
		URL:       signed.URL,
		Key:       objectKey,
		ExpiresAt: p.clock().UTC().Add(ttl),
	}, nil
}

type staticCredentialsDoc struct {
	AccessKeyID     string `json:"access_key_id"`
	SecretAccessKey string `json:"secret_access_key"`
	SessionToken    string `json:"session_token,omitempty"`
}

// ParseStaticCredentials decodes JSON object-storage credentials resolved from
// a SecretRef without echoing any secret material in returned errors.
func ParseStaticCredentials(raw []byte) (aws.CredentialsProvider, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, errors.New("storage: empty credentials payload")
	}
	var doc staticCredentialsDoc
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&doc); err != nil {
		return nil, errors.New("storage: invalid credentials JSON payload")
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return nil, errors.New("storage: credentials payload contains trailing data")
	}
	accessKey := strings.TrimSpace(doc.AccessKeyID)
	secretKey := strings.TrimSpace(doc.SecretAccessKey)
	sessionToken := strings.TrimSpace(doc.SessionToken)
	if accessKey == "" || secretKey == "" {
		return nil, errors.New("storage: credentials require access_key_id and secret_access_key")
	}
	creds := aws.Credentials{
		AccessKeyID:     accessKey,
		SecretAccessKey: secretKey,
		SessionToken:    sessionToken,
		Source:          "chefgroep-secretref",
	}
	return aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return creds, nil
	}), nil
}
