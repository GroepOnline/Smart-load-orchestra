package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	sigV4Algorithm       = "AWS4-HMAC-SHA256"
	sigV4ServiceS3       = "s3"
	sigV4Terminator      = "aws4_request"
	sigV4UnsignedPayload = "UNSIGNED-PAYLOAD"
	sigV4DateFormat      = "20060102"
	sigV4TimeFormat      = "20060102T150405Z"
	defaultR2Region      = "auto"
	r2UserAgent          = "chefgroep-exec-r2-ci-cache/0.1.0"
	defaultHTTPTimeout   = 3 * time.Minute
)

// r2Config holds connection and credential parameters for Cloudflare R2 S3 API.
type r2Config struct {
	Endpoint        string
	Bucket          string
	AccessKeyID     string
	SecretAccessKey string
	Region          string
	HTTPClient      *http.Client
	Now             func() time.Time
}

// r2Client performs SigV4-signed path-style S3 operations against Cloudflare R2.
type r2Client struct {
	scheme          string
	host            string
	canonicalHost   string
	basePath        string
	bucket          string
	region          string
	accessKeyID     string
	secretAccessKey string
	httpClient      *http.Client
	now             func() time.Time
}

func newR2Client(cfg r2Config) (*r2Client, error) {
	u, err := url.Parse(strings.TrimSpace(cfg.Endpoint))
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, errors.New("r2: endpoint must be a valid http(s) URL")
	}
	bucket := strings.Trim(strings.TrimSpace(cfg.Bucket), "/")
	if bucket == "" {
		return nil, errors.New("r2: bucket is required")
	}
	if strings.TrimSpace(cfg.AccessKeyID) == "" || strings.TrimSpace(cfg.SecretAccessKey) == "" {
		return nil, errors.New("r2: credentials are required")
	}
	region := strings.TrimSpace(cfg.Region)
	if region == "" {
		region = defaultR2Region
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: defaultHTTPTimeout}
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time {
			return time.Now().UTC() //nolint:forbidigo // production UTC wall clock for SigV4 request signing
		}
	}
	return &r2Client{
		scheme:          u.Scheme,
		host:            u.Host,
		canonicalHost:   canonicalSigV4Host(u.Scheme, u.Host, u.Port()),
		basePath:        strings.TrimRight(u.EscapedPath(), "/"),
		bucket:          bucket,
		region:          region,
		accessKeyID:     strings.TrimSpace(cfg.AccessKeyID),
		secretAccessKey: strings.TrimSpace(cfg.SecretAccessKey),
		httpClient:      client,
		now:             nowFn,
	}, nil
}

func (c *r2Client) HeadObject(ctx context.Context, key string) (bool, error) {
	req, err := c.newSignedRequest(ctx, http.MethodHead, key, nil, 0, "")
	if err != nil {
		return false, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return false, fmt.Errorf("r2 HEAD %s: %w", key, err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	switch resp.StatusCode {
	case http.StatusOK:
		return true, nil
	case http.StatusNotFound:
		return false, nil
	default:
		return false, fmt.Errorf("r2 HEAD %s: unexpected HTTP %d", key, resp.StatusCode)
	}
}

func (c *r2Client) GetObject(ctx context.Context, key string) (io.ReadCloser, bool, error) {
	req, err := c.newSignedRequest(ctx, http.MethodGet, key, nil, 0, "")
	if err != nil {
		return nil, false, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, false, fmt.Errorf("r2 GET %s: %w", key, err)
	}
	if resp.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		return nil, false, nil
	}
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		return nil, false, fmt.Errorf("r2 GET %s: unexpected HTTP %d", key, resp.StatusCode)
	}
	return resp.Body, true, nil
}

func (c *r2Client) PutObject(ctx context.Context, key string, body io.Reader, contentLength int64, contentType string) error {
	req, err := c.newSignedRequest(ctx, http.MethodPut, key, body, contentLength, contentType)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("r2 PUT %s: %w", key, err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("r2 PUT %s: unexpected HTTP %d", key, resp.StatusCode)
	}
	return nil
}

func (c *r2Client) newSignedRequest(ctx context.Context, method, key string, body io.Reader, contentLength int64, contentType string) (*http.Request, error) {
	trimmedKey := strings.TrimLeft(strings.TrimSpace(key), "/")
	if trimmedKey == "" {
		return nil, errors.New("r2: object key is required")
	}
	canonicalURI := c.basePath + "/" + escapeS3Path(c.bucket, true) + "/" + escapeS3Path(trimmedKey, false)
	targetURL := c.scheme + "://" + c.host + canonicalURI

	req, err := http.NewRequestWithContext(ctx, method, targetURL, body)
	if err != nil {
		return nil, fmt.Errorf("r2: build request: %w", err)
	}
	if method == http.MethodPut {
		req.ContentLength = contentLength
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
	}

	now := c.now().UTC()
	amzDate := now.Format(sigV4TimeFormat)
	dateStamp := now.Format(sigV4DateFormat)

	req.Host = c.canonicalHost
	req.Header.Set("User-Agent", r2UserAgent)
	req.Header.Set("x-amz-content-sha256", sigV4UnsignedPayload)
	req.Header.Set("x-amz-date", amzDate)

	signedHeaders := "host;x-amz-content-sha256;x-amz-date"
	canonicalHeaders := fmt.Sprintf("host:%s\nx-amz-content-sha256:%s\nx-amz-date:%s\n",
		c.canonicalHost, sigV4UnsignedPayload, amzDate)
	canonicalRequest := strings.Join([]string{
		method,
		canonicalURI,
		"",
		canonicalHeaders,
		signedHeaders,
		sigV4UnsignedPayload,
	}, "\n")

	scope := fmt.Sprintf("%s/%s/%s/%s", dateStamp, c.region, sigV4ServiceS3, sigV4Terminator)
	crHash := sha256.Sum256([]byte(canonicalRequest))
	stringToSign := strings.Join([]string{
		sigV4Algorithm,
		amzDate,
		scope,
		hex.EncodeToString(crHash[:]),
	}, "\n")

	signingKey := deriveSigningKey(c.secretAccessKey, dateStamp, c.region)
	sig := hmacSHA256(signingKey[:], stringToSign)
	authHeader := fmt.Sprintf("%s Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		sigV4Algorithm, c.accessKeyID, scope, signedHeaders, hex.EncodeToString(sig[:]))
	req.Header.Set("Authorization", authHeader)
	return req, nil
}

func deriveSigningKey(secretKey, dateStamp, region string) [32]byte {
	kDate := hmacSHA256([]byte("AWS4"+secretKey), dateStamp)
	kRegion := hmacSHA256(kDate[:], region)
	kService := hmacSHA256(kRegion[:], sigV4ServiceS3)
	return hmacSHA256(kService[:], sigV4Terminator)
}

func hmacSHA256(key []byte, data string) [32]byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(data))
	var out [32]byte
	mac.Sum(out[:0])
	return out
}

func canonicalSigV4Host(scheme, host, port string) string {
	if (scheme == "http" && port == "80") || (scheme == "https" && port == "443") {
		return strings.TrimSuffix(host, ":"+port)
	}
	return host
}

func escapeS3Path(s string, escapeSlash bool) string {
	const upperHex = "0123456789ABCDEF"
	var b strings.Builder
	b.Grow(len(s))
	for i := range len(s) {
		ch := s[i]
		isUnreserved := (ch >= 'A' && ch <= 'Z') ||
			(ch >= 'a' && ch <= 'z') ||
			(ch >= '0' && ch <= '9') ||
			ch == '-' || ch == '_' || ch == '.' || ch == '~'
		if isUnreserved || (!escapeSlash && ch == '/') {
			b.WriteByte(ch)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(upperHex[ch>>4])
		b.WriteByte(upperHex[ch&0x0F])
	}
	return b.String()
}
