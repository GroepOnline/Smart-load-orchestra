package storage

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

// Class A: AWS Signature Version 4 protocol identifiers and timestamp formats
// for S3 query-string presigning.
// source: https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-query-string-auth.html
// checked: 2026-12-25
const (
	sigV4Algorithm       = "AWS4-HMAC-SHA256"
	sigV4ServiceS3       = "s3"
	sigV4Terminator      = "aws4_request"
	sigV4UnsignedPayload = "UNSIGNED-PAYLOAD"
	sigV4DateFormat      = "20060102"
	sigV4TimeFormat      = "20060102T150405Z"
	sigV4UpperHex        = "0123456789ABCDEF"
)

func newS3PresignConfig(rawEndpoint, bucket, region string, presignTTL time.Duration, usePathStyle bool) (s3PresignConfig, error) {
	u, err := url.Parse(strings.TrimSpace(rawEndpoint))
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return s3PresignConfig{}, fmt.Errorf("storage: storage endpoint %q is not a valid http(s) URL", rawEndpoint)
	}
	host := u.Host
	if !usePathStyle {
		host = bucket + "." + host
	}
	canonicalHost := sanitizeSigV4Host(u.Scheme, host, u.Port())

	basePath := strings.TrimRight(u.EscapedPath(), "/")
	pathPrefix := basePath
	if usePathStyle {
		pathPrefix = basePath + "/" + string(appendEscapedS3URI(nil, bucket, true))
	}

	return s3PresignConfig{
		scheme:        u.Scheme,
		host:          host,
		canonicalHost: canonicalHost,
		pathPrefix:    pathPrefix,
		region:        region,
		expiresSecStr: strconv.FormatInt(int64(presignTTL/time.Second), 10),
	}, nil
}

func deriveS3SigningKey(secretKey, dateStamp, region string) [32]byte {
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

// presignS3URL signs an S3 GET or PUT URL using AWS Signature Version 4 query
// parameters without constructing an AWS SDK middleware pipeline.
func presignS3URL(
	cfg s3PresignConfig,
	creds aws.Credentials,
	cachedDate string,
	cachedKey [32]byte,
	resolvedKey string,
	method string,
	signTime time.Time,
) (string, error) {
	xID, err := s3OperationXID(method)
	if err != nil {
		return "", err
	}

	utcTime := signTime.UTC()
	var timeBuf [len(sigV4TimeFormat)]byte
	amzDate := utcTime.AppendFormat(timeBuf[:0], sigV4TimeFormat)
	dateStamp := amzDate[:len(sigV4DateFormat)]

	// Build the canonical request in a stack-backed buffer so sha256.Sum256
	// runs without heap allocations and the escaped path/query slices can be
	// reused directly when assembling the final URL.
	var canonicalStack [1024]byte
	canonical := append(canonicalStack[:0], method...)
	canonical = append(canonical, '\n')

	pathStart := len(canonical)
	canonical = append(canonical, cfg.pathPrefix...)
	canonical = append(canonical, '/')
	canonical = appendEscapedS3URI(canonical, resolvedKey, false)
	pathEnd := len(canonical)

	canonical = append(canonical, '\n')
	queryStart := len(canonical)
	canonical = appendS3CanonicalQuery(canonical, cfg, creds, dateStamp, amzDate, xID)
	queryEnd := len(canonical)

	canonical = append(canonical, "\nhost:"...)
	canonical = append(canonical, cfg.canonicalHost...)
	canonical = append(canonical, "\n\nhost\n"+sigV4UnsignedPayload...)

	reqHash := sha256.Sum256(canonical)
	var reqHashHex [sha256.Size * 2]byte
	hex.Encode(reqHashHex[:], reqHash[:])

	signingKey := cachedKey
	if len(cachedDate) != len(dateStamp) || cachedDate != string(dateStamp) {
		signingKey = deriveS3SigningKey(creds.SecretAccessKey, string(dateStamp), cfg.region)
	}

	var stsStack [192]byte
	sts := append(stsStack[:0], sigV4Algorithm+"\n"...)
	sts = append(sts, amzDate...)
	sts = append(sts, '\n')
	sts = append(sts, dateStamp...)
	sts = append(sts, '/')
	sts = append(sts, cfg.region...)
	sts = append(sts, "/"+sigV4ServiceS3+"/"+sigV4Terminator+"\n"...)
	sts = append(sts, reqHashHex[:]...)

	mac := hmac.New(sha256.New, signingKey[:])
	_, _ = mac.Write(sts)
	var sigSum [sha256.Size]byte
	mac.Sum(sigSum[:0])
	var sigHex [sha256.Size * 2]byte
	hex.Encode(sigHex[:], sigSum[:])

	escapedPath := canonical[pathStart:pathEnd]
	canonicalQuery := canonical[queryStart:queryEnd]

	var out strings.Builder
	out.Grow(len(cfg.scheme) + 3 + len(cfg.host) + len(escapedPath) + 1 + len(canonicalQuery) + len("&X-Amz-Signature=") + len(sigHex))
	out.WriteString(cfg.scheme)
	out.WriteString("://")
	out.WriteString(cfg.host)
	out.Write(escapedPath)
	out.WriteByte('?')
	out.Write(canonicalQuery)
	out.WriteString("&X-Amz-Signature=")
	out.Write(sigHex[:])
	return out.String(), nil
}

// appendS3CanonicalQuery appends the SigV4 query parameters in strict ASCII
// key order (X-Amz-Algorithm < X-Amz-Credential < X-Amz-Date < X-Amz-Expires <
// X-Amz-Security-Token < X-Amz-SignedHeaders < x-id), avoiding map allocation
// and sorting.
func appendS3CanonicalQuery(dst []byte, cfg s3PresignConfig, creds aws.Credentials, dateStamp, amzDate []byte, xID string) []byte {
	dst = append(dst, "X-Amz-Algorithm="+sigV4Algorithm+"&X-Amz-Credential="...)
	dst = appendEscapedS3URI(dst, creds.AccessKeyID, true)
	dst = append(dst, "%2F"...)
	dst = append(dst, dateStamp...)
	dst = append(dst, "%2F"...)
	dst = appendEscapedS3URI(dst, cfg.region, true)
	dst = append(dst, "%2F"+sigV4ServiceS3+"%2F"+sigV4Terminator+"&X-Amz-Date="...)
	dst = append(dst, amzDate...)
	dst = append(dst, "&X-Amz-Expires="...)
	dst = append(dst, cfg.expiresSecStr...)
	if creds.SessionToken != "" {
		dst = append(dst, "&X-Amz-Security-Token="...)
		dst = appendEscapedS3URI(dst, creds.SessionToken, true)
	}
	dst = append(dst, "&X-Amz-SignedHeaders=host&x-id="...)
	dst = append(dst, xID...)
	return dst
}

func appendEscapedS3URI(dst []byte, s string, escapeSlash bool) []byte {
	for i := range len(s) {
		c := s[i]
		if !shouldEscapeS3Byte(c, escapeSlash) {
			dst = append(dst, c)
			continue
		}
		dst = append(dst, '%', sigV4UpperHex[c>>4], sigV4UpperHex[c&0x0F])
	}
	return dst
}

func shouldEscapeS3Byte(c byte, escapeSlash bool) bool {
	if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
		return false
	}
	switch c {
	case '-', '_', '.', '~':
		return false
	case '/':
		return escapeSlash
	default:
		return true
	}
}
