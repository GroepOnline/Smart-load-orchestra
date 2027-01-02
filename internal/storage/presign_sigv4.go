package storage

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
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

// s3EscapeClass classifies every byte for RFC 3986 / S3 URI percent-encoding:
// 0 = never escape, 1 = escape only when escapeSlash is true, 2 = always escape.
var s3EscapeClass = buildS3EscapeTable()

func buildS3EscapeTable() [256]uint8 {
	var tbl [256]uint8
	for i := range tbl {
		tbl[i] = 2
	}
	for c := byte('A'); c <= 'Z'; c++ {
		tbl[c] = 0
	}
	for c := byte('a'); c <= 'z'; c++ {
		tbl[c] = 0
	}
	for c := byte('0'); c <= '9'; c++ {
		tbl[c] = 0
	}
	tbl['-'] = 0
	tbl['_'] = 0
	tbl['.'] = 0
	tbl['~'] = 0
	tbl['/'] = 1
	return tbl
}

type sigV4SigningKeyCacheKey struct {
	dateStamp  [len(sigV4DateFormat)]byte
	region     string
	secretHash [sha256.Size]byte
}

type sigV4SigningKeyCache struct {
	mu      sync.RWMutex
	entries map[sigV4SigningKeyCacheKey][sha256.Size]byte
}

var dailySigningKeys = sigV4SigningKeyCache{
	entries: make(map[sigV4SigningKeyCacheKey][sha256.Size]byte, 16),
}

func sha256String(s string) [sha256.Size]byte {
	var buf [128]byte
	if len(s) <= len(buf) {
		n := copy(buf[:], s)
		return sha256.Sum256(buf[:n])
	}
	return sha256.Sum256([]byte(s))
}

func deriveOrCacheS3SigningKey(secretKey string, dateStamp []byte, region string) [sha256.Size]byte {
	if len(dateStamp) != len(sigV4DateFormat) {
		return deriveS3SigningKey(secretKey, string(dateStamp), region)
	}
	var dateKey [len(sigV4DateFormat)]byte
	copy(dateKey[:], dateStamp)
	cacheKey := sigV4SigningKeyCacheKey{
		dateStamp:  dateKey,
		region:     region,
		secretHash: sha256String(secretKey),
	}
	dailySigningKeys.mu.RLock()
	if key, ok := dailySigningKeys.entries[cacheKey]; ok {
		dailySigningKeys.mu.RUnlock()
		return key
	}
	dailySigningKeys.mu.RUnlock()

	derived := deriveS3SigningKeyBytes(secretKey, dateStamp, region)

	dailySigningKeys.mu.Lock()
	if len(dailySigningKeys.entries) >= 64 {
		clear(dailySigningKeys.entries)
	}
	dailySigningKeys.entries[cacheKey] = derived
	dailySigningKeys.mu.Unlock()
	return derived
}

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
	escapedRegion := string(appendEscapedS3URI(nil, region, true))

	return s3PresignConfig{
		scheme:          u.Scheme,
		host:            host,
		urlPrefix:       u.Scheme + "://" + host,
		canonicalHost:   canonicalHost,
		pathPrefix:      pathPrefix,
		region:          region,
		expiresSecStr:   strconv.FormatInt(int64(presignTTL/time.Second), 10),
		credScopeSuffix: "%2F" + escapedRegion + "%2F" + sigV4ServiceS3 + "%2F" + sigV4Terminator + "&X-Amz-Date=",
		stsScopeSuffix:  "/" + region + "/" + sigV4ServiceS3 + "/" + sigV4Terminator + "\n",
	}, nil
}

func deriveS3SigningKey(secretKey, dateStamp, region string) [sha256.Size]byte {
	var awsKeyBuf [128]byte
	var kDate [sha256.Size]byte
	if 4+len(secretKey) <= len(awsKeyBuf) {
		copy(awsKeyBuf[:4], "AWS4")
		n := 4 + copy(awsKeyBuf[4:], secretKey)
		kDate = hmacSHA256String(awsKeyBuf[:n], dateStamp)
	} else {
		kDate = hmacSHA256String([]byte("AWS4"+secretKey), dateStamp)
	}
	kRegion := hmacSHA256String(kDate[:], region)
	kService := hmacSHA256String(kRegion[:], sigV4ServiceS3)
	return hmacSHA256String(kService[:], sigV4Terminator)
}

func deriveS3SigningKeyBytes(secretKey string, dateStamp []byte, region string) [sha256.Size]byte {
	var awsKeyBuf [128]byte
	var kDate [sha256.Size]byte
	if 4+len(secretKey) <= len(awsKeyBuf) {
		copy(awsKeyBuf[:4], "AWS4")
		n := 4 + copy(awsKeyBuf[4:], secretKey)
		kDate = hmacSHA256Bytes(awsKeyBuf[:n], dateStamp)
	} else {
		kDate = hmacSHA256Bytes([]byte("AWS4"+secretKey), dateStamp)
	}
	kRegion := hmacSHA256String(kDate[:], region)
	kService := hmacSHA256String(kRegion[:], sigV4ServiceS3)
	return hmacSHA256String(kService[:], sigV4Terminator)
}

func hmacSHA256Bytes(key, data []byte) [sha256.Size]byte {
	if len(data) > 256 {
		keyCopy := append([]byte(nil), key...)
		dataCopy := append([]byte(nil), data...)
		mac := hmac.New(sha256.New, keyCopy)
		_, _ = mac.Write(dataCopy)
		var out [sha256.Size]byte
		mac.Sum(out[:0])
		return out
	}
	var keyBlock [sha256.BlockSize]byte
	if len(key) > sha256.BlockSize {
		sum := sha256.Sum256(key)
		copy(keyBlock[:], sum[:])
	} else {
		copy(keyBlock[:], key)
	}
	var innerBuf [sha256.BlockSize + 256]byte
	var outerBuf [sha256.BlockSize + sha256.Size]byte
	for i := range sha256.BlockSize {
		innerBuf[i] = keyBlock[i] ^ 0x36
		outerBuf[i] = keyBlock[i] ^ 0x5c
	}
	n := sha256.BlockSize + copy(innerBuf[sha256.BlockSize:], data)
	inner := sha256.Sum256(innerBuf[:n])
	copy(outerBuf[sha256.BlockSize:], inner[:])
	return sha256.Sum256(outerBuf[:])
}

func hmacSHA256String(key []byte, data string) [sha256.Size]byte {
	if len(data) > 256 {
		keyCopy := append([]byte(nil), key...)
		mac := hmac.New(sha256.New, keyCopy)
		_, _ = io.WriteString(mac, data)
		var out [sha256.Size]byte
		mac.Sum(out[:0])
		return out
	}
	var keyBlock [sha256.BlockSize]byte
	if len(key) > sha256.BlockSize {
		sum := sha256.Sum256(key)
		copy(keyBlock[:], sum[:])
	} else {
		copy(keyBlock[:], key)
	}
	var innerBuf [sha256.BlockSize + 256]byte
	var outerBuf [sha256.BlockSize + sha256.Size]byte
	for i := range sha256.BlockSize {
		innerBuf[i] = keyBlock[i] ^ 0x36
		outerBuf[i] = keyBlock[i] ^ 0x5c
	}
	n := sha256.BlockSize + copy(innerBuf[sha256.BlockSize:], data)
	inner := sha256.Sum256(innerBuf[:n])
	copy(outerBuf[sha256.BlockSize:], inner[:])
	return sha256.Sum256(outerBuf[:])
}

func buildS3ObjectURL(cfg s3PresignConfig, resolvedKey string) string {
	var stack [512]byte
	escapedPath := append(stack[:0], cfg.pathPrefix...)
	escapedPath = append(escapedPath, '/')
	escapedPath = appendEscapedS3URI(escapedPath, resolvedKey, false)
	var out strings.Builder
	out.Grow(len(cfg.urlPrefix) + len(escapedPath))
	out.WriteString(cfg.urlPrefix)
	out.Write(escapedPath)
	return out.String()
}

func validatePutConditions(method string, cond PutConditions) (contentLengthStr, checksumB64 string, headers map[string]string, err error) {
	if method != http.MethodPut || (!cond.HasContentLength && cond.SHA256Hex == "") {
		return "", "", nil, nil
	}
	headerCap := 1
	if cond.HasContentLength && cond.SHA256Hex != "" {
		headerCap = 2
	}
	headers = make(map[string]string, headerCap)
	if cond.HasContentLength {
		if cond.ContentLength < 0 {
			return "", "", nil, fmt.Errorf("%w: content-length must be non-negative", ErrInvalidPresignInput)
		}
		contentLengthStr = strconv.FormatInt(cond.ContentLength, 10)
		headers["Content-Length"] = contentLengthStr
	}
	if cond.SHA256Hex != "" {
		if len(cond.SHA256Hex) != sha256.Size*2 {
			return "", "", nil, fmt.Errorf("%w: sha256 must be 64 hex characters", ErrInvalidPresignInput)
		}
		var hexIn [sha256.Size * 2]byte
		copy(hexIn[:], cond.SHA256Hex)
		var rawSum [sha256.Size]byte
		if _, decErr := hex.Decode(rawSum[:], hexIn[:]); decErr != nil {
			return "", "", nil, fmt.Errorf("%w: sha256 must be 64 hex characters", ErrInvalidPresignInput)
		}
		var b64Out [44]byte
		base64.StdEncoding.Encode(b64Out[:], rawSum[:])
		checksumB64 = string(b64Out[:])
		headers["x-amz-checksum-sha256"] = checksumB64
	}
	return contentLengthStr, checksumB64, headers, nil
}

func s3SignedHeaders(contentLengthStr, checksumB64 string) string {
	// Strict ASCII order: "content-length" < "host" < "x-amz-checksum-sha256".
	switch {
	case contentLengthStr != "" && checksumB64 != "":
		return "content-length;host;x-amz-checksum-sha256"
	case contentLengthStr != "":
		return "content-length;host"
	case checksumB64 != "":
		return "host;x-amz-checksum-sha256"
	default:
		return "host"
	}
}

func appendS3CanonicalHeaders(dst []byte, canonicalHost, contentLengthStr, checksumB64 string) []byte {
	if contentLengthStr != "" {
		dst = append(dst, "content-length:"...)
		dst = append(dst, contentLengthStr...)
		dst = append(dst, '\n')
	}
	dst = append(dst, "host:"...)
	dst = append(dst, canonicalHost...)
	dst = append(dst, '\n')
	if checksumB64 != "" {
		dst = append(dst, "x-amz-checksum-sha256:"...)
		dst = append(dst, checksumB64...)
		dst = append(dst, '\n')
	}
	return dst
}

// presignS3URLWithConditions signs an S3 GET or PUT URL using AWS Signature
// Version 4 query parameters, optionally binding Content-Length and
// x-amz-checksum-sha256 as signed headers for PUT uploads.
func presignS3URLWithConditions(
	cfg s3PresignConfig,
	creds aws.Credentials,
	escapedAccessKey string,
	escapedSessionToken string,
	cachedDate string,
	cachedKey [32]byte,
	resolvedKey string,
	method string,
	signTime time.Time,
	cond PutConditions,
) (string, map[string]string, error) {
	xID, err := s3OperationXID(method)
	if err != nil {
		return "", nil, err
	}
	contentLengthStr, checksumB64, headers, err := validatePutConditions(method, cond)
	if err != nil {
		return "", nil, err
	}
	signedHeaders := s3SignedHeaders(contentLengthStr, checksumB64)

	utcTime := signTime.UTC()
	var timeBuf [len(sigV4TimeFormat)]byte
	amzDate := utcTime.AppendFormat(timeBuf[:0], sigV4TimeFormat)
	dateStamp := amzDate[:len(sigV4DateFormat)]

	// Build the canonical request in a stack-backed buffer so sha256.Sum256
	// runs without heap allocations and the escaped path/query slices can be
	// reused directly when assembling the final URL.
	var canonicalStack [1536]byte
	canonical := append(canonicalStack[:0], method...)
	canonical = append(canonical, '\n')

	pathStart := len(canonical)
	canonical = append(canonical, cfg.pathPrefix...)
	canonical = append(canonical, '/')
	canonical = appendEscapedS3URI(canonical, resolvedKey, false)
	pathEnd := len(canonical)

	canonical = append(canonical, '\n')
	queryStart := len(canonical)
	canonical = appendS3CanonicalQuery(canonical, cfg, creds, escapedAccessKey, escapedSessionToken, dateStamp, amzDate, signedHeaders, xID)
	queryEnd := len(canonical)

	canonical = append(canonical, '\n')
	canonical = appendS3CanonicalHeaders(canonical, cfg.canonicalHost, contentLengthStr, checksumB64)
	canonical = append(canonical, '\n')
	canonical = append(canonical, signedHeaders...)
	canonical = append(canonical, "\n"+sigV4UnsignedPayload...)

	reqHash := sha256.Sum256(canonical)
	var reqHashHex [sha256.Size * 2]byte
	hex.Encode(reqHashHex[:], reqHash[:])

	signingKey := cachedKey
	if len(cachedDate) != len(dateStamp) || cachedDate != string(dateStamp) {
		signingKey = deriveOrCacheS3SigningKey(creds.SecretAccessKey, dateStamp, cfg.region)
	}

	var stsStack [192]byte
	sts := append(stsStack[:0], sigV4Algorithm+"\n"...)
	sts = append(sts, amzDate...)
	sts = append(sts, '\n')
	sts = append(sts, dateStamp...)
	sts = append(sts, cfg.stsScopeSuffix...)
	sts = append(sts, reqHashHex[:]...)

	sigSum := hmacSHA256Bytes(signingKey[:], sts)
	var sigHex [sha256.Size * 2]byte
	hex.Encode(sigHex[:], sigSum[:])

	escapedPath := canonical[pathStart:pathEnd]
	canonicalQuery := canonical[queryStart:queryEnd]

	var out strings.Builder
	out.Grow(len(cfg.urlPrefix) + len(escapedPath) + 1 + len(canonicalQuery) + len("&X-Amz-Signature=") + len(sigHex))
	out.WriteString(cfg.urlPrefix)
	out.Write(escapedPath)
	out.WriteByte('?')
	out.Write(canonicalQuery)
	out.WriteString("&X-Amz-Signature=")
	out.Write(sigHex[:])
	return out.String(), headers, nil
}

// appendS3CanonicalQuery appends the SigV4 query parameters in strict ASCII
// key order (X-Amz-Algorithm < X-Amz-Credential < X-Amz-Date < X-Amz-Expires <
// X-Amz-Security-Token < X-Amz-SignedHeaders < x-id), avoiding map allocation
// and sorting.
func appendS3CanonicalQuery(
	dst []byte,
	cfg s3PresignConfig,
	creds aws.Credentials,
	escapedAccessKey string,
	escapedSessionToken string,
	dateStamp, amzDate []byte,
	signedHeaders, xID string,
) []byte {
	dst = append(dst, "X-Amz-Algorithm="+sigV4Algorithm+"&X-Amz-Credential="...)
	if escapedAccessKey != "" {
		dst = append(dst, escapedAccessKey...)
	} else {
		dst = appendEscapedS3URI(dst, creds.AccessKeyID, true)
	}
	dst = append(dst, "%2F"...)
	dst = append(dst, dateStamp...)
	dst = append(dst, cfg.credScopeSuffix...)
	dst = append(dst, amzDate...)
	dst = append(dst, "&X-Amz-Expires="...)
	dst = append(dst, cfg.expiresSecStr...)
	if creds.SessionToken != "" {
		dst = append(dst, "&X-Amz-Security-Token="...)
		if escapedSessionToken != "" {
			dst = append(dst, escapedSessionToken...)
		} else {
			dst = appendEscapedS3URI(dst, creds.SessionToken, true)
		}
	}
	dst = append(dst, "&X-Amz-SignedHeaders="...)
	dst = appendEscapedS3URI(dst, signedHeaders, true)
	dst = append(dst, "&x-id="...)
	dst = append(dst, xID...)
	return dst
}

func appendEscapedS3URI(dst []byte, s string, escapeSlash bool) []byte {
	threshold := uint8(2)
	if escapeSlash {
		threshold = 1
	}
	start := 0
	for i := range len(s) {
		c := s[i]
		if s3EscapeClass[c] < threshold {
			continue
		}
		if start < i {
			dst = append(dst, s[start:i]...)
		}
		dst = append(dst, '%', sigV4UpperHex[c>>4], sigV4UpperHex[c&0x0F])
		start = i + 1
	}
	if start < len(s) {
		dst = append(dst, s[start:]...)
	}
	return dst
}
