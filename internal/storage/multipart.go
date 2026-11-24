package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// MultipartAPI is the subset of the S3 client used by the multipart engine.
// *s3.Client satisfies it; tests substitute fakes.
type MultipartAPI interface {
	CreateMultipartUpload(ctx context.Context, params *s3.CreateMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error)
	UploadPart(ctx context.Context, params *s3.UploadPartInput, optFns ...func(*s3.Options)) (*s3.UploadPartOutput, error)
	CompleteMultipartUpload(ctx context.Context, params *s3.CompleteMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error)
	AbortMultipartUpload(ctx context.Context, params *s3.AbortMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error)
}

// Store uploads cache objects through S3-compatible multipart uploads and
// enforces trusted/untrusted key isolation on every operation.
type Store struct {
	api          MultipartAPI
	guard        *Guard
	bucket       string
	partSize     int64
	maxParts     int
	abortTimeout time.Duration
}

// New builds a Store backed by a real S3 client. Request and response
// checksums are calculated only when the operation requires them so S3,
// Cloudflare R2, MinIO and Backblaze B2 all interoperate.
func New(cfg Config) (*Store, error) {
	guard, err := prepare(cfg)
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
	return cfg.newStore(s3Client, guard), nil
}

func newWithAPI(api MultipartAPI, cfg Config) (*Store, error) {
	guard, err := prepare(cfg)
	if err != nil {
		return nil, err
	}
	return cfg.newStore(api, guard), nil
}

func prepare(cfg Config) (*Guard, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return NewGuard(cfg.Namespaces)
}

func (c Config) newStore(api MultipartAPI, guard *Guard) *Store {
	return &Store{
		api:          api,
		guard:        guard,
		bucket:       c.Bucket,
		partSize:     c.PartSize,
		maxParts:     MaxMultipartParts,
		abortTimeout: c.AbortTimeout,
	}
}

// ResolveKey maps (scope, tenant, key) to a fully qualified object key.
func (s *Store) ResolveKey(scope Scope, tenant, key string) (string, error) {
	return s.guard.Resolve(scope, tenant, key)
}

// AuthorizeKey verifies a fully qualified object key belongs to the scope
// and tenant namespace.
func (s *Store) AuthorizeKey(scope Scope, tenant, objectKey string) error {
	return s.guard.Authorize(scope, tenant, objectKey)
}

// NamespacePrefix returns the listing prefix for a scope and tenant.
func (s *Store) NamespacePrefix(scope Scope, tenant string) (string, error) {
	return s.guard.Prefix(scope, tenant)
}

// ObjectAttrs carries optional object metadata applied at creation time.
type ObjectAttrs struct {
	ContentType string
	Metadata    map[string]string
}

// UploadResult reports the outcome of a completed multipart upload.
type UploadResult struct {
	Key   string
	Parts int
	Bytes int64
}

// Upload streams body through a multipart upload into the namespace resolved
// from (scope, tenant, key). size is the exact object length in bytes, or a
// negative value when the length is not known up front; the stream is always
// consumed in part-sized chunks so memory stays bounded by partSize.
func (s *Store) Upload(ctx context.Context, scope Scope, tenant, key string, attrs ObjectAttrs, body io.Reader, size int64) (UploadResult, error) {
	objectKey, err := s.guard.Resolve(scope, tenant, key)
	if err != nil {
		return UploadResult{}, err
	}
	if body == nil {
		return UploadResult{}, errors.New("upload body is nil")
	}
	if size == 0 {
		return UploadResult{}, errors.New("empty objects are not supported by the multipart uploader")
	}
	if size > 0 && partsFor(size, s.partSize) > int64(s.maxParts) {
		return UploadResult{}, fmt.Errorf("object of %d bytes needs more than %d multipart parts", size, s.maxParts)
	}
	return s.uploadMultipart(ctx, objectKey, attrs, body, size)
}

func partsFor(size, partSize int64) int64 {
	parts := size / partSize
	if size%partSize != 0 {
		parts++
	}
	return parts
}

func (s *Store) uploadMultipart(ctx context.Context, key string, attrs ObjectAttrs, body io.Reader, declaredSize int64) (UploadResult, error) {
	input := &s3.CreateMultipartUploadInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	}
	if attrs.ContentType != "" {
		input.ContentType = aws.String(attrs.ContentType)
	}
	if len(attrs.Metadata) > 0 {
		input.Metadata = attrs.Metadata
	}
	created, err := s.api.CreateMultipartUpload(ctx, input)
	if err != nil {
		return UploadResult{}, fmt.Errorf("create multipart upload: %w", err)
	}
	uploadID := ""
	if created != nil && created.UploadId != nil {
		uploadID = *created.UploadId
	}
	if uploadID == "" {
		return UploadResult{}, errors.New("create multipart upload returned no upload id")
	}

	parts, total, err := s.uploadParts(ctx, key, uploadID, body)
	if err == nil && declaredSize > 0 && total != declaredSize {
		err = fmt.Errorf("stream delivered %d bytes, declared size was %d", total, declaredSize)
	}
	if err == nil {
		err = s.completeUpload(ctx, key, uploadID, parts)
	}
	if err != nil {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.abortTimeout)
		defer cancel()
		if abortErr := s.abortUpload(cleanupCtx, key, uploadID); abortErr != nil {
			err = errors.Join(err, abortErr)
		}
		return UploadResult{}, err
	}
	return UploadResult{Key: key, Parts: len(parts), Bytes: total}, nil
}

func (s *Store) uploadParts(ctx context.Context, key, uploadID string, body io.Reader) ([]types.CompletedPart, int64, error) {
	chunker := newPartChunker(body, s.partSize)
	var parts []types.CompletedPart
	var total int64
	for partNum := int32(1); ; partNum++ {
		if int(partNum) > s.maxParts {
			return nil, total, fmt.Errorf("multipart upload exceeds %d parts", s.maxParts)
		}
		chunk, last, err := chunker.next()
		if err != nil {
			return nil, total, fmt.Errorf("read upload stream: %w", err)
		}
		if len(chunk) == 0 {
			break
		}
		out, err := s.api.UploadPart(ctx, &s3.UploadPartInput{
			Bucket:        aws.String(s.bucket),
			Key:           aws.String(key),
			PartNumber:    aws.Int32(partNum),
			UploadId:      aws.String(uploadID),
			Body:          bytes.NewReader(chunk),
			ContentLength: aws.Int64(int64(len(chunk))),
		})
		if err != nil {
			return nil, total, fmt.Errorf("upload part %d: %w", partNum, err)
		}
		if out == nil || out.ETag == nil || *out.ETag == "" {
			return nil, total, fmt.Errorf("upload part %d returned no ETag", partNum)
		}
		parts = append(parts, types.CompletedPart{
			PartNumber: aws.Int32(partNum),
			ETag:       out.ETag,
		})
		total += int64(len(chunk))
		if last {
			break
		}
	}
	if len(parts) == 0 {
		return nil, total, errors.New("upload stream is empty")
	}
	return parts, total, nil
}

func (s *Store) completeUpload(ctx context.Context, key, uploadID string, parts []types.CompletedPart) error {
	_, err := s.api.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:          aws.String(s.bucket),
		Key:             aws.String(key),
		UploadId:        aws.String(uploadID),
		MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
	})
	if err != nil {
		return fmt.Errorf("complete multipart upload: %w", err)
	}
	return nil
}

func (s *Store) abortUpload(ctx context.Context, key, uploadID string) error {
	_, err := s.api.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
		Bucket:   aws.String(s.bucket),
		Key:      aws.String(key),
		UploadId: aws.String(uploadID),
	})
	if err != nil {
		return fmt.Errorf("abort multipart upload: %w", err)
	}
	return nil
}

// partChunker slices a stream into part-sized chunks with a one-byte
// lookahead, so the final chunk is detected without knowing the total size.
// The returned chunk is only valid until the next call to next.
type partChunker struct {
	r        io.Reader
	buf      []byte
	partSize int64
	carry    byte
	hasCarry bool
	eof      bool
}

func newPartChunker(r io.Reader, partSize int64) *partChunker {
	return &partChunker{
		r:        r,
		buf:      make([]byte, partSize+1),
		partSize: partSize,
	}
}

// next returns the next chunk, whether it is the last one, or an error. A nil
// chunk with last=true signals a clean end of stream.
func (c *partChunker) next() ([]byte, bool, error) {
	start := int64(0)
	if c.hasCarry {
		c.buf[0] = c.carry
		c.hasCarry = false
		start = 1
	}
	for n := start; ; {
		if c.eof {
			return c.buf[:n], true, nil
		}
		m, err := c.r.Read(c.buf[n:])
		n += int64(m)
		// Only an actual EOF is a clean end. ReadFull would synthesize
		// ErrUnexpectedEOF for a short final part and discard errors on a full read.
		if err == nil && m == 0 {
			return nil, false, io.ErrNoProgress
		}
		if err != nil && err != io.EOF {
			return nil, false, err
		}
		c.eof = err == io.EOF
		if n > c.partSize {
			c.carry = c.buf[c.partSize]
			c.hasCarry = true
			return c.buf[:c.partSize], false, nil
		}
	}
}
