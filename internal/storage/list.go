package storage

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// AttemptObject describes one uploaded object stored under an attempt's
// object-storage prefix.
type AttemptObject struct {
	Path         string
	SizeBytes    int64
	ETag         string
	LastModified time.Time
}

// AttemptObjectPage holds one cursor-paginated page of attempt artifacts
// returned directly from S3 ListObjectsV2.
type AttemptObjectPage struct {
	Items      []AttemptObject
	NextCursor string
}

// ListAttemptObjects lists uploaded objects under
// <prefix>/<tenant>/attempts/<attemptID>/ using an attempt-prefix-conditioned
// s3:ListBucket STS session and S3 ListObjectsV2.
func (p *Presigner) ListAttemptObjects(ctx context.Context, scope Scope, tenant, attemptID, cursor string, maxKeys int32) (AttemptObjectPage, error) {
	if maxKeys < 0 {
		return AttemptObjectPage{}, fmt.Errorf("%w: max keys must be non-negative", ErrInvalidPresignInput)
	}
	attemptPrefix, err := p.guard.AttemptPrefix(scope, tenant, attemptID)
	if err != nil {
		return AttemptObjectPage{}, fmt.Errorf("%w: %v", ErrInvalidPresignInput, err)
	}
	policy, err := BuildPrefixSessionPolicy(p.bucket, attemptPrefix, "s3:ListBucket")
	if err != nil {
		return AttemptObjectPage{}, err
	}
	key := stsCacheKey{
		scope:     scope,
		tenant:    tenant,
		attemptID: attemptID,
		action:    "s3:ListBucket",
	}
	session, err := p.getOrAssumeSession(ctx, key, policy)
	if err != nil {
		return AttemptObjectPage{}, err
	}
	input := &s3.ListObjectsV2Input{
		Bucket: aws.String(p.bucket),
		Prefix: aws.String(attemptPrefix),
	}
	if maxKeys > 0 {
		if maxKeys > MaxListObjectsV2Keys {
			maxKeys = MaxListObjectsV2Keys
		}
		input.MaxKeys = aws.Int32(maxKeys)
	}
	if cursor != "" {
		input.ContinuationToken = aws.String(cursor)
	}
	out, err := session.s3Client.ListObjectsV2(ctx, input)
	if err != nil {
		return AttemptObjectPage{}, fmt.Errorf("storage: list attempt objects: %w", err)
	}
	items := make([]AttemptObject, 0, len(out.Contents))
	for _, obj := range out.Contents {
		rawKey := aws.ToString(obj.Key)
		if !strings.HasPrefix(rawKey, attemptPrefix) {
			continue
		}
		relPath := strings.TrimPrefix(rawKey, attemptPrefix)
		if relPath == "" || strings.HasSuffix(relPath, "/") {
			continue
		}
		items = append(items, AttemptObject{
			Path:         relPath,
			SizeBytes:    aws.ToInt64(obj.Size),
			ETag:         strings.Trim(aws.ToString(obj.ETag), "\""),
			LastModified: aws.ToTime(obj.LastModified).UTC(),
		})
	}
	var nextCursor string
	if aws.ToBool(out.IsTruncated) && out.NextContinuationToken != nil {
		nextCursor = *out.NextContinuationToken
	}
	return AttemptObjectPage{
		Items:      items,
		NextCursor: nextCursor,
	}, nil
}
