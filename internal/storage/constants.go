package storage

// Class A: minimum multipart part payload size in bytes. Every part except the
// last must be at least 5 MiB on the S3-compatible multipart API used for S3,
// Cloudflare R2, MinIO and the Backblaze B2 S3-compatible endpoint.
// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/qfacts.html
// checked: 2026-11-24
const MinMultipartPartBytes = 5 * 1024 * 1024

// Class A: maximum number of parts in one multipart upload.
// source: https://developers.cloudflare.com/r2/platform/limits/
// checked: 2026-11-24
const MaxMultipartParts = 10000

// Class A: maximum multipart part payload size in bytes (5 GiB).
// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/qfacts.html
// checked: 2026-11-24
const MaxMultipartPartBytes = 5 * 1024 * 1024 * 1024

// Class A: maximum object key length in bytes.
// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html
// checked: 2026-11-24
const MaxObjectKeyBytes = 1024
