package storage

// Class A: maximum object key length in bytes.
// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html
// checked: 2026-11-24
const MaxObjectKeyBytes = 1024

// Class A: maximum number of keys returned per S3 ListObjectsV2 request.
// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html
// checked: 2026-12-20
const MaxListObjectsV2Keys = 1000
