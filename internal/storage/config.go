package storage

import (
	"fmt"
	"net/url"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

// Config is the Layer-1 object storage configuration. Every operational
// values are supplied by the caller; the package applies no operational defaults.
type Config struct {
	Endpoint    string
	Bucket      string
	Region      string
	Credentials aws.CredentialsProvider
	Namespaces  NamespacePolicy
	PartSize    int64
	// AbortTimeout bounds cleanup independently of the upload deadline.
	AbortTimeout time.Duration
	UsePathStyle bool
	Version      string
}

func (c Config) validate() error {
	u, err := url.Parse(c.Endpoint)
	if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") {
		return fmt.Errorf("storage endpoint %q is not a valid http(s) URL", c.Endpoint)
	}
	if c.Bucket == "" {
		return fmt.Errorf("storage bucket is empty")
	}
	if c.Region == "" {
		return fmt.Errorf("storage region is empty")
	}
	if c.Credentials == nil {
		return fmt.Errorf("storage credentials provider is required")
	}
	if c.Version == "" {
		return fmt.Errorf("storage version is empty")
	}
	if c.PartSize < MinMultipartPartBytes || c.PartSize > MaxMultipartPartBytes {
		return fmt.Errorf("storage part size %d is outside [%d, %d] bytes", c.PartSize, MinMultipartPartBytes, MaxMultipartPartBytes)
	}
	if c.AbortTimeout <= 0 {
		return fmt.Errorf("storage abort timeout must be positive")
	}
	return nil
}
