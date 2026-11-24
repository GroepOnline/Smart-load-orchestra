package storage

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

func testCredentials() aws.CredentialsProvider {
	return aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: "ak", SecretAccessKey: "sk"}, nil
	})
}

func testConfig() Config {
	return Config{
		Endpoint:     "https://objects.example.com",
		Bucket:       "chef-cache",
		Region:       "auto",
		Credentials:  testCredentials(),
		Namespaces:   NamespacePolicy{Trusted: "cache/trusted", Untrusted: "cache/untrusted"},
		PartSize:     MinMultipartPartBytes,
		AbortTimeout: time.Second,
		UsePathStyle: true,
		Version:      "test-1.0.0",
	}
}

func TestConfigValidate(t *testing.T) {
	store, err := newWithAPI(&fakeAPI{}, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	if store.bucket != "chef-cache" || store.partSize != MinMultipartPartBytes || store.maxParts != MaxMultipartParts {
		t.Fatalf("store fields = %+v", store)
	}
}

func TestConfigValidateRejects(t *testing.T) {
	for _, tt := range []struct {
		name   string
		mutate func(*Config)
		want   string
	}{
		{"unparseable endpoint", func(c *Config) { c.Endpoint = "://nope" }, "not a valid http(s) URL"},
		{"missing scheme", func(c *Config) { c.Endpoint = "objects.example.com" }, "not a valid http(s) URL"},
		{"non-http scheme", func(c *Config) { c.Endpoint = "ftp://objects.example.com" }, "not a valid http(s) URL"},
		{"empty host", func(c *Config) { c.Endpoint = "https:///bucket" }, "not a valid http(s) URL"},
		{"empty bucket", func(c *Config) { c.Bucket = "" }, "bucket is empty"},
		{"empty region", func(c *Config) { c.Region = "" }, "region is empty"},
		{"nil credentials", func(c *Config) { c.Credentials = nil }, "credentials provider is required"},
		{"empty version", func(c *Config) { c.Version = "" }, "version is empty"},
		{"part below minimum", func(c *Config) { c.PartSize = MinMultipartPartBytes - 1 }, "outside"},
		{"part above maximum", func(c *Config) { c.PartSize = MaxMultipartPartBytes + 1 }, "outside"},
		{"zero abort timeout", func(c *Config) { c.AbortTimeout = 0 }, "abort timeout"},
		{"negative abort timeout", func(c *Config) { c.AbortTimeout = -time.Second }, "abort timeout"},
		{"zero part", func(c *Config) { c.PartSize = 0 }, "outside"},
		{"overlapping namespaces", func(c *Config) {
			c.Namespaces = NamespacePolicy{Trusted: "cache", Untrusted: "cache/untrusted"}
		}, "overlap"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := testConfig()
			tt.mutate(&cfg)
			if _, err := newWithAPI(&fakeAPI{}, cfg); err == nil {
				t.Fatal("expected error")
			} else if !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error %q does not contain %q", err, tt.want)
			}
		})
	}
}

func TestNewRejectsInvalidAgentVersion(t *testing.T) {
	cfg := testConfig()
	cfg.Version = "bad version!"
	if _, err := New(cfg); err == nil {
		t.Fatal("expected user-agent construction error")
	} else if !strings.Contains(err.Error(), "http client") {
		t.Fatalf("unexpected error: %v", err)
	}
}
