package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"os"
	"strconv"

	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/redis/go-redis/v9"
)

// valkeyReadiness constructs the Class-B trust-root client used only for the
// readiness probe. Connection state is intentionally lazy: startup validates
// configuration, while /readyz performs the actual PING.
func valkeyReadiness() (observability.Check, io.Closer, error) {
	addr := os.Getenv("CHEF_REDIS_ADDR")
	if addr == "" {
		return observability.Check{}, nil, fmt.Errorf("CHEF_REDIS_ADDR is required when chef-server listens")
	}
	tlsEnabled := false
	if raw := os.Getenv("CHEF_REDIS_TLS_ENABLED"); raw != "" {
		parsed, err := strconv.ParseBool(raw)
		if err != nil {
			return observability.Check{}, nil, fmt.Errorf("invalid CHEF_REDIS_TLS_ENABLED %q: expected boolean", raw)
		}
		tlsEnabled = parsed
	}
	options := &redis.Options{
		Addr:            addr,
		Username:        os.Getenv("CHEF_REDIS_ACL_USER"),
		Password:        os.Getenv("CHEF_REDIS_ACL_PASSWORD"),
		DisableIdentity: true,
	}
	if tlsEnabled {
		options.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS13}
	}
	client := redis.NewClient(options)
	return observability.Check{
		Name: "valkey",
		Func: func(ctx context.Context) error {
			return client.Ping(ctx).Err()
		},
	}, client, nil
}
