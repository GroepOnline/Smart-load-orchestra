package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"os"
	"strconv"

	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/redis/go-redis/v9"
)

func valkeyClient() (*redis.Client, error) {
	addr := os.Getenv("CHEF_REDIS_ADDR")
	if addr == "" {
		return nil, fmt.Errorf("CHEF_REDIS_ADDR is required when chef-server listens")
	}
	tlsEnabled := false
	if raw := os.Getenv("CHEF_REDIS_TLS_ENABLED"); raw != "" {
		parsed, err := strconv.ParseBool(raw)
		if err != nil {
			return nil, fmt.Errorf("invalid CHEF_REDIS_TLS_ENABLED %q: expected boolean", raw)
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
	return redis.NewClient(options), nil
}

// valkeyReadiness constructs the Class-B trust-root client shared by the
// readiness probe and the plane stores. Connection state is intentionally
// lazy: startup validates configuration, while /readyz performs the actual
// PING; ownership stays with run(), which closes the client once on shutdown.
func valkeyReadiness() (observability.Check, *redis.Client, error) {
	client, err := valkeyClient()
	if err != nil {
		return observability.Check{}, nil, err
	}
	readinessTimeout, err := envMillis("CHEF_REDIS_READINESS_TIMEOUT_MS")
	if err != nil {
		_ = client.Close()
		return observability.Check{}, nil, err
	}
	return observability.Check{
		Name: "valkey",
		Func: func(ctx context.Context) error {
			if readinessTimeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, readinessTimeout)
				defer cancel()
			}
			return client.Ping(ctx).Err()
		},
	}, client, nil
}
