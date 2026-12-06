package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/redis/go-redis/v9"
)

type valkeyConnection interface {
	Ping(ctx context.Context) *redis.StatusCmd
	Close() error
	DurabilityPin() redisstore.SlotClientProvider
}

type standaloneValkey struct{ *redis.Client }

func (c standaloneValkey) DurabilityPin() redisstore.SlotClientProvider {
	return redisstore.NewStandalonePin(c.Client)
}

type clusterValkey struct{ *redis.ClusterClient }

func (c clusterValkey) DurabilityPin() redisstore.SlotClientProvider {
	return redisstore.NewClusterPin(c.ClusterClient)
}

func valkeyClient() (valkeyConnection, error) {
	addr := strings.TrimSpace(os.Getenv("CHEF_REDIS_ADDR"))
	clusterRaw := strings.TrimSpace(os.Getenv("CHEF_REDIS_CLUSTER_ADDRS"))
	if addr != "" && clusterRaw != "" {
		return nil, fmt.Errorf("choose either CHEF_REDIS_ADDR or CHEF_REDIS_CLUSTER_ADDRS, not both")
	}
	if addr == "" && clusterRaw == "" {
		return nil, fmt.Errorf("CHEF_REDIS_ADDR or CHEF_REDIS_CLUSTER_ADDRS is required when chef-server listens")
	}
	tlsEnabled := false
	if raw := os.Getenv("CHEF_REDIS_TLS_ENABLED"); raw != "" {
		parsed, err := strconv.ParseBool(raw)
		if err != nil {
			return nil, fmt.Errorf("invalid CHEF_REDIS_TLS_ENABLED %q: expected boolean", raw)
		}
		tlsEnabled = parsed
	}
	var tlsConfig *tls.Config
	if tlsEnabled {
		tlsConfig = &tls.Config{MinVersion: tls.VersionTLS13}
	}
	username := os.Getenv("CHEF_REDIS_ACL_USER")
	password := os.Getenv("CHEF_REDIS_ACL_PASSWORD")
	if clusterRaw != "" {
		addrs := make([]string, 0)
		for _, part := range strings.Split(clusterRaw, ",") {
			part = strings.TrimSpace(part)
			if part != "" {
				addrs = append(addrs, part)
			}
		}
		if len(addrs) == 0 {
			return nil, fmt.Errorf("CHEF_REDIS_CLUSTER_ADDRS must contain at least one address")
		}
		return clusterValkey{redis.NewClusterClient(&redis.ClusterOptions{
			Addrs:           addrs,
			Username:        username,
			Password:        password,
			DisableIdentity: true,
			TLSConfig:       tlsConfig,
		})}, nil
	}
	return standaloneValkey{redis.NewClient(&redis.Options{
		Addr:            addr,
		Username:        username,
		Password:        password,
		DisableIdentity: true,
		TLSConfig:       tlsConfig,
	})}, nil
}

// valkeyReadiness constructs the Class-B trust-root client shared by the
// readiness probe and the plane stores. Connection state is intentionally
// lazy: startup validates configuration, while /readyz performs the actual
// PING; ownership stays with run(), which closes the client once on shutdown.
func valkeyReadiness() (observability.Check, valkeyConnection, error) {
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
