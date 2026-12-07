package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/redis/go-redis/v9"
)

// valkeyBackend is the serving-plane Valkey access boundary. Standalone and
// cluster mode both expose one slot-routed DurabilityPin provider; cluster
// address translation is explicit configuration for NAT/testcontainer
// topologies, never a hardcoded rewrite.
type valkeyBackend struct {
	slots redisstore.SlotClientProvider
	ping  func(context.Context) error
	close func() error
}

func (b *valkeyBackend) Close() error {
	if b == nil || b.close == nil {
		return nil
	}
	return b.close()
}

func parseBoolEnv(name string) (bool, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return false, nil
	}
	parsed, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("invalid %s %q: expected boolean", name, raw)
	}
	return parsed, nil
}

func valkeyTLSConfig(enabled bool) *tls.Config {
	if !enabled {
		return nil
	}
	return &tls.Config{MinVersion: tls.VersionTLS13}
}

func splitEnvAddrs(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if addr := strings.TrimSpace(part); addr != "" {
			out = append(out, addr)
		}
	}
	return out
}

func parseClusterAddressMap(raw string) (map[string]string, error) {
	out := make(map[string]string)
	if strings.TrimSpace(raw) == "" {
		return out, nil
	}
	for _, entry := range strings.Split(raw, ",") {
		from, to, ok := strings.Cut(entry, "=")
		from, to = strings.TrimSpace(from), strings.TrimSpace(to)
		if !ok || from == "" || to == "" {
			return nil, fmt.Errorf("invalid CHEF_REDIS_CLUSTER_ADDR_MAP entry %q: expected announced-host:port=dial-host:port", entry)
		}
		for _, addr := range []string{from, to} {
			if _, _, err := net.SplitHostPort(addr); err != nil {
				return nil, fmt.Errorf("invalid CHEF_REDIS_CLUSTER_ADDR_MAP address %q: %w", addr, err)
			}
		}
		out[from] = to
	}
	return out, nil
}

// mappedClusterDialer preserves the announced node's TLS identity even when
// the TCP connection must use a translated address.
func mappedClusterDialer(translations map[string]string, tlsConfig *tls.Config, timeout *time.Duration) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, announced string) (net.Conn, error) {
		addr := announced
		if mapped, ok := translations[announced]; ok {
			addr = mapped
		}
		netDialer := &net.Dialer{}
		if timeout != nil && *timeout > 0 {
			netDialer.Timeout = *timeout
		}
		if tlsConfig == nil {
			return netDialer.DialContext(ctx, network, addr)
		}
		config := tlsConfig
		if config.ServerName == "" {
			host, _, err := net.SplitHostPort(announced)
			if err != nil {
				return nil, fmt.Errorf("invalid announced Valkey node address %q: %w", announced, err)
			}
			config = tlsConfig.Clone()
			config.ServerName = host
		}
		dialer := tls.Dialer{NetDialer: netDialer, Config: config}
		return dialer.DialContext(ctx, network, addr)
	}
}

func valkeyClient() (*valkeyBackend, error) {
	tlsEnabled, err := parseBoolEnv("CHEF_REDIS_TLS_ENABLED")
	if err != nil {
		return nil, err
	}
	clusterEnabled, err := parseBoolEnv("CHEF_REDIS_CLUSTER_ENABLED")
	if err != nil {
		return nil, err
	}
	username := os.Getenv("CHEF_REDIS_ACL_USER")
	password := os.Getenv("CHEF_REDIS_ACL_PASSWORD")
	tlsConfig := valkeyTLSConfig(tlsEnabled)
	if clusterEnabled {
		addrs := splitEnvAddrs(os.Getenv("CHEF_REDIS_CLUSTER_ADDRS"))
		if len(addrs) == 0 {
			return nil, fmt.Errorf("CHEF_REDIS_CLUSTER_ADDRS is required when CHEF_REDIS_CLUSTER_ENABLED is true")
		}
		translations, err := parseClusterAddressMap(os.Getenv("CHEF_REDIS_CLUSTER_ADDR_MAP"))
		if err != nil {
			return nil, err
		}
		options := &redis.ClusterOptions{
			Addrs:           addrs,
			Username:        username,
			Password:        password,
			TLSConfig:       tlsConfig,
			DisableIdentity: true,
		}
		if len(translations) != 0 {
			options.Dialer = mappedClusterDialer(translations, tlsConfig, &options.DialTimeout)
		}
		client := redis.NewClusterClient(options)
		return &valkeyBackend{
			slots: redisstore.NewClusterPin(client),
			ping:  func(ctx context.Context) error { return client.Ping(ctx).Err() },
			close: client.Close,
		}, nil
	}

	addr := os.Getenv("CHEF_REDIS_ADDR")
	if addr == "" {
		return nil, fmt.Errorf("CHEF_REDIS_ADDR is required when chef-server listens")
	}
	options := &redis.Options{
		Addr:            addr,
		Username:        username,
		Password:        password,
		TLSConfig:       tlsConfig,
		DisableIdentity: true,
	}
	client := redis.NewClient(options)
	return &valkeyBackend{
		slots: redisstore.NewStandalonePin(client),
		ping:  func(ctx context.Context) error { return client.Ping(ctx).Err() },
		close: client.Close,
	}, nil
}

// valkeyReadiness constructs the Class-B trust-root client shared by the
// readiness probe and the plane stores. Connection state is intentionally
// lazy: startup validates configuration, while /readyz performs the actual
// PING; ownership stays with run(), which closes the client once on shutdown.
func valkeyReadiness() (observability.Check, *valkeyBackend, error) {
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
			return client.ping(ctx)
		},
	}, client, nil
}
