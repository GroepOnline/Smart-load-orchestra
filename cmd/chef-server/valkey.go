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
	"github.com/redis/go-redis/v9/maintnotifications"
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
		translations, err := parseClusterAddressMap(os.Getenv("CHEF_REDIS_CLUSTER_ADDR_MAP"))
		if err != nil {
			return nil, err
		}
		options := &redis.ClusterOptions{
			Addrs:           addrs,
			Username:        username,
			Password:        password,
			DisableIdentity: true,
			TLSConfig:       tlsConfig,
			// Valkey is the supported server; it does not use Redis maintenance
			// notification negotiation. Disable it explicitly so concurrent pinned
			// connections cannot race while downgrading the shared client options.
			MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
		}
		if len(translations) != 0 {
			options.Dialer = mappedClusterDialer(translations, tlsConfig, &options.DialTimeout)
		}
		return clusterValkey{redis.NewClusterClient(options)}, nil
	}
	return standaloneValkey{redis.NewClient(&redis.Options{
		Addr:            addr,
		Username:        username,
		Password:        password,
		DisableIdentity: true,
		TLSConfig:       tlsConfig,
		// See the cluster options above: maintenance notifications are not part
		// of the supported Valkey protocol surface.
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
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
