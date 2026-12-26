// Package valkeyboot provides shared Valkey client bootstrap, cluster address
// translation with TLS SNI preservation, readiness check construction, and
// bounded millisecond timeout parsing for Valkey-connected binaries.
package valkeyboot

import (
	"context"
	"crypto/tls"
	"fmt"
	"math"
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

// maxDurationMillis is the largest whole millisecond interval representable by time.Duration.
const maxDurationMillis int64 = math.MaxInt64 / int64(time.Millisecond)

// ClusterRetryConfig carries Class-C Valkey cluster topology refresh and retry
// policy values loaded from service configuration rather than hardcoded timers.
// Zero fields leave the corresponding go-redis ClusterOptions unset; negative
// values of -1 explicitly disable redirects or backoff in go-redis.
type ClusterRetryConfig struct {
	StateReloadInterval time.Duration
	MaxRedirects        int
	MinRetryBackoff     time.Duration
	MaxRetryBackoff     time.Duration
}

// Validate checks that every configured cluster retry/reload value is in range.
func (c ClusterRetryConfig) Validate() error {
	if c.StateReloadInterval < 0 {
		return fmt.Errorf("valkeyboot: cluster state_reload_interval must be non-negative, got %s", c.StateReloadInterval)
	}
	if c.MaxRedirects < -1 {
		return fmt.Errorf("valkeyboot: cluster max_redirects must be >= -1, got %d", c.MaxRedirects)
	}
	if c.MinRetryBackoff < -1 || c.MaxRetryBackoff < -1 {
		return fmt.Errorf("valkeyboot: cluster retry backoff must be >= -1, got min=%s max=%s", c.MinRetryBackoff, c.MaxRetryBackoff)
	}
	if c.MinRetryBackoff > 0 && c.MaxRetryBackoff > 0 && c.MaxRetryBackoff < c.MinRetryBackoff {
		return fmt.Errorf("valkeyboot: cluster retry max backoff %s must be >= min backoff %s", c.MaxRetryBackoff, c.MinRetryBackoff)
	}
	return nil
}

type openConfig struct {
	cluster ClusterRetryConfig
}

// Option customizes Valkey client construction from Class-C configuration.
type Option func(*openConfig)

// WithClusterConfig threads Class-C cluster reload interval, redirect limit,
// and retry backoff settings into the go-redis ClusterOptions.
func WithClusterConfig(cfg ClusterRetryConfig) Option {
	return func(o *openConfig) {
		o.cluster = cfg
	}
}

// Connection abstracts a standalone or cluster Valkey client opened at process boot.
type Connection interface {
	Ping(ctx context.Context) *redis.StatusCmd
	Close() error
	DurabilityPin() redisstore.SlotClientProvider
}

type standaloneConnection struct{ *redis.Client }

func (c standaloneConnection) DurabilityPin() redisstore.SlotClientProvider {
	return redisstore.NewStandalonePin(c.Client)
}

type clusterConnection struct{ *redis.ClusterClient }

func (c clusterConnection) DurabilityPin() redisstore.SlotClientProvider {
	return redisstore.NewClusterPin(c.ClusterClient)
}

// ParseEnvMillis reads a non-negative millisecond timeout from key.
// Empty or whitespace-only values mean unset and return zero duration.
func ParseEnvMillis(key string) (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return 0, nil
	}
	ms, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || ms < 0 || ms > maxDurationMillis {
		return 0, fmt.Errorf("invalid %s %q: expected milliseconds between 0 and %d", key, raw, maxDurationMillis)
	}
	return time.Duration(ms) * time.Millisecond, nil
}

func parseTLSConfig() (*tls.Config, error) {
	raw := os.Getenv("CHEF_REDIS_TLS_ENABLED")
	if raw == "" {
		return nil, nil
	}
	enabled, err := strconv.ParseBool(raw)
	if err != nil {
		return nil, fmt.Errorf("invalid CHEF_REDIS_TLS_ENABLED %q: expected boolean", raw)
	}
	if !enabled {
		return nil, nil
	}
	return &tls.Config{MinVersion: tls.VersionTLS13}, nil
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

func openClusterClient(clusterRaw, username, password string, tlsConfig *tls.Config, clusterCfg ClusterRetryConfig) (Connection, error) {
	if err := clusterCfg.Validate(); err != nil {
		return nil, err
	}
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
		Addrs:                      addrs,
		Username:                   username,
		Password:                   password,
		DisableIdentity:            true,
		TLSConfig:                  tlsConfig,
		ClusterStateReloadInterval: clusterCfg.StateReloadInterval,
		MaxRedirects:               clusterCfg.MaxRedirects,
		MinRetryBackoff:            clusterCfg.MinRetryBackoff,
		MaxRetryBackoff:            clusterCfg.MaxRetryBackoff,
		// Valkey is the supported server; it does not use Redis maintenance
		// notification negotiation. Disable it explicitly so concurrent pinned
		// connections cannot race while downgrading the shared client options.
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	}
	if len(translations) != 0 {
		options.Dialer = mappedClusterDialer(translations, tlsConfig, &options.DialTimeout)
	}
	return clusterConnection{redis.NewClusterClient(options)}, nil
}

// OpenFromEnv constructs a lazy standalone or cluster Valkey connection from
// CHEF_REDIS_* environment variables and optional Class-C configuration.
// Configuration validation fails fast at boot while network connectivity is
// established lazily on first command or readiness PING.
func OpenFromEnv(opts ...Option) (Connection, error) {
	var cfg openConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	addr := strings.TrimSpace(os.Getenv("CHEF_REDIS_ADDR"))
	clusterRaw := strings.TrimSpace(os.Getenv("CHEF_REDIS_CLUSTER_ADDRS"))
	if addr != "" && clusterRaw != "" {
		return nil, fmt.Errorf("choose either CHEF_REDIS_ADDR or CHEF_REDIS_CLUSTER_ADDRS, not both")
	}
	if addr == "" && clusterRaw == "" {
		return nil, fmt.Errorf("CHEF_REDIS_ADDR or CHEF_REDIS_CLUSTER_ADDRS is required")
	}
	tlsConfig, err := parseTLSConfig()
	if err != nil {
		return nil, err
	}
	username := os.Getenv("CHEF_REDIS_ACL_USER")
	password := os.Getenv("CHEF_REDIS_ACL_PASSWORD")
	if clusterRaw != "" {
		return openClusterClient(clusterRaw, username, password, tlsConfig, cfg.cluster)
	}
	return standaloneConnection{redis.NewClient(&redis.Options{
		Addr:            addr,
		Username:        username,
		Password:        password,
		DisableIdentity: true,
		TLSConfig:       tlsConfig,
		// See openClusterClient: maintenance notifications are not part of
		// the supported Valkey protocol surface.
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})}, nil
}

// ReadinessCheck constructs the observability readiness check named "valkey"
// backed by conn.Ping, applying timeout when positive.
func ReadinessCheck(conn Connection, timeout time.Duration) observability.Check {
	return observability.Check{
		Name: "valkey",
		Func: func(ctx context.Context) error {
			if timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, timeout)
				defer cancel()
			}
			return conn.Ping(ctx).Err()
		},
	}
}

// OpenReadinessFromEnv opens the Valkey connection from CHEF_REDIS_* variables
// and wraps it in a "valkey" readiness check configured by
// CHEF_REDIS_READINESS_TIMEOUT_MS.
func OpenReadinessFromEnv(opts ...Option) (observability.Check, Connection, error) {
	client, err := OpenFromEnv(opts...)
	if err != nil {
		return observability.Check{}, nil, err
	}
	readinessTimeout, err := ParseEnvMillis("CHEF_REDIS_READINESS_TIMEOUT_MS")
	if err != nil {
		_ = client.Close()
		return observability.Check{}, nil, err
	}
	return ReadinessCheck(client, readinessTimeout), client, nil
}
