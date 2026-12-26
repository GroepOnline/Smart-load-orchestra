package valkeyboot

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
)

type stubConnection struct {
	pingFn func(ctx context.Context) error
	closed bool
}

func (s *stubConnection) Ping(ctx context.Context) *redis.StatusCmd {
	cmd := redis.NewStatusCmd(ctx)
	if s.pingFn != nil {
		if err := s.pingFn(ctx); err != nil {
			cmd.SetErr(err)
			return cmd
		}
	}
	cmd.SetVal("PONG")
	return cmd
}

func (s *stubConnection) Close() error {
	s.closed = true
	return nil
}

func (s *stubConnection) DurabilityPin() redisstore.SlotClientProvider { return nil }

func TestOpenFromEnvStandaloneAndCluster(t *testing.T) {
	t.Run("missing addr and cluster", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_ADDR", "")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "")
		if _, err := OpenFromEnv(); err == nil {
			t.Fatal("missing address = nil error")
		}
	})
	t.Run("standalone and cluster conflict", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_ADDR", "127.0.0.1:6379")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "127.0.0.1:7000,127.0.0.1:7001")
		if _, err := OpenFromEnv(); err == nil {
			t.Fatal("conflicting standalone and cluster env = nil error")
		}
	})
	t.Run("whitespace standalone addr", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_ADDR", "  ")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "")
		if _, err := OpenFromEnv(); err == nil {
			t.Fatal("whitespace CHEF_REDIS_ADDR = nil error")
		}
	})
	t.Run("empty cluster list", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_ADDR", "")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", " , ")
		if _, err := OpenFromEnv(); err == nil {
			t.Fatal("empty CHEF_REDIS_CLUSTER_ADDRS = nil error")
		}
	})
	t.Run("invalid tls bool", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_ADDR", "127.0.0.1:6379")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "")
		t.Setenv("CHEF_REDIS_TLS_ENABLED", "bogus")
		if _, err := OpenFromEnv(); err == nil {
			t.Fatal("invalid CHEF_REDIS_TLS_ENABLED = nil error")
		}
	})
	t.Run("standalone client options and durability pin", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_ADDR", "127.0.0.1:6379")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "")
		t.Setenv("CHEF_REDIS_TLS_ENABLED", "true")
		t.Setenv("CHEF_REDIS_ACL_USER", "acl_relay")
		t.Setenv("CHEF_REDIS_ACL_PASSWORD", "secret")
		conn, err := OpenFromEnv()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		if conn.DurabilityPin() == nil {
			t.Fatal("standalone durability pin is nil")
		}
		sc, ok := conn.(standaloneConnection)
		if !ok {
			t.Fatalf("got %T, want standaloneConnection", conn)
		}
		opts := sc.Options()
		if !opts.DisableIdentity {
			t.Fatal("expected DisableIdentity=true")
		}
		if opts.TLSConfig == nil || opts.TLSConfig.MinVersion != tls.VersionTLS13 {
			t.Fatalf("TLSConfig = %+v, want MinVersion TLS 1.3", opts.TLSConfig)
		}
		if opts.MaintNotificationsConfig == nil || opts.MaintNotificationsConfig.Mode != maintnotifications.ModeDisabled {
			t.Fatalf("MaintNotificationsConfig = %+v, want ModeDisabled", opts.MaintNotificationsConfig)
		}
	})
	t.Run("cluster client options, addr map, and durability pin", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_ADDR", "")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "127.0.0.1:7000, 127.0.0.1:7001")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDR_MAP", "node1.internal:6379=127.0.0.1:7000, node2.internal:6379=127.0.0.1:7001")
		t.Setenv("CHEF_REDIS_TLS_ENABLED", "true")
		clusterCfg := ClusterRetryConfig{
			StateReloadInterval: 5 * time.Second,
			MaxRedirects:        4,
			MinRetryBackoff:     10 * time.Millisecond,
			MaxRetryBackoff:     250 * time.Millisecond,
		}
		conn, err := OpenFromEnv(WithClusterConfig(clusterCfg))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		if conn.DurabilityPin() == nil {
			t.Fatal("cluster durability pin is nil")
		}
		cc, ok := conn.(clusterConnection)
		if !ok {
			t.Fatalf("got %T, want clusterConnection", conn)
		}
		opts := cc.Options()
		if !opts.DisableIdentity {
			t.Fatal("expected DisableIdentity=true")
		}
		if opts.TLSConfig == nil || opts.TLSConfig.MinVersion != tls.VersionTLS13 {
			t.Fatalf("TLSConfig = %+v, want MinVersion TLS 1.3", opts.TLSConfig)
		}
		if opts.MaintNotificationsConfig == nil || opts.MaintNotificationsConfig.Mode != maintnotifications.ModeDisabled {
			t.Fatalf("MaintNotificationsConfig = %+v, want ModeDisabled", opts.MaintNotificationsConfig)
		}
		if opts.ClusterStateReloadInterval != clusterCfg.StateReloadInterval {
			t.Fatalf("ClusterStateReloadInterval = %s, want %s", opts.ClusterStateReloadInterval, clusterCfg.StateReloadInterval)
		}
		if opts.MaxRedirects != clusterCfg.MaxRedirects {
			t.Fatalf("MaxRedirects = %d, want %d", opts.MaxRedirects, clusterCfg.MaxRedirects)
		}
		if opts.MinRetryBackoff != clusterCfg.MinRetryBackoff {
			t.Fatalf("MinRetryBackoff = %s, want %s", opts.MinRetryBackoff, clusterCfg.MinRetryBackoff)
		}
		if opts.MaxRetryBackoff != clusterCfg.MaxRetryBackoff {
			t.Fatalf("MaxRetryBackoff = %s, want %s", opts.MaxRetryBackoff, clusterCfg.MaxRetryBackoff)
		}
		if opts.Dialer == nil {
			t.Fatal("expected mapped cluster dialer when CHEF_REDIS_CLUSTER_ADDR_MAP is set")
		}
	})
	t.Run("cluster rejects invalid retry config", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_ADDR", "")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "127.0.0.1:7000")
		t.Setenv("CHEF_REDIS_TLS_ENABLED", "false")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDR_MAP", "")
		for _, bad := range []ClusterRetryConfig{
			{StateReloadInterval: -time.Second},
			{MaxRedirects: -2},
			{MinRetryBackoff: -2},
			{MaxRetryBackoff: -2},
			{MinRetryBackoff: 100 * time.Millisecond, MaxRetryBackoff: 50 * time.Millisecond},
		} {
			if _, err := OpenFromEnv(WithClusterConfig(bad)); err == nil {
				t.Errorf("OpenFromEnv(%+v) = nil error, want validation error", bad)
			}
		}
	})
	t.Run("cluster rejects malformed addr map", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_ADDR", "")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "127.0.0.1:7000")
		t.Setenv("CHEF_REDIS_TLS_ENABLED", "false")
		for _, bad := range []string{
			"missing-equals",
			"node1:6379=",
			"=127.0.0.1:7000",
			"no-port=127.0.0.1:7000",
			"node1:6379=no-port",
		} {
			t.Setenv("CHEF_REDIS_CLUSTER_ADDR_MAP", bad)
			if _, err := OpenFromEnv(); err == nil {
				t.Errorf("malformed CHEF_REDIS_CLUSTER_ADDR_MAP %q = nil error", bad)
			}
		}
	})
}

func TestOpenReadinessFromEnv(t *testing.T) {
	t.Run("missing addr", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_ADDR", "")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "")
		if _, _, err := OpenReadinessFromEnv(); err == nil {
			t.Fatal("missing CHEF_REDIS_ADDR = nil error")
		}
	})
	t.Run("invalid tls bool", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_ADDR", "127.0.0.1:1")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "")
		t.Setenv("CHEF_REDIS_TLS_ENABLED", "bogus")
		if _, _, err := OpenReadinessFromEnv(); err == nil {
			t.Fatal("invalid CHEF_REDIS_TLS_ENABLED = nil error")
		}
	})
	t.Run("invalid readiness timeout", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_ADDR", "127.0.0.1:1")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "")
		t.Setenv("CHEF_REDIS_TLS_ENABLED", "false")
		t.Setenv("CHEF_REDIS_READINESS_TIMEOUT_MS", "bogus")
		if _, _, err := OpenReadinessFromEnv(); err == nil {
			t.Fatal("invalid CHEF_REDIS_READINESS_TIMEOUT_MS = nil error")
		}
	})
	t.Run("ping error surfaces", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_ADDR", "127.0.0.1:1")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "")
		t.Setenv("CHEF_REDIS_TLS_ENABLED", "false")
		t.Setenv("CHEF_REDIS_ACL_USER", "")
		t.Setenv("CHEF_REDIS_ACL_PASSWORD", "")
		t.Setenv("CHEF_REDIS_READINESS_TIMEOUT_MS", "1000")
		check, closer, err := OpenReadinessFromEnv()
		if err != nil {
			t.Fatal(err)
		}
		if closer != nil {
			defer func() { _ = closer.Close() }()
		}
		if check.Name != "valkey" {
			t.Fatalf("check.Name = %q, want valkey", check.Name)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := check.Func(ctx); err == nil {
			t.Fatal("ping against closed loopback port = nil error")
		}
	})
}

func TestReadinessCheckTimeout(t *testing.T) {
	t.Run("applies timeout deadline", func(t *testing.T) {
		var hasDeadline bool
		conn := &stubConnection{
			pingFn: func(ctx context.Context) error {
				_, hasDeadline = ctx.Deadline()
				return nil
			},
		}
		check := ReadinessCheck(conn, 250*time.Millisecond)
		if check.Name != "valkey" {
			t.Fatalf("check.Name = %q, want valkey", check.Name)
		}
		if err := check.Func(context.Background()); err != nil {
			t.Fatalf("check.Func: %v", err)
		}
		if !hasDeadline {
			t.Fatal("expected readiness timeout to attach a context deadline")
		}
	})
	t.Run("zero timeout leaves context without extra deadline", func(t *testing.T) {
		var hasDeadline bool
		errPingFailed := errors.New("ping failed")
		conn := &stubConnection{
			pingFn: func(ctx context.Context) error {
				_, hasDeadline = ctx.Deadline()
				return errPingFailed
			},
		}
		check := ReadinessCheck(conn, 0)
		if err := check.Func(context.Background()); !errors.Is(err, errPingFailed) {
			t.Fatalf("check.Func err = %v, want %v", err, errPingFailed)
		}
		if hasDeadline {
			t.Fatal("expected no deadline when readiness timeout is zero")
		}
	})
}

func TestMappedClusterDialerPlainTCPTranslation(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()

	accepted := make(chan struct{})
	go func() {
		defer close(accepted)
		c, err := listener.Accept()
		if err == nil {
			_ = c.Close()
		}
	}()

	announced := "announced.internal:6379"
	target := listener.Addr().String()
	timeout := time.Second
	dial := mappedClusterDialer(map[string]string{announced: target}, nil, &timeout)
	conn, err := dial(t.Context(), "tcp", announced)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	<-accepted
}

func TestMappedClusterDialerPreservesTLSIdentity(t *testing.T) {
	server := httptest.NewTLSServer(http.NotFoundHandler())
	defer server.Close()

	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	config := &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}
	announced := "example.com:6379" // httptest's certificate includes this DNS name.
	untrusted := "other.invalid:6379"
	target := server.Listener.Addr().String()
	timeout := 2 * time.Second
	dial := mappedClusterDialer(map[string]string{announced: target, untrusted: target}, config, &timeout)

	conn, err := dial(t.Context(), "tcp", announced)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	secured, ok := conn.(*tls.Conn)
	if !ok || secured.ConnectionState().ServerName != "example.com" {
		t.Fatal("expected TLS authenticated against the announced address")
	}
	if wrong, err := dial(t.Context(), "tcp", untrusted); err == nil {
		_ = wrong.Close()
		t.Fatal("accepted the certificate for a different announced address")
	}
	if bad, err := dial(t.Context(), "tcp", "missing-port"); err == nil {
		_ = bad.Close()
		t.Fatal("accepted invalid announced address without port")
	}
}

func TestMappedClusterDialerAppliesTLSHandshakeTimeout(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()

	timeout := 30 * time.Millisecond
	announced := "stalled.example.com:6379"
	target := listener.Addr().String()
	dial := mappedClusterDialer(map[string]string{announced: target}, &tls.Config{MinVersion: tls.VersionTLS13}, &timeout)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	started := time.Now()
	conn, err := dial(ctx, "tcp", announced)
	if err == nil {
		_ = conn.Close()
		t.Fatal("stalled TLS handshake unexpectedly succeeded")
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("stalled TLS handshake took %s, dial timeout was not applied", elapsed)
	}
}

func TestParseEnvMillisBounds(t *testing.T) {
	const largest = math.MaxInt64 / int64(time.Millisecond)

	t.Setenv("VALKEYBOOT_TEST_EMPTY", "")
	if got, err := ParseEnvMillis("VALKEYBOOT_TEST_EMPTY"); err != nil || got != 0 {
		t.Fatalf("ParseEnvMillis(empty) = %v, %v; want 0, nil", got, err)
	}
	t.Setenv("VALKEYBOOT_TEST_SPACES", "   \t\n  ")
	if got, err := ParseEnvMillis("VALKEYBOOT_TEST_SPACES"); err != nil || got != 0 {
		t.Fatalf("ParseEnvMillis(whitespace) = %v, %v; want 0, nil", got, err)
	}
	t.Setenv("VALKEYBOOT_TEST_TRIMMED", "  250  ")
	if got, err := ParseEnvMillis("VALKEYBOOT_TEST_TRIMMED"); err != nil || got != 250*time.Millisecond {
		t.Fatalf("ParseEnvMillis(trimmed) = %v, %v; want 250ms, nil", got, err)
	}

	for _, ms := range []int64{0, 1, largest} {
		t.Setenv("VALKEYBOOT_TEST_MILLIS", strconv.FormatInt(ms, 10))
		got, err := ParseEnvMillis("VALKEYBOOT_TEST_MILLIS")
		if err != nil || got.Milliseconds() != ms {
			t.Errorf("ParseEnvMillis(%d) = %v, %v", ms, got, err)
		}
	}

	for _, bad := range []string{
		"-1",
		"-5",
		"bogus",
		strconv.FormatInt(largest+1, 10),
		strconv.FormatInt(math.MaxInt64, 10),
		"99999999999999999999999",
	} {
		t.Setenv("VALKEYBOOT_TEST_BAD", bad)
		if got, err := ParseEnvMillis("VALKEYBOOT_TEST_BAD"); err == nil {
			t.Errorf("ParseEnvMillis(%q) = %v, nil; want error", bad, got)
		}
	}
}
