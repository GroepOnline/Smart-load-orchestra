package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestValkeyReadinessConfiguration(t *testing.T) {
	t.Run("missing addr", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_ADDR", "")
		if _, _, err := valkeyReadiness(); err == nil {
			t.Fatal("missing CHEF_REDIS_ADDR = nil error")
		}
	})
	t.Run("invalid tls bool", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_ADDR", "127.0.0.1:1")
		t.Setenv("CHEF_REDIS_TLS_ENABLED", "bogus")
		if _, _, err := valkeyReadiness(); err == nil {
			t.Fatal("invalid CHEF_REDIS_TLS_ENABLED = nil error")
		}
	})
	t.Run("invalid readiness timeout", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_ADDR", "127.0.0.1:1")
		t.Setenv("CHEF_REDIS_TLS_ENABLED", "false")
		t.Setenv("CHEF_REDIS_READINESS_TIMEOUT_MS", "bogus")
		if _, _, err := valkeyReadiness(); err == nil {
			t.Fatal("invalid CHEF_REDIS_READINESS_TIMEOUT_MS = nil error")
		}
	})
	t.Run("ping error surfaces", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_ADDR", "127.0.0.1:1")
		t.Setenv("CHEF_REDIS_TLS_ENABLED", "false")
		t.Setenv("CHEF_REDIS_ACL_USER", "")
		t.Setenv("CHEF_REDIS_ACL_PASSWORD", "")
		t.Setenv("CHEF_REDIS_READINESS_TIMEOUT_MS", "1000")
		check, closer, err := valkeyReadiness()
		if err != nil {
			t.Fatal(err)
		}
		if closer != nil {
			defer func() { _ = closer.Close() }()
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := check.Func(ctx); err == nil {
			t.Fatal("ping against closed loopback port = nil error")
		}
	})
}

func TestValkeyClusterConfiguration(t *testing.T) {
	t.Setenv("CHEF_REDIS_CLUSTER_ADDR_MAP", "")
	t.Setenv("CHEF_REDIS_TLS_ENABLED", "false")
	t.Run("standalone and cluster conflict", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_ADDR", "127.0.0.1:1")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "127.0.0.1:7000,127.0.0.1:7001")
		if _, err := valkeyClient(); err == nil {
			t.Fatal("conflicting standalone and cluster env = nil error")
		}
	})
	t.Run("empty cluster list", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_ADDR", "")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", " , ")
		if _, err := valkeyClient(); err == nil {
			t.Fatal("empty CHEF_REDIS_CLUSTER_ADDRS = nil error")
		}
	})
	t.Run("whitespace standalone addr", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_ADDR", "  ")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "")
		if _, err := valkeyClient(); err == nil {
			t.Fatal("whitespace CHEF_REDIS_ADDR = nil error")
		}
	})
	t.Run("cluster client uses durability pin", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_ADDR", "")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "127.0.0.1:7000, 127.0.0.1:7001")
		client, err := valkeyClient()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = client.Close() }()
		if client.DurabilityPin() == nil {
			t.Fatal("cluster durability pin is nil")
		}
	})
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
