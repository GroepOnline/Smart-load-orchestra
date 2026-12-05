package main

import (
	"context"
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
	t.Run("missing cluster addrs", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_CLUSTER_ENABLED", "true")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "")
		if _, _, err := valkeyReadiness(); err == nil {
			t.Fatal("missing CHEF_REDIS_CLUSTER_ADDRS = nil error")
		}
	})
	t.Run("invalid address map", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_CLUSTER_ENABLED", "true")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "10.0.0.1:6379")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDR_MAP", "not-a-mapping")
		if _, _, err := valkeyReadiness(); err == nil {
			t.Fatal("invalid CHEF_REDIS_CLUSTER_ADDR_MAP = nil error")
		}
	})
	t.Run("valid cluster config", func(t *testing.T) {
		t.Setenv("CHEF_REDIS_CLUSTER_ENABLED", "true")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "10.0.0.1:6379, 10.0.0.2:6379")
		t.Setenv("CHEF_REDIS_CLUSTER_ADDR_MAP", "10.0.0.1:6379=127.0.0.1:16379")
		t.Setenv("CHEF_REDIS_READINESS_TIMEOUT_MS", "1000")
		_, closer, err := valkeyReadiness()
		if err != nil {
			t.Fatal(err)
		}
		if closer == nil {
			t.Fatal("valid cluster config returned nil closer")
		}
		_ = closer.Close()
	})
}
