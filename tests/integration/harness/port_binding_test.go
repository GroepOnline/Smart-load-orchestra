package harness

import (
	"context"
	"errors"
	"net/netip"
	"strings"
	"testing"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
)

type fakeValkeyContainer struct {
	mappedPort     network.Port
	mappedErr      error
	requestedPorts []string
	terminated     bool
	terminateErr   error
}

func (f *fakeValkeyContainer) MappedPort(_ context.Context, port string) (network.Port, error) {
	f.requestedPorts = append(f.requestedPorts, port)
	return f.mappedPort, f.mappedErr
}

func (f *fakeValkeyContainer) Terminate(_ context.Context, _ ...testcontainers.TerminateOption) error {
	f.terminated = true
	return f.terminateErr
}

func TestApplyValkeyLoopbackPortBindingUsesAtomicEphemeralPort(t *testing.T) {
	t.Parallel()

	// Nil config must be handled without panicking.
	applyValkeyLoopbackPortBinding(nil)

	cfg := &container.HostConfig{}
	applyValkeyLoopbackPortBinding(cfg)

	key := network.MustParsePort(valkeyContainerPort)
	bindings, ok := cfg.PortBindings[key]
	if !ok {
		t.Fatalf("missing port binding for %s", valkeyContainerPort)
	}
	if len(bindings) != 1 {
		t.Fatalf("expected 1 binding for %s, got %d", valkeyContainerPort, len(bindings))
	}
	if bindings[0].HostIP != netip.MustParseAddr("127.0.0.1") {
		t.Fatalf("expected loopback HostIP 127.0.0.1, got %v", bindings[0].HostIP)
	}
	if bindings[0].HostPort != "" {
		t.Fatalf("expected empty HostPort for atomic Docker ephemeral assignment, got %q", bindings[0].HostPort)
	}
}

func TestDiscoverValkeyEndpoint(t *testing.T) {
	t.Parallel()

	t.Run("valid assigned port", func(t *testing.T) {
		t.Parallel()
		fake := &fakeValkeyContainer{
			mappedPort: network.MustParsePort("49152/tcp"),
		}
		endpoint, err := discoverValkeyEndpoint(t.Context(), fake, valkeyContainerPort)
		if err != nil {
			t.Fatalf("discoverValkeyEndpoint returned error: %v", err)
		}
		if endpoint != "127.0.0.1:49152" {
			t.Fatalf("expected 127.0.0.1:49152, got %q", endpoint)
		}
		if len(fake.requestedPorts) != 1 || fake.requestedPorts[0] != valkeyContainerPort {
			t.Fatalf("unexpected requested ports: %v", fake.requestedPorts)
		}
	})

	t.Run("nil inspector", func(t *testing.T) {
		t.Parallel()
		_, err := discoverValkeyEndpoint(t.Context(), nil, valkeyContainerPort)
		if err == nil || !strings.Contains(err.Error(), "nil container inspector") {
			t.Fatalf("expected nil inspector error, got %v", err)
		}
	})

	t.Run("mapped port lookup error", func(t *testing.T) {
		t.Parallel()
		errInspect := errors.New("docker inspect failed")
		fake := &fakeValkeyContainer{mappedErr: errInspect}
		_, err := discoverValkeyEndpoint(t.Context(), fake, valkeyContainerPort)
		if !errors.Is(err, errInspect) {
			t.Fatalf("expected wrapped inspect error, got %v", err)
		}
	})

	t.Run("invalid or zero port rejected", func(t *testing.T) {
		t.Parallel()
		zeroPort, _ := network.PortFrom(0, network.TCP)
		for _, tc := range []struct {
			name string
			port network.Port
		}{
			{name: "unset port", port: network.Port{}},
			{name: "zero port", port: zeroPort},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				fake := &fakeValkeyContainer{mappedPort: tc.port}
				_, err := discoverValkeyEndpoint(t.Context(), fake, valkeyContainerPort)
				if err == nil || !strings.Contains(err.Error(), "invalid assigned port") {
					t.Fatalf("expected invalid assigned port error, got %v", err)
				}
			})
		}
	})
}

func TestResolveValkeyEndpointOrTerminate(t *testing.T) {
	t.Parallel()

	t.Run("success does not terminate container", func(t *testing.T) {
		t.Parallel()
		fake := &fakeValkeyContainer{
			mappedPort: network.MustParsePort("55001/tcp"),
		}
		endpoint, err := resolveValkeyEndpointOrTerminate(t.Context(), fake, valkeyContainerPort)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if endpoint != "127.0.0.1:55001" {
			t.Fatalf("expected 127.0.0.1:55001, got %q", endpoint)
		}
		if fake.terminated {
			t.Fatal("container must not be terminated on successful port discovery")
		}
	})

	t.Run("failure terminates container to avoid leaks", func(t *testing.T) {
		t.Parallel()
		errMappedPort := errors.New("port not mapped")
		fake := &fakeValkeyContainer{mappedErr: errMappedPort}
		_, err := resolveValkeyEndpointOrTerminate(t.Context(), fake, valkeyContainerPort)
		if !errors.Is(err, errMappedPort) {
			t.Fatalf("expected wrapped mapped port error, got %v", err)
		}
		if !fake.terminated {
			t.Fatal("container must be terminated when port discovery fails")
		}
	})

	t.Run("failure joins discovery and terminate errors when terminate also fails", func(t *testing.T) {
		t.Parallel()
		errMappedPort := errors.New("port not mapped")
		errTerminate := errors.New("docker rm failed")
		fake := &fakeValkeyContainer{
			mappedErr:    errMappedPort,
			terminateErr: errTerminate,
		}
		_, err := resolveValkeyEndpointOrTerminate(t.Context(), fake, valkeyContainerPort)
		if !errors.Is(err, errMappedPort) {
			t.Fatalf("expected wrapped mapped port error, got %v", err)
		}
		if !errors.Is(err, errTerminate) {
			t.Fatalf("expected wrapped terminate error, got %v", err)
		}
		if !fake.terminated {
			t.Fatal("container must be terminated when port discovery fails")
		}
	})
}
