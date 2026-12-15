package harness

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
)

const valkeyContainerPort = "6379/tcp"

type mappedPortInspector interface {
	MappedPort(ctx context.Context, port string) (network.Port, error)
}

type valkeyContainerHandle interface {
	mappedPortInspector
	Terminate(ctx context.Context, opts ...testcontainers.TerminateOption) error
}

// applyValkeyLoopbackPortBinding configures Docker to atomically assign an
// ephemeral host port on 127.0.0.1 for Valkey, eliminating the TOCTOU window
// of probing and closing 127.0.0.1:0 before container creation.
func applyValkeyLoopbackPortBinding(cfg *container.HostConfig) {
	if cfg == nil {
		return
	}
	cfg.PortBindings = network.PortMap{
		network.MustParsePort(valkeyContainerPort): {
			{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: ""},
		},
	}
}

// discoverValkeyEndpoint inspects the container's Docker-assigned host port
// for containerPort and returns the loopback "127.0.0.1:<port>" endpoint.
func discoverValkeyEndpoint(ctx context.Context, inspector mappedPortInspector, containerPort string) (string, error) {
	if inspector == nil {
		return "", errors.New("discover valkey endpoint: nil container inspector")
	}
	mapped, err := inspector.MappedPort(ctx, containerPort)
	if err != nil {
		return "", fmt.Errorf("discover valkey mapped port %q: %w", containerPort, err)
	}
	if !mapped.IsValid() || mapped.Num() == 0 {
		return "", fmt.Errorf("discover valkey mapped port %q: invalid assigned port %q", containerPort, mapped.String())
	}
	return net.JoinHostPort("127.0.0.1", mapped.Port()), nil
}

// resolveValkeyEndpointOrTerminate resolves the container's assigned loopback
// endpoint and terminates the container if port discovery fails so callers do
// not leak a running container.
func resolveValkeyEndpointOrTerminate(ctx context.Context, c valkeyContainerHandle, containerPort string) (string, error) {
	endpoint, err := discoverValkeyEndpoint(ctx, c, containerPort)
	if err != nil {
		if c != nil {
			termCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			errTerminate := c.Terminate(termCtx, testcontainers.StopTimeout(0))
			cancel()
			if errTerminate != nil {
				return "", errors.Join(err, fmt.Errorf("terminate valkey container after discovery failure: %w", errTerminate))
			}
		}
		return "", err
	}
	return endpoint, nil
}
