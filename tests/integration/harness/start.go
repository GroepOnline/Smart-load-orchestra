//go:build integration

package harness

import (
	"context"
	"errors"
	"strings"

	"github.com/testcontainers/testcontainers-go"
)

// RunValkeyContainer keeps Docker's ephemeral port assignment. RootlessKit
// publishes the port in a separate namespace and can find it already occupied
// there. Only retry this startup error, never a readiness or test failure.
func RunValkeyContainer(ctx context.Context, opts ...testcontainers.ContainerCustomizer) (*testcontainers.DockerContainer, error) {
	return startWithPortRetry(ctx, func() (*testcontainers.DockerContainer, error) {
		return testcontainers.Run(ctx, ValkeyTestImage, opts...)
	}, func(c *testcontainers.DockerContainer) error {
		return testcontainers.TerminateContainer(c)
	})
}

func startWithPortRetry(ctx context.Context, start func() (*testcontainers.DockerContainer, error), cleanup func(*testcontainers.DockerContainer) error) (*testcontainers.DockerContainer, error) {
	const attempts = 3
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		c, err := start()
		if err == nil {
			return c, nil
		}
		if c != nil {
			if cleanupErr := cleanup(c); cleanupErr != nil {
				return nil, errors.Join(err, cleanupErr)
			}
		}
		msg := err.Error()
		if attempt == attempts || !strings.Contains(msg, "RootlessKit PortManager.AddPort()") || !strings.Contains(msg, "bind: address already in use") {
			return nil, err
		}
	}
}
