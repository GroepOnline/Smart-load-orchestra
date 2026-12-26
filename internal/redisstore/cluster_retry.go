package redisstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
)

const (
	defaultClusterMaxRedirects = 3
	defaultClusterMinBackoff   = 10 * time.Millisecond
	defaultClusterMaxBackoff   = 250 * time.Millisecond
)

type runPhase uint8

const (
	phasePreExec runPhase = iota
	phaseWaitAOF
)

func parseRedirectError(err error) (moved bool, ask bool, addr string) {
	if err == nil {
		return false, false, ""
	}
	msg := redisErrorMessage(err)
	if strings.HasPrefix(msg, "MOVED ") {
		parts := strings.Fields(msg)
		if len(parts) >= 3 {
			return true, false, parts[2]
		}
	}
	if strings.HasPrefix(msg, "ASK ") {
		parts := strings.Fields(msg)
		if len(parts) >= 3 {
			return false, true, parts[2]
		}
	}
	return false, false, ""
}

func redisErrorMessage(err error) string {
	var rErr redis.Error
	if errors.As(err, &rErr) {
		return strings.TrimPrefix(rErr.Error(), "ERR ")
	}
	return strings.TrimPrefix(err.Error(), "ERR ")
}

func isDialError(err error) bool {
	if err == nil {
		return false
	}
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "dial"
}

func isRetryableClusterError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if errors.Is(err, redis.ErrClosed) || isDialError(err) {
		return true
	}
	return isClusterStateProtocolError(err)
}

func isClusterStateProtocolError(err error) bool {
	for _, prefix := range []string{"READONLY", "TRYAGAIN", "CLUSTERDOWN", "LOADING"} {
		if redis.HasErrorPrefix(err, prefix) {
			return true
		}
	}
	return false
}

// isClusterReloadError reports whether an error indicates a stale topology or
// broken node connection where triggering ReloadState helps subsequent calls.
func isClusterReloadError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if errors.Is(err, redis.ErrClosed) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	moved, _, _ := parseRedirectError(err)
	return moved || isClusterStateProtocolError(err)
}

func (p *ClusterPin) canReload() bool {
	return p != nil && (p.reload != nil || p.cluster != nil)
}

func (p *ClusterPin) reloadState(ctx context.Context) {
	if p == nil {
		return
	}
	if p.reload != nil {
		p.reload(ctx)
		return
	}
	if p.cluster != nil {
		p.cluster.ReloadState(ctx)
	}
}

func (p *ClusterPin) maxRedirects() int {
	if p != nil && p.maxRedirectCap > 0 {
		return p.maxRedirectCap
	}
	if p != nil && p.cluster != nil {
		if n := p.cluster.Options().MaxRedirects; n > 0 {
			return n
		}
	}
	return defaultClusterMaxRedirects
}

func (p *ClusterPin) retryBackoff(attempt int) time.Duration {
	if p != nil && p.backoff != nil {
		return p.backoff(attempt)
	}
	minBackoff := defaultClusterMinBackoff
	maxBackoff := defaultClusterMaxBackoff
	if p != nil && p.cluster != nil {
		opts := p.cluster.Options()
		if opts.MinRetryBackoff > 0 {
			minBackoff = opts.MinRetryBackoff
		}
		if opts.MaxRetryBackoff > 0 {
			maxBackoff = opts.MaxRetryBackoff
		}
	}
	if maxBackoff < minBackoff {
		maxBackoff = minBackoff
	}
	d := minBackoff
	for i := 0; i < attempt && d < maxBackoff; i++ {
		if d > maxBackoff/2 {
			return maxBackoff
		}
		d *= 2
	}
	return d
}

func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (p *ClusterPin) clientForAddr(base *redis.Client, addr string) (*redis.Client, func() error, error) {
	if addr == "" {
		return nil, nil, fmt.Errorf("%w: empty redirect target address", ErrPinConfig)
	}
	if p != nil && p.dialAddr != nil {
		return p.dialAddr(addr)
	}
	opts := p.nodeOptions(base, addr)
	var client *redis.Client
	if p != nil && p.cluster != nil && p.cluster.Options().NewClient != nil {
		client = p.cluster.Options().NewClient(opts)
	} else {
		client = redis.NewClient(opts)
	}
	return client, client.Close, nil
}

func (p *ClusterPin) nodeOptions(base *redis.Client, addr string) *redis.Options {
	if base != nil {
		cloned := *base.Options()
		if cloned.MaintNotificationsConfig != nil {
			cfg := *cloned.MaintNotificationsConfig
			cloned.MaintNotificationsConfig = &cfg
		}
		cloned.Addr = addr
		cloned.PoolSize = 1
		cloned.MinIdleConns = 0
		cloned.MaxRetries = -1
		return &cloned
	}
	opts := &redis.Options{
		Addr:       addr,
		PoolSize:   1,
		MaxRetries: -1,
	}
	if p == nil || p.cluster == nil {
		return opts
	}
	cOpts := p.cluster.Options()
	opts.Dialer = cOpts.Dialer
	opts.OnConnect = cOpts.OnConnect
	opts.Protocol = cOpts.Protocol
	opts.Username = cOpts.Username
	opts.Password = cOpts.Password
	opts.AuthEmptyPassword = cOpts.AuthEmptyPassword
	opts.CredentialsProvider = cOpts.CredentialsProvider
	opts.CredentialsProviderContext = cOpts.CredentialsProviderContext
	opts.DisableIdentity = cOpts.DisableIdentity
	opts.ClientName = cOpts.ClientName
	opts.DialTimeout = cOpts.DialTimeout
	opts.ReadTimeout = cOpts.ReadTimeout
	opts.WriteTimeout = cOpts.WriteTimeout
	opts.PoolTimeout = cOpts.PoolTimeout
	opts.ContextTimeoutEnabled = cOpts.ContextTimeoutEnabled
	opts.TLSConfig = cOpts.TLSConfig
	if cOpts.MaintNotificationsConfig != nil {
		cfg := *cOpts.MaintNotificationsConfig
		opts.MaintNotificationsConfig = &cfg
	} else {
		opts.MaintNotificationsConfig = &maintnotifications.Config{Mode: maintnotifications.ModeDisabled}
	}
	return opts
}

func scanKeysOnClient(ctx context.Context, c redis.Cmdable, pattern string, count int64) ([]string, error) {
	keys := []string{}
	seen := map[string]struct{}{}
	var cursor uint64
	for {
		batch, next, err := c.Scan(ctx, cursor, pattern, count).Result()
		if err != nil {
			return nil, err
		}
		for _, key := range batch {
			if _, duplicate := seen[key]; duplicate {
				continue
			}
			seen[key] = struct{}{}
			keys = append(keys, key)
		}
		cursor = next
		if cursor == 0 {
			return keys, nil
		}
	}
}
