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

func (p *ClusterPin) refreshSlotMaster(ctx context.Context, key, staleAddr string) string {
	p.reloadState(ctx)
	if p != nil && p.reload != nil {
		return ""
	}
	addr := p.syncSlotMasterAddr(ctx, key)
	if addr != "" && addr != staleAddr {
		return addr
	}
	return ""
}

func (p *ClusterPin) syncSlotMasterAddr(ctx context.Context, key string) string {
	if p == nil || p.cluster == nil || key == "" {
		return ""
	}
	var (
		slots []redis.ClusterSlot
		err   error
	)
	if opts := p.cluster.Options(); opts.ClusterSlots != nil {
		slots, err = opts.ClusterSlots(ctx)
	} else {
		slots, err = p.cluster.ClusterSlots(ctx).Result()
	}
	if err != nil {
		return ""
	}
	return masterAddrForSlot(slots, int(Slot(key)))
}

func masterAddrForSlot(slots []redis.ClusterSlot, slot int) string {
	for _, s := range slots {
		if slot >= s.Start && slot <= s.End && len(s.Nodes) > 0 {
			return s.Nodes[0].Addr
		}
	}
	return ""
}

func (p *ClusterPin) maxRedirects() int {
	if p != nil && p.maxRedirectCap > 0 {
		return p.maxRedirectCap
	}
	if p != nil && p.cluster != nil {
		// go-redis normalizes MaxRedirects < 0 (disabled) to 0 and 0 (unset) to 3
		// in ClusterOptions.init(). A normalized 0 therefore means disabled.
		if n := p.cluster.Options().MaxRedirects; n > 0 {
			return n
		}
		return 0
	}
	return 0
}

func (p *ClusterPin) retryBackoff(attempt int) time.Duration {
	if p != nil && p.backoff != nil {
		return p.backoff(attempt)
	}
	if p == nil || p.cluster == nil {
		return 0
	}
	opts := p.cluster.Options()
	// go-redis normalizes MinRetryBackoff == -1 and MaxRetryBackoff == -1 to 0
	// in ClusterOptions.init(). Treat <= 0 as backoff disabled.
	if opts.MinRetryBackoff <= 0 || opts.MaxRetryBackoff <= 0 {
		return 0
	}
	minBackoff := opts.MinRetryBackoff
	maxBackoff := opts.MaxRetryBackoff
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
