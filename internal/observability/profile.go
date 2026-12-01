package observability

import (
	"fmt"
	"net/http"
	"net/http/pprof"
	"runtime"
)

// ProfileConfig configures the Go runtime sampling hooks behind the pprof
// admin surface. Every field is Class-C input supplied by cmd/chef-server; a
// zero value leaves the runtime default untouched, so enabling the listener
// alone adds no sampling cost beyond the standard heap profiler.
type ProfileConfig struct {
	// MutexFraction records mutex contention on 1/N events (1 = every event).
	MutexFraction int
	// BlockRate records a goroutine block event every N events.
	BlockRate int
	// MemProfileRate samples one heap allocation per N bytes (1 = every
	// allocation). Small rates are expensive; use with care in production.
	MemProfileRate int
}

// Profiler serves the standard net/http/pprof handlers on a dedicated admin
// listener. It deliberately exposes no handler on the public API mux: CPU,
// heap and goroutine profiles reveal process internals, so operators must
// opt in and bind the listener to a loopback or private network address.
type Profiler struct {
	handler http.Handler
}

// NewProfiler validates the sampling configuration, applies the non-zero
// runtime hooks and returns a handler for the complete /debug/pprof surface.
// Negative values are rejected because the runtime treats them as
// "disable/unspecified", which would silently mask a configuration mistake.
func NewProfiler(cfg ProfileConfig) (*Profiler, error) {
	if cfg.MutexFraction < 0 {
		return nil, fmt.Errorf("observability: mutex fraction must be >= 0, got %d", cfg.MutexFraction)
	}
	if cfg.BlockRate < 0 {
		return nil, fmt.Errorf("observability: block rate must be >= 0, got %d", cfg.BlockRate)
	}
	if cfg.MemProfileRate < 0 {
		return nil, fmt.Errorf("observability: memory profile rate must be >= 0, got %d", cfg.MemProfileRate)
	}
	if cfg.MutexFraction > 0 {
		runtime.SetMutexProfileFraction(cfg.MutexFraction)
	}
	if cfg.BlockRate > 0 {
		runtime.SetBlockProfileRate(cfg.BlockRate)
	}
	if cfg.MemProfileRate > 0 {
		runtime.MemProfileRate = cfg.MemProfileRate
	}
	return &Profiler{handler: profileMux()}, nil
}

// profileMux routes the pprof endpoints explicitly so the package never
// mutates http.DefaultServeMux (which would also expose profiles on the main
// API listener). The subtree pattern lets pprof.Index resolve named profiles
// such as /debug/pprof/heap and /debug/pprof/goroutine.
func profileMux() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /debug/pprof/", pprof.Index)
	mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("POST /debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	return mux
}

// Handler returns the pprof admin handler. Mount it only on a dedicated
// listener, never on the public /v1 API mux.
func (p *Profiler) Handler() http.Handler {
	return p.handler
}
