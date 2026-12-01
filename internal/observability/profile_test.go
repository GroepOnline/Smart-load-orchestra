package observability

import (
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
)

func getProfile(t *testing.T, handler http.Handler, path string) *http.Response {
	t.Helper()
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	res := rec.Result()
	t.Cleanup(func() { _ = res.Body.Close() })
	return res
}

func TestProfilerServesIndexAndNamedProfiles(t *testing.T) {
	profiler, err := NewProfiler(ProfileConfig{})
	if err != nil {
		t.Fatal(err)
	}
	handler := profiler.Handler()

	res := getProfile(t, handler, "/debug/pprof/")
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusOK {
		t.Fatalf("index status = %d; want 200", res.StatusCode)
	}
	for _, want := range []string{"goroutine", "heap", "allocs", "block", "mutex", "threadcreate", "profile", "trace"} {
		if !strings.Contains(string(body), want) {
			t.Errorf("pprof index missing %q\n%s", want, body)
		}
	}

	for _, tc := range []struct {
		path string
		want string
	}{
		{"/debug/pprof/goroutine?debug=1", "goroutine profile"},
		{"/debug/pprof/heap?debug=1", "heap profile"},
		{"/debug/pprof/allocs?debug=1", "heap profile"},
	} {
		res := getProfile(t, handler, tc.path)
		body, err := io.ReadAll(res.Body)
		if err != nil {
			t.Fatal(err)
		}
		if res.StatusCode != http.StatusOK {
			t.Errorf("%s status = %d; want 200", tc.path, res.StatusCode)
		}
		if !strings.Contains(string(body), tc.want) {
			t.Errorf("%s missing %q\n%s", tc.path, tc.want, body)
		}
	}
}

func TestProfilerServesCmdlineAndSymbol(t *testing.T) {
	profiler, err := NewProfiler(ProfileConfig{})
	if err != nil {
		t.Fatal(err)
	}
	handler := profiler.Handler()

	res := getProfile(t, handler, "/debug/pprof/cmdline")
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusOK || len(body) == 0 {
		t.Errorf("cmdline = %d %q; want 200 with argv", res.StatusCode, body)
	}

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/debug/pprof/symbol", strings.NewReader("1")))
	if rec.Code != http.StatusOK {
		t.Errorf("symbol status = %d; want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "num_symbols") {
		t.Errorf("symbol body = %q; want num_symbols header", rec.Body.String())
	}
}

func TestProfilerRejectsUnsupportedMethods(t *testing.T) {
	profiler, err := NewProfiler(ProfileConfig{})
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	profiler.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/debug/pprof/", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("PUT /debug/pprof/ = %d; want 405", rec.Code)
	}
}

func TestNewProfilerAppliesRuntimeHooks(t *testing.T) {
	previousMutex := runtime.SetMutexProfileFraction(0)
	previousMemRate := runtime.MemProfileRate
	t.Cleanup(func() {
		runtime.SetMutexProfileFraction(previousMutex)
		runtime.MemProfileRate = previousMemRate
	})

	if _, err := NewProfiler(ProfileConfig{MutexFraction: 3, BlockRate: 7, MemProfileRate: 4096}); err != nil {
		t.Fatal(err)
	}
	if got := runtime.SetMutexProfileFraction(-1); got != 3 {
		t.Errorf("mutex fraction = %d; want 3", got)
	}
	if runtime.MemProfileRate != 4096 {
		t.Errorf("mem profile rate = %d; want 4096", runtime.MemProfileRate)
	}
}

func TestNewProfilerValidation(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  ProfileConfig
	}{
		{"negative mutex", ProfileConfig{MutexFraction: -1}},
		{"negative block", ProfileConfig{BlockRate: -1}},
		{"negative mem", ProfileConfig{MemProfileRate: -1}},
	} {
		if _, err := NewProfiler(tc.cfg); err == nil {
			t.Errorf("NewProfiler(%s) = nil error; want error", tc.name)
		}
	}
}
