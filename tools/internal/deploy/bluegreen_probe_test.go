package deploy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDefaultHTTPProberDisablesRedirects(t *testing.T) {
	t.Parallel()
	loginSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(loginSrv.Close)

	redirectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, loginSrv.URL+"/login", http.StatusFound)
	}))
	t.Cleanup(redirectSrv.Close)

	for _, tc := range []struct {
		name   string
		prober DefaultHTTPProber
	}{
		{"nil client", DefaultHTTPProber{}},
		{"custom client without CheckRedirect", DefaultHTTPProber{Client: &http.Client{Timeout: time.Second}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			code, err := tc.prober.Get(context.Background(), redirectSrv.URL)
			if err != nil {
				t.Fatalf("Get returned error: %v", err)
			}
			if code != http.StatusFound {
				t.Fatalf("Get followed redirect: got status %d, want %d", code, http.StatusFound)
			}
		})
	}
}

func TestStagingDefaultPostCutoverTargetsLiveListenerForBothColors(t *testing.T) {
	t.Parallel()
	m := sampleManifest()
	for _, tc := range []struct {
		name        string
		activeColor string
		probeHost   string
		wantLiveURL string
	}{
		{"blue to green default host", ColorBlue, "", "http://127.0.0.1:18799/readyz"},
		{"green to blue default host", ColorGreen, "", "http://127.0.0.1:18799/readyz"},
		{"blue to green custom host", ColorBlue, "http://10.20.30.40", "http://10.20.30.40:18799/readyz"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runner := &fakeCommandRunner{activeColor: tc.activeColor}
			prober := &fakeHTTPProber{defaultBody: readyzBodyFor(OppositeColor(tc.activeColor), m)}
			reportPath := filepath.Join(t.TempDir(), "staging.json")
			d := &BlueGreenDeployer{
				Runner:   runner,
				Prober:   prober,
				Verifier: okAttestationVerifier,
				Sleep:    func(time.Duration) {},
			}
			report, err := d.Rollout(context.Background(), RolloutConfig{
				RepoRoot:           repoRootForTest(t),
				Environment:        EnvStaging,
				SSHTarget:          "ubuntu@staging-host",
				ProbeHost:          tc.probeHost,
				ProxyReloadCommand: testProxyReloadCmd,
				Manifest:           m,
				ACLOptions:         sampleACLOptions(),
				OutputReportPath:   reportPath,
				ProbeAttempts:      1,
				ProbeInterval:      time.Millisecond,
			})
			if err != nil {
				t.Fatalf("Rollout failed: %v", err)
			}
			if len(report.PostCutoverProbes) != 1 || report.PostCutoverProbes[0].URL != tc.wantLiveURL {
				t.Fatalf("post-cutover probes=%+v, want single probe to %q", report.PostCutoverProbes, tc.wantLiveURL)
			}
			if err := VerifyStagingReportForPromotion(reportPath, m); err != nil {
				t.Fatalf("VerifyStagingReportForPromotion failed: %v", err)
			}
		})
	}
}

func TestRolloutRejectsInvalidLiveProbeURLBeforeSSH(t *testing.T) {
	t.Parallel()
	m := sampleManifest()
	tmp := t.TempDir()
	stagingPath := filepath.Join(tmp, "staging.json")
	if _, err := (&BlueGreenDeployer{
		Runner:   &fakeCommandRunner{activeColor: ColorBlue},
		Prober:   &fakeHTTPProber{},
		Verifier: okAttestationVerifier,
		Sleep:    func(time.Duration) {},
	}).Rollout(context.Background(), RolloutConfig{
		RepoRoot:           repoRootForTest(t),
		Environment:        EnvStaging,
		SSHTarget:          "ubuntu@staging-host",
		ProxyReloadCommand: testProxyReloadCmd,
		Manifest:           m,
		ACLOptions:         sampleACLOptions(),
		OutputReportPath:   stagingPath,
		ProbeAttempts:      1,
		ProbeInterval:      time.Millisecond,
	}); err != nil {
		t.Fatalf("seed staging report: %v", err)
	}

	cases := []struct {
		name         string
		env          string
		probeHost    string
		liveProbeURL string
		wantErr      string
	}{
		{"prod blue server port", EnvProduction, "", "http://127.0.0.1:18810/readyz", "color port"},
		{"prod green server port", EnvProduction, "", "http://127.0.0.1:18811/readyz", "color port"},
		{"prod relay port", EnvProduction, "", "http://127.0.0.1:18910/readyz", "color port"},
		{"prod bridge port", EnvProduction, "", "http://127.0.0.1:19011/readyz", "color port"},
		{"prod unrelated host", EnvProduction, "", "https://unrelated.example.com/readyz", "canonical HTTPS authority"},
		{"prod staging audience", EnvProduction, "", "https://orchestra-staging.chefgroep.online/readyz", "canonical HTTPS authority"},
		{"prod http audience", EnvProduction, "", "http://orchestra.chefgroep.online/readyz", "canonical HTTPS authority"},
		{"prod wrong path", EnvProduction, "", "https://orchestra.chefgroep.online/login", "exact /readyz path"},
		{"prod query string", EnvProduction, "", "https://orchestra.chefgroep.online/readyz?a=1", "query or fragment"},
		{"prod different host live port", EnvProduction, "http://127.0.0.1", "http://10.0.0.9:18809/readyz", "canonical HTTPS authority"},
		{"prod same host live port", EnvProduction, "http://127.0.0.1", "http://127.0.0.1:18809/readyz", "canonical HTTPS authority"},
		{"staging blue color port", EnvStaging, "", "http://127.0.0.1:18800/readyz", "color port"},
		{"staging green color port", EnvStaging, "", "http://127.0.0.1:18801/readyz", "color port"},
		{"staging prod audience", EnvStaging, "", "https://orchestra.chefgroep.online/readyz", "canonical HTTPS authority"},
		{"staging unrelated host", EnvStaging, "", "https://evil.example.com/readyz", "canonical HTTPS authority"},
		{"invalid probe host with port", EnvStaging, "http://127.0.0.1:9999", "", "without userinfo or port"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runner := &fakeCommandRunner{activeColor: ColorBlue}
			prober := &fakeHTTPProber{}
			d := &BlueGreenDeployer{
				Runner:   runner,
				Prober:   prober,
				Verifier: okAttestationVerifier,
				Sleep:    func(time.Duration) {},
			}
			cfg := RolloutConfig{
				RepoRoot:           repoRootForTest(t),
				Environment:        tc.env,
				SSHTarget:          "ubuntu@target-host",
				ProbeHost:          tc.probeHost,
				LiveProbeURL:       tc.liveProbeURL,
				ProxyReloadCommand: testProxyReloadCmd,
				Manifest:           m,
				ACLOptions:         sampleACLOptions(),
				ProbeAttempts:      1,
				ProbeInterval:      time.Millisecond,
			}
			if tc.env == EnvProduction {
				cfg.DispatchMode = DispatchLive
				cfg.RedisAddr = "valkey.prod.internal:6379"
				cfg.StagingReportPath = stagingPath
			}
			_, err := d.Rollout(context.Background(), cfg)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Rollout error=%v, want containing %q", err, tc.wantErr)
			}
			if len(runner.calls) != 0 || len(prober.called) != 0 {
				t.Fatalf("rejected LiveProbeURL must execute zero SSH/probe calls; calls=%v probes=%v", runner.calls, prober.called)
			}
		})
	}
}

func TestParseAndVerifyReadyzIdentity(t *testing.T) {
	t.Parallel()
	const (
		wantColor   = ColorGreen
		wantVersion = "0.40.0-m4"
		wantSHA     = "2222222222222222222222222222222222222222"
	)

	cases := []struct {
		name    string
		body    string
		wantErr string
	}{
		{
			name: "valid identity",
			body: `{"status":"ok","color":"green","version":"0.40.0-m4","target_sha":"` + wantSHA + `"}`,
		},
		{
			name:    "missing status rejected",
			body:    `{"color":"green","version":"0.40.0-m4","target_sha":"` + wantSHA + `"}`,
			wantErr: "non-ok status",
		},
		{
			name:    "non-ok status rejected",
			body:    `{"status":"degraded","color":"green","version":"0.40.0-m4","target_sha":"` + wantSHA + `"}`,
			wantErr: "non-ok status",
		},
		{
			name:    "missing version rejected",
			body:    `{"status":"ok","color":"green","target_sha":"` + wantSHA + `"}`,
			wantErr: "version",
		},
		{
			name:    "mismatched version rejected",
			body:    `{"status":"ok","color":"green","version":"0.39.0","target_sha":"` + wantSHA + `"}`,
			wantErr: "version",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := parseAndVerifyReadyzIdentity([]byte(tc.body), wantColor, wantVersion, wantSHA)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err=%v, want containing %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if got.Color != wantColor || got.Version != wantVersion || got.TargetSHA != wantSHA {
				t.Fatalf("unexpected payload: %+v", got)
			}
		})
	}
}
