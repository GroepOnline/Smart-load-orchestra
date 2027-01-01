package authgo

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func generateTestDPoPKey(t *testing.T) (*ecdsa.PrivateKey, string) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	jkt, err := JWKThumbprint(&priv.PublicKey)
	if err != nil {
		t.Fatalf("JWKThumbprint: %v", err)
	}
	return priv, jkt
}

func TestNewDPoPVerifierTrustedProxyCIDRValidation(t *testing.T) {
	for _, bad := range [][]string{
		{""},
		{"not-a-cidr"},
		{"10.0.0.1/33"},
		{"fe80::1%eth0/64"},
		{"fe80::1%eth0"},
	} {
		if _, err := NewDPoPVerifier(DPoPVerifierConfig{
			TrustProxyHeaders: true,
			TrustedProxyCIDRs: bad,
		}); err == nil {
			t.Fatalf("NewDPoPVerifier(%v) expected error, got nil", bad)
		}
	}

	v, err := NewDPoPVerifier(DPoPVerifierConfig{
		TrustProxyHeaders: true,
	})
	if err != nil {
		t.Fatalf("NewDPoPVerifier default loopback: %v", err)
	}
	if len(v.trustedProxies) != 2 {
		t.Fatalf("expected 2 default loopback prefixes, got %d", len(v.trustedProxies))
	}
}

func TestResolveRequestSchemeAndHostProxyTrustAndRightmostToken(t *testing.T) {
	v, err := NewDPoPVerifier(DPoPVerifierConfig{
		TrustProxyHeaders: true,
		TrustedProxyCIDRs: []string{"127.0.0.1/32", "::1/128", "10.20.0.0/16"},
	})
	if err != nil {
		t.Fatalf("NewDPoPVerifier: %v", err)
	}

	cases := []struct {
		name       string
		remoteAddr string
		targetURL  string
		tlsOn      bool
		protoHdrs  []string
		hostHdrs   []string
		wantScheme string
		wantHost   string
	}{
		{
			name:       "untrusted peer ignores spoofed forwarded headers",
			remoteAddr: "198.51.100.25:43210",
			targetURL:  "http://spoor.lan:49090/api/v1/devices",
			protoHdrs:  []string{"https"},
			hostHdrs:   []string{"evil.example"},
			wantScheme: "http",
			wantHost:   "spoor.lan:49090",
		},
		{
			name:       "untrusted peer over TLS preserves https and r.Host",
			remoteAddr: "203.0.113.10:44321",
			targetURL:  "https://spoor.lan/api/v1/devices",
			tlsOn:      true,
			protoHdrs:  []string{"http"},
			hostHdrs:   []string{"evil.example"},
			wantScheme: "https",
			wantHost:   "spoor.lan",
		},
		{
			name:       "trusted multi-hop proxy selects rightmost non-empty tokens across header lines",
			remoteAddr: "10.20.1.5:51234",
			targetURL:  "http://127.0.0.1:49090/mcp",
			protoHdrs:  []string{"http, ftp", "http, https , "},
			hostHdrs:   []string{"spoofed.example, hop1.example", "hop2.example, spoor.chefgroep.online:443 , "},
			wantScheme: "https",
			wantHost:   "spoor.chefgroep.online",
		},
		{
			name:       "trusted proxy falls back on malformed rightmost host and unsupported proto",
			remoteAddr: "127.0.0.1:54321",
			targetURL:  "http://spoor.local:49090/api/v1/devices",
			protoHdrs:  []string{"https, javascript"},
			hostHdrs:   []string{"valid.example, evil.example/path"},
			wantScheme: "http",
			wantHost:   "spoor.local:49090",
		},
		{
			name:       "trusted proxy rejects userinfo in rightmost host and falls back",
			remoteAddr: "[::ffff:127.0.0.1]:54321",
			targetURL:  "http://spoor.local:49090/api/v1/devices",
			protoHdrs:  []string{"https"},
			hostHdrs:   []string{"user@evil.example"},
			wantScheme: "https",
			wantHost:   "spoor.local:49090",
		},
		{
			name:       "trusted zoned IPv6 loopback matches ::1/128",
			remoteAddr: "[::1%lo0]:54321",
			targetURL:  "http://127.0.0.1:49090/api/v1/devices",
			protoHdrs:  []string{"https"},
			hostHdrs:   []string{"spoor.chefgroep.online"},
			wantScheme: "https",
			wantHost:   "spoor.chefgroep.online",
		},
		{
			name:       "direct TLS keeps https even with trusted proxy X-Forwarded-Proto http",
			remoteAddr: "127.0.0.1:54321",
			targetURL:  "https://127.0.0.1:49090/api/v1/devices",
			tlsOn:      true,
			protoHdrs:  []string{"http"},
			hostHdrs:   []string{"spoor.chefgroep.online:443"},
			wantScheme: "https",
			wantHost:   "spoor.chefgroep.online",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.targetURL, nil)
			req.RemoteAddr = tc.remoteAddr
			if tc.tlsOn {
				req.TLS = &tls.ConnectionState{}
			}
			for _, p := range tc.protoHdrs {
				req.Header.Add("X-Forwarded-Proto", p)
			}
			for _, h := range tc.hostHdrs {
				req.Header.Add("X-Forwarded-Host", h)
			}
			gotScheme, gotHost := resolveRequestSchemeAndHost(req, v.cfg.TrustProxyHeaders, v.trustedProxies)
			if gotScheme != tc.wantScheme || gotHost != tc.wantHost {
				t.Fatalf("resolveRequestSchemeAndHost() = (%q, %q), want (%q, %q)",
					gotScheme, gotHost, tc.wantScheme, tc.wantHost)
			}
		})
	}
}

func TestVerifyProofUntrustedSpoofRejectedAndTrustedRightmostAccepted(t *testing.T) {
	priv, jkt := generateTestDPoPKey(t)
	now := time.Unix(1750000000, 0)
	const accessToken = "dpop-access-token"

	verifier, err := NewDPoPVerifier(DPoPVerifierConfig{
		ClockSkew:         60 * time.Second,
		ReplayStore:       NewMemoryReplayStore(100, func() time.Time { return now }),
		TrustProxyHeaders: true,
		TrustedProxyCIDRs: []string{"10.20.0.0/16"},
		Now:               func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewDPoPVerifier: %v", err)
	}

	// Proof minted for the external proxied origin.
	proofForPublic, err := CreateProof(priv, http.MethodGet, "https://spoor.chefgroep.online/api/v1/devices", accessToken, "", now)
	if err != nil {
		t.Fatalf("CreateProof: %v", err)
	}

	// Untrusted client trying to spoof X-Forwarded-Proto/Host must fail.
	spoofReq := httptest.NewRequest(http.MethodGet, "http://192.168.1.5:49090/api/v1/devices", nil)
	spoofReq.RemoteAddr = "198.51.100.77:54321"
	spoofReq.Header.Set("X-Forwarded-Proto", "https")
	spoofReq.Header.Set("X-Forwarded-Host", "spoor.chefgroep.online")
	if err := verifier.VerifyProof(spoofReq, proofForPublic, accessToken, jkt); !errors.Is(err, ErrInvalidDPoPProof) {
		t.Fatalf("untrusted spoofed request: got err=%v, want ErrInvalidDPoPProof", err)
	}

	// Trusted multi-hop proxy with rightmost forwarded values must succeed.
	proxiedReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:49090/api/v1/devices", nil)
	proxiedReq.RemoteAddr = "10.20.0.9:54321"
	proxiedReq.Header.Add("X-Forwarded-Proto", "http")
	proxiedReq.Header.Add("X-Forwarded-Proto", "https")
	proxiedReq.Header.Add("X-Forwarded-Host", "attacker.example, spoor.chefgroep.online")
	if err := verifier.VerifyProof(proxiedReq, proofForPublic, accessToken, jkt); err != nil {
		t.Fatalf("trusted proxied request: unexpected err=%v", err)
	}
}

func TestVerifyProofPublicBaseURLOverrideUnchanged(t *testing.T) {
	priv, jkt := generateTestDPoPKey(t)
	now := time.Unix(1750000000, 0)
	const accessToken = "dpop-access-token"

	verifier, err := NewDPoPVerifier(DPoPVerifierConfig{
		ClockSkew:         60 * time.Second,
		ReplayStore:       NewMemoryReplayStore(100, func() time.Time { return now }),
		PublicBaseURL:     "https://public.chefgroep.online",
		TrustProxyHeaders: true,
		TrustedProxyCIDRs: []string{"127.0.0.1/32"},
		Now:               func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewDPoPVerifier: %v", err)
	}

	proof, err := CreateProof(priv, http.MethodGet, "https://public.chefgroep.online/api/v1/devices", accessToken, "", now)
	if err != nil {
		t.Fatalf("CreateProof: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet, "http://internal:49090/api/v1/devices", nil)
	req.RemoteAddr = "198.51.100.77:54321"
	if err := verifier.VerifyProof(req, proof, accessToken, jkt); err != nil {
		t.Fatalf("PublicBaseURL override failed: %v", err)
	}
}

func TestVerifyProofFutureIatReplayRejectedAcrossFull2xSkewWindow(t *testing.T) {
	priv, jkt := generateTestDPoPKey(t)
	base := time.Unix(1750000000, 0)
	cur := base
	const accessToken = "dpop-access-token"

	replayStore := NewMemoryReplayStore(100, func() time.Time { return cur })
	verifier, err := NewDPoPVerifier(DPoPVerifierConfig{
		ClockSkew:   60 * time.Second,
		ReplayStore: replayStore,
		Now:         func() time.Time { return cur },
	})
	if err != nil {
		t.Fatalf("NewDPoPVerifier: %v", err)
	}

	// Proof minted with iat = T + 59s (valid from T through T + 119s).
	proof, err := CreateProof(priv, http.MethodGet, "https://spoor.chefgroep.online/api/v1/devices", accessToken, "", base.Add(59*time.Second))
	if err != nil {
		t.Fatalf("CreateProof: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet, "https://spoor.chefgroep.online/api/v1/devices", nil)

	// Accepted at T.
	if err := verifier.VerifyProof(req, proof, accessToken, jkt); err != nil {
		t.Fatalf("initial verification at T failed: %v", err)
	}

	// Still rejected as replayed at T + 62s (past old 61s TTL).
	cur = base.Add(62 * time.Second)
	if err := verifier.VerifyProof(req, proof, accessToken, jkt); !errors.Is(err, ErrDPoPProofReplayed) {
		t.Fatalf("replay at T+62s: got %v, want ErrDPoPProofReplayed", err)
	}

	// Still rejected as replayed at T + 118s (near end of validity window).
	cur = base.Add(118 * time.Second)
	if err := verifier.VerifyProof(req, proof, accessToken, jkt); !errors.Is(err, ErrDPoPProofReplayed) {
		t.Fatalf("replay at T+118s: got %v, want ErrDPoPProofReplayed", err)
	}
}

func TestMemoryReplayStoreDefaultFallbackTTL121s(t *testing.T) {
	base := time.Unix(1750000000, 0)
	cur := base
	store := NewMemoryReplayStore(100, func() time.Time { return cur })
	ctx := context.Background()

	out, err := store.CheckAndRecord(ctx, "jti-default", "jkt-1", 0)
	if err != nil || out != ReplayFresh {
		t.Fatalf("first record: out=%v err=%v", out, err)
	}
	cur = base.Add(120 * time.Second)
	out, err = store.CheckAndRecord(ctx, "jti-default", "jkt-1", 0)
	if err != nil || out != ReplayDuplicate {
		t.Fatalf("at T+120s expected ReplayDuplicate, got out=%v err=%v", out, err)
	}
	cur = base.Add(121 * time.Second)
	out, err = store.CheckAndRecord(ctx, "jti-default", "jkt-1", 0)
	if err != nil || out != ReplayFresh {
		t.Fatalf("at T+121s expected ReplayFresh, got out=%v err=%v", out, err)
	}
}
