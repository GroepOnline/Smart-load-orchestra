package conformance

import (
	"os"
	"strings"
	"testing"
)

// TestNodePlaneConformance is the A4.2 entry point. Without
// CHEF_CONFORMANCE_TARGET_URL it runs the full suite against the in-memory
// reference Plane-2 server; with it, the same checks run black-box against a
// live chef-server (or any conforming implementation, including a future
// Rust runner/server).
func TestNodePlaneConformance(t *testing.T) {
	if os.Getenv("CHEF_CONFORMANCE_TARGET_URL") != "" {
		s, err := LiveSuite()
		if err != nil {
			t.Fatal(err)
		}
		s.Run(t)
		return
	}
	MockSuite(t).Run(t)
}

// TestNodePlaneConformanceEnvLive exercises the live code path
// deterministically: it exports the mock world through the documented
// CHEF_CONFORMANCE_* contract and runs LiveSuite against the mock URL. This
// keeps envTokenProvider, fixture resolution and skip semantics covered
// without needing a real server.
func TestNodePlaneConformanceEnvLive(t *testing.T) {
	mock := NewMockServer(t)
	provider := MockTokenProvider{}
	online := SysOnline

	mint := func(kind TokenKind, sys string) string {
		tok, err := provider.Token(kind, sys)
		if err != nil {
			t.Fatalf("mint %s: %v", kind, err)
		}
		return tok
	}
	t.Setenv("CHEF_CONFORMANCE_TARGET_URL", mock.URL)
	t.Setenv("CHEF_CONFORMANCE_SYS_ID", online)
	t.Setenv("CHEF_CONFORMANCE_TOKEN", mint(TokenValid, online))
	t.Setenv("CHEF_CONFORMANCE_TOKEN_WRONG_SUBJECT", mint(TokenWrongSubject, online))
	t.Setenv("CHEF_CONFORMANCE_TOKEN_EXPIRED", mint(TokenExpired, online))
	t.Setenv("CHEF_CONFORMANCE_TOKEN_OVERSIZED_TTL", mint(TokenOversizedTTL, online))
	t.Setenv("CHEF_CONFORMANCE_TOKEN_WRONG_AUDIENCE", mint(TokenWrongAudience, online))
	t.Setenv("CHEF_CONFORMANCE_TOKEN_MISSING_SUBJECT", mint(TokenMissingSubject, online))
	t.Setenv("CHEF_CONFORMANCE_REG_ID", RegBound)
	t.Setenv("CHEF_CONFORMANCE_ATTEMPT_OFFERED", AttOffer1+","+AttOffer2+","+AttOffer3)
	t.Setenv("CHEF_CONFORMANCE_ATTEMPT_RUNNING", AttRun)
	t.Setenv("CHEF_CONFORMANCE_ATTEMPT_RUNNING_FENCE", "42")
	t.Setenv("CHEF_CONFORMANCE_ATTEMPT_EXPIRED", AttExpired)
	t.Setenv("CHEF_CONFORMANCE_ATTEMPT_EXPIRED_FENCE", "13")
	t.Setenv("CHEF_CONFORMANCE_ATTEMPT_CLAIM_REJECT",
		SysDraining+"/"+AttOfferDrain+","+SysOffline+"/"+AttOfferOffline+","+
			SysActive+"/"+AttOfferActive+","+SysPaused+"/"+AttOfferPaused)
	t.Setenv("CHEF_CONFORMANCE_ATTEMPT_RENEW_REJECT",
		SysDraining+"/"+AttRunDrain+":7,"+SysOffline+"/"+AttRunOffline+":8,"+
			SysActive+"/"+AttRunActive+":9,"+SysPaused+"/"+AttRunPaused+":10")
	t.Setenv("CHEF_CONFORMANCE_ATTEMPT_CLAIM_FOREIGN", AttOfferOther)
	t.Setenv("CHEF_CONFORMANCE_ATTEMPT_FOREIGN", AttRunOther)
	t.Setenv("CHEF_CONFORMANCE_ATTEMPT_FOREIGN_FENCE", "21")
	t.Setenv("CHEF_CONFORMANCE_ATTEMPT_RECONCILING", AttRecon)
	t.Setenv("CHEF_CONFORMANCE_ATTEMPT_RECONCILING_FENCE", "11")

	// TOKEN_CMD mints valid tokens for the foreign systems the checks need
	// (claim/renew gates, unknown-system 404s) so the env-live run covers the
	// same paths as the mock run.
	var script strings.Builder
	script.WriteString("case \"$1\" in\n")
	for _, sys := range []string{SysDraining, SysOffline, SysActive, SysPaused, SysUnknown} {
		script.WriteString(sys + ") echo '" + mint(TokenValid, sys) + "' ;;\n")
	}
	script.WriteString("*) exit 1 ;;\nesac\n")
	t.Setenv("CHEF_CONFORMANCE_TOKEN_CMD", script.String())

	s, err := LiveSuite()
	if err != nil {
		t.Fatal(err)
	}
	s.Run(t)
}

// TestEnvTokenProvider covers the command-mint fallback and bad-signature
// derivation without needing a live server.
func TestEnvTokenProvider(t *testing.T) {
	t.Run("bad-signature-derived", func(t *testing.T) {
		t.Setenv("CHEF_CONFORMANCE_TOKEN", "aaa.bbb.ccc")
		t.Setenv("CHEF_CONFORMANCE_SYS_ID", SysOnline)
		p := NewEnvTokenProvider()
		tok, err := p.Token(TokenBadSignature, SysOnline)
		if err != nil {
			t.Fatalf("bad-signature token: %v", err)
		}
		if tok == "aaa.bbb.ccc" {
			t.Fatal("bad-signature token identical to input")
		}
	})
	t.Run("token-command", func(t *testing.T) {
		t.Setenv("CHEF_CONFORMANCE_TOKEN_CMD", `echo "minted-$1-$2"`)
		t.Setenv("CHEF_CONFORMANCE_SYS_ID", SysOnline)
		p := NewEnvTokenProvider()
		tok, err := p.Token(TokenValid, SysDraining)
		if err != nil {
			t.Fatalf("token command: %v", err)
		}
		if tok != "minted-"+SysDraining+"-valid" {
			t.Fatalf("token = %q; want minted-%s-valid", tok, SysDraining)
		}
	})
	t.Run("unavailable", func(t *testing.T) {
		t.Setenv("CHEF_CONFORMANCE_TOKEN_CMD", "")
		for _, k := range []string{"CHEF_CONFORMANCE_TOKEN", "CHEF_CONFORMANCE_TOKEN_WRONG_SUBJECT",
			"CHEF_CONFORMANCE_TOKEN_EXPIRED", "CHEF_CONFORMANCE_TOKEN_OVERSIZED_TTL",
			"CHEF_CONFORMANCE_TOKEN_WRONG_AUDIENCE", "CHEF_CONFORMANCE_TOKEN_MISSING_SUBJECT"} {
			t.Setenv(k, "")
		}
		t.Setenv("CHEF_CONFORMANCE_SYS_ID", "")
		p := NewEnvTokenProvider()
		if _, err := p.Token(TokenValid, SysOnline); err == nil {
			t.Fatal("expected ErrTokenUnavailable")
		}
	})
}
