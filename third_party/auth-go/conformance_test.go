package authgo

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type conformanceSuite struct {
	SchemaVersion      int             `json:"schemaVersion"`
	MaxDelegationDepth int             `json:"maxDelegationDepth"`
	NowSeconds         int64           `json:"nowSeconds"`
	ClockSkewSeconds   int64           `json:"clockSkewSeconds"`
	DPoPProofCases     []dpopProofCase `json:"dpopProofCases"`
	CnfCases           []cnfCase       `json:"cnfCases"`
	ActCases           []actCase       `json:"actCases"`
}

type dpopProofCase struct {
	ID            string   `json:"id"`
	Scheme        string   `json:"scheme"`
	Method        string   `json:"method"`
	URL           string   `json:"url"`
	AccessToken   string   `json:"accessToken"`
	ProofSegments []string `json:"proofSegments"`
	ExpectedJKT   string   `json:"expectedJkt"`
	ExpectValid   bool     `json:"expectValid"`
}

type cnfCase struct {
	ID          string          `json:"id"`
	Present     bool            `json:"present"`
	Cnf         json.RawMessage `json:"cnf"`
	ExpectValid bool            `json:"expectValid"`
	ExpectedJKT string          `json:"expectedJkt"`
}

type actCase struct {
	ID            string          `json:"id"`
	Present       bool            `json:"present"`
	Act           json.RawMessage `json:"act"`
	ExpectValid   bool            `json:"expectValid"`
	ExpectedDepth int             `json:"expectedDepth"`
}

func loadConformanceSuite(t *testing.T) conformanceSuite {
	t.Helper()
	candidates := []string{
		filepath.Join("..", "..", "internal", "auth", "testdata", "auth-dpop-delegation-conformance.v1.json"),
		filepath.Join("..", "..", "internal", "chefauth", "testdata", "auth-dpop-delegation-conformance.v1.json"),
	}
	var (
		raw []byte
		err error
	)
	for _, p := range candidates {
		raw, err = os.ReadFile(p)
		if err == nil {
			break
		}
	}
	if err != nil {
		t.Fatalf("read conformance vectors: %v", err)
	}
	var suite conformanceSuite
	if err := json.Unmarshal(raw, &suite); err != nil {
		t.Fatalf("unmarshal conformance vectors: %v", err)
	}
	return suite
}

func TestConformanceCnfClaims(t *testing.T) {
	suite := loadConformanceSuite(t)
	if suite.MaxDelegationDepth != MaxDelegationDepth {
		t.Fatalf("MaxDelegationDepth = %d, want %d", MaxDelegationDepth, suite.MaxDelegationDepth)
	}
	for _, tc := range suite.CnfCases {
		t.Run(tc.ID, func(t *testing.T) {
			var raw json.RawMessage
			if tc.Present {
				raw = tc.Cnf
			}
			jkt, err := ParseConfirmationClaimJSON(raw)
			if tc.ExpectValid {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if jkt != tc.ExpectedJKT {
					t.Fatalf("jkt = %q, want %q", jkt, tc.ExpectedJKT)
				}
			} else if err == nil {
				t.Fatalf("expected error, got jkt=%q", jkt)
			}
		})
	}
}

func TestConformanceActClaims(t *testing.T) {
	suite := loadConformanceSuite(t)
	for _, tc := range suite.ActCases {
		t.Run(tc.ID, func(t *testing.T) {
			var raw json.RawMessage
			if tc.Present {
				raw = tc.Act
			}
			act, err := ParseActClaimJSON(raw)
			if tc.ExpectValid {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if !tc.Present {
					if act != nil {
						t.Fatalf("expected nil act, got %+v", act)
					}
					return
				}
				if act == nil {
					t.Fatalf("expected non-nil act")
				}
				if got := act.Depth(); got != tc.ExpectedDepth {
					t.Fatalf("depth = %d, want %d", got, tc.ExpectedDepth)
				}
			} else if err == nil {
				t.Fatalf("expected error, got %+v", act)
			}
		})
	}
}

func TestConformanceDPoPProofs(t *testing.T) {
	suite := loadConformanceSuite(t)
	fixedNow := func() time.Time { return time.Unix(suite.NowSeconds, 0) }
	replay := NewMemoryReplayStore(100, fixedNow)
	verifier, err := NewDPoPVerifier(DPoPVerifierConfig{
		ClockSkew:   time.Duration(suite.ClockSkewSeconds) * time.Second,
		ReplayStore: replay,
		Now:         fixedNow,
	})
	if err != nil {
		t.Fatalf("NewDPoPVerifier: %v", err)
	}

	for _, tc := range suite.DPoPProofCases {
		t.Run(tc.ID, func(t *testing.T) {
			req := httptest.NewRequest(tc.Method, tc.URL, nil)
			req.Header.Set("Authorization", tc.Scheme+" "+tc.AccessToken)
			if proof := strings.Join(tc.ProofSegments, "."); proof != "" {
				req.Header.Set("DPoP", proof)
			}
			cred, err := ExtractAuthCredential(req)
			if err == nil {
				err = EnforceSchemeParity(cred.Scheme, tc.ExpectedJKT)
			}
			if err == nil && cred.Scheme == AuthSchemeDPoP {
				err = verifier.VerifyProof(req, cred.DPoPProof, cred.Token, tc.ExpectedJKT)
			}
			if tc.ExpectValid && err != nil {
				t.Fatalf("expected valid, got error: %v", err)
			}
			if !tc.ExpectValid && err == nil {
				t.Fatalf("expected error, got nil")
			}
		})
	}
}

func TestExchangeDelegatedTokenWithDPoPNonceRetry(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if err := r.ParseForm(); err != nil {
			t.Fatalf("ParseForm: %v", err)
		}
		if r.Form.Get("grant_type") != TokenExchangeGrantType {
			t.Fatalf("unexpected grant_type %q", r.Form.Get("grant_type"))
		}
		if r.Form.Get("actor_token") != "cgat_actor_secret" {
			t.Fatalf("missing actor_token")
		}
		if r.Header.Get("DPoP") == "" {
			t.Fatalf("missing DPoP header")
		}
		w.Header().Set("Content-Type", "application/json")
		if calls == 1 {
			w.Header().Set("DPoP-Nonce", "nonce-1")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"use_dpop_nonce"}`))
			return
		}
		_, _ = w.Write([]byte(`{"access_token":"cgat_exchanged","token_type":"DPoP","expires_in":120,"scope":"spoor:read"}`))
	}))
	defer srv.Close()

	res, err := ExchangeDelegatedToken(context.Background(), TokenExchangeRequest{
		TokenURL:     srv.URL,
		ClientID:     "spoor",
		ClientSecret: "secret-123",
		SubjectToken: "cgat_subject_secret",
		ActorToken:   "cgat_actor_secret",
		Resource:     "https://status.chefgroep.online",
		Scope:        "status:read",
		DPoPSigner:   key,
	})
	if err != nil {
		t.Fatalf("ExchangeDelegatedToken: %v", err)
	}
	if calls != 2 {
		t.Fatalf("calls = %d, want 2", calls)
	}
	if res.AccessToken != "cgat_exchanged" || res.TokenType != "DPoP" {
		t.Fatalf("unexpected result: %+v", res)
	}

	// Verify secrets are redacted on error.
	_, err = ExchangeDelegatedToken(context.Background(), TokenExchangeRequest{
		TokenURL:     "http://127.0.0.1:1/unreachable",
		ClientID:     "spoor",
		ClientSecret: "secret-123",
		SubjectToken: "cgat_subject_secret",
		ActorToken:   "cgat_actor_secret",
	})
	if err == nil {
		t.Fatalf("expected error")
	}
	for _, secret := range []string{"secret-123", "cgat_subject_secret", "cgat_actor_secret"} {
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("error leaked secret %q: %v", secret, err)
		}
	}
}
