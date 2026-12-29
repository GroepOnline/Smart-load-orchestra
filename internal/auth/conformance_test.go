package auth

import (
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	authgo "github.com/GroepOnline/chefgroep-auth/packages/auth-go"
)

type sloConformanceSuite struct {
	SchemaVersion      int      `json:"schemaVersion"`
	MaxDelegationDepth int      `json:"maxDelegationDepth"`
	NowSeconds         int64    `json:"nowSeconds"`
	ClockSkewSeconds   int64    `json:"clockSkewSeconds"`
	SupportedDPoPAlgs  []string `json:"supportedDpopAlgs"`
	CnfCases           []struct {
		ID          string          `json:"id"`
		Present     bool            `json:"present"`
		Cnf         json.RawMessage `json:"cnf"`
		ExpectValid bool            `json:"expectValid"`
		ExpectedJKT string          `json:"expectedJkt"`
	} `json:"cnfCases"`
	ActCases []struct {
		ID            string          `json:"id"`
		Present       bool            `json:"present"`
		Act           json.RawMessage `json:"act"`
		ExpectValid   bool            `json:"expectValid"`
		ExpectedDepth int             `json:"expectedDepth"`
	} `json:"actCases"`
	DPoPProofCases []struct {
		ID            string   `json:"id"`
		Scheme        string   `json:"scheme"`
		Method        string   `json:"method"`
		URL           string   `json:"url"`
		AccessToken   string   `json:"accessToken"`
		ExpectedJKT   string   `json:"expectedJkt"`
		ProofSegments []string `json:"proofSegments"`
		Replay        bool     `json:"replay"`
		ExpectValid   bool     `json:"expectValid"`
	} `json:"dpopProofCases"`
}

func loadSLOConformanceSuite(t *testing.T) sloConformanceSuite {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "auth-dpop-delegation-conformance.v1.json"))
	if err != nil {
		t.Fatalf("read conformance vectors: %v", err)
	}
	var suite sloConformanceSuite
	if err := json.Unmarshal(raw, &suite); err != nil {
		t.Fatalf("unmarshal conformance vectors: %v", err)
	}
	if len(suite.CnfCases) == 0 || len(suite.ActCases) == 0 || len(suite.DPoPProofCases) == 0 {
		t.Fatalf("conformance suite missing cases: cnf=%d act=%d dpop=%d",
			len(suite.CnfCases), len(suite.ActCases), len(suite.DPoPProofCases))
	}
	return suite
}

func TestSharedDPoPAndDelegationConformanceVectors(t *testing.T) {
	suite := loadSLOConformanceSuite(t)
	if suite.MaxDelegationDepth != authgo.MaxDelegationDepth {
		t.Fatalf("MaxDelegationDepth mismatch: got %d want %d", authgo.MaxDelegationDepth, suite.MaxDelegationDepth)
	}

	for _, tc := range suite.CnfCases {
		t.Run("cnf/"+tc.ID, func(t *testing.T) {
			var raw json.RawMessage
			if tc.Present {
				raw = tc.Cnf
			}
			jkt, err := introspectionConfirmationJKT(raw)
			if tc.ExpectValid {
				if err != nil {
					t.Fatalf("expected valid, got err=%v", err)
				}
				if jkt != tc.ExpectedJKT {
					t.Fatalf("jkt=%q want %q", jkt, tc.ExpectedJKT)
				}
			} else {
				if !errors.Is(err, ErrToken) {
					t.Fatalf("expected ErrToken, got err=%v jkt=%q", err, jkt)
				}
			}
		})
	}

	for _, tc := range suite.ActCases {
		t.Run("act/"+tc.ID, func(t *testing.T) {
			var raw json.RawMessage
			if tc.Present {
				raw = tc.Act
			}
			act, err := introspectionActClaim(raw)
			if tc.ExpectValid {
				if err != nil {
					t.Fatalf("expected valid, got err=%v", err)
				}
				if act != nil && act.Depth() != tc.ExpectedDepth {
					t.Fatalf("depth=%d want %d", act.Depth(), tc.ExpectedDepth)
				}
			} else {
				if !errors.Is(err, ErrToken) {
					t.Fatalf("expected ErrToken, got err=%v act=%+v", err, act)
				}
			}
		})
	}

	now := time.Unix(suite.NowSeconds, 0)
	for _, tc := range suite.DPoPProofCases {
		t.Run("dpop/"+tc.ID, func(t *testing.T) {
			replayStore, err := NewDPoPReplayCache(100, 120*time.Second, func() time.Time { return now })
			if err != nil {
				t.Fatalf("NewDPoPReplayCache: %v", err)
			}
			verifier, err := NewDPoPVerifier(DPoPVerifierConfig{
				ClockSkew:   time.Duration(suite.ClockSkewSeconds) * time.Second,
				ReplayStore: replayStore,
				Now:         func() time.Time { return now },
			})
			if err != nil {
				t.Fatalf("NewDPoPVerifier: %v", err)
			}
			proof := strings.Join(tc.ProofSegments, ".")
			req := httptest.NewRequest(tc.Method, tc.URL, nil)
			if proof != "" {
				req.Header.Set("DPoP", proof)
			}
			check := func() error {
				if err := authgo.EnforceSchemeParity(tc.Scheme, tc.ExpectedJKT); err != nil {
					return err
				}
				if tc.Scheme != authgo.AuthSchemeDPoP {
					return nil
				}
				return verifier.VerifyProof(req, proof, tc.AccessToken, tc.ExpectedJKT)
			}
			firstErr := check()
			if tc.Replay {
				if firstErr != nil {
					t.Fatalf("first replay request should succeed, got %v", firstErr)
				}
				if secondErr := check(); secondErr == nil {
					t.Fatalf("replayed DPoP proof should fail")
				}
				return
			}
			if tc.ExpectValid && firstErr != nil {
				t.Fatalf("expected valid DPoP case, got %v", firstErr)
			}
			if !tc.ExpectValid && firstErr == nil {
				t.Fatalf("expected invalid DPoP case, got nil")
			}
		})
	}
}
