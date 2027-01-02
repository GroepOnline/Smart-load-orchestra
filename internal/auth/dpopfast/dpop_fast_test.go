package dpopfast

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"math"
	"math/big"
	"net/http"
	"testing"
	"time"

	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

func TestNormalizeHTUDifferential(t *testing.T) {
	cases := []string{
		"https://orchestra.chefgroep.online/v1/control/pools",
		"http://localhost/v1/node/heartbeat",
		"https://orchestra.chefgroep.online:443/v1/control/pools",
		"http://orchestra.chefgroep.online:80/v1/control/pools",
		"https://orchestra.chefgroep.online:8443/v1/control/pools",
		"HTTPS://ORCHESTRA.ChefGroep.ONLINE/V1/Control/Pools",
		"https://orchestra.chefgroep.online",
		"https://orchestra.chefgroep.online/",
		"https://[::1]:8443/v1/control/pools",
		"https://[::1]:443/v1/control/pools",
		"https://user:pass@orchestra.chefgroep.online/v1/control/pools",
		"https://orchestra.chefgroep.online/v1/control/pools?a=1#frag",
		"https://orchestra.chefgroep.online/v1/a%20b/c",
		"  https://orchestra.chefgroep.online/v1/control/pools  ",
		"ftp://orchestra.chefgroep.online/v1/control/pools",
		"not-a-url",
		"",
		"https:///only-path",
		"https://orchestra.chefgroep.online/v1/a-._~!$&'()*+,;=:@/ok",
	}
	for _, raw := range cases {
		got, gotErr := NormalizeHTU(raw)
		want, wantErr := pkgauth.NormalizeDPoPHTU(raw)
		if (gotErr != nil) != (wantErr != nil) {
			t.Fatalf("NormalizeHTU(%q) err=%v; want err=%v", raw, gotErr, wantErr)
		}
		if got != want {
			t.Fatalf("NormalizeHTU(%q) = %q; want %q", raw, got, want)
		}
	}
}

func FuzzNormalizeHTU(f *testing.F) {
	f.Add("https://orchestra.chefgroep.online/v1/control/pools")
	f.Add("http://127.0.0.1:8080/v1/node/heartbeat")
	f.Add("HTTPS://EXAMPLE.COM:443/a/b?q=1#f")
	f.Add("https://[::1]/path")
	f.Add("")
	f.Fuzz(func(t *testing.T, raw string) {
		got, gotErr := NormalizeHTU(raw)
		want, wantErr := pkgauth.NormalizeDPoPHTU(raw)
		if (gotErr != nil) != (wantErr != nil) {
			t.Fatalf("err mismatch for %q: fast=%v ref=%v", raw, gotErr, wantErr)
		}
		if got != want {
			t.Fatalf("value mismatch for %q: fast=%q ref=%q", raw, got, want)
		}
	})
}

func TestThumbprintsMatchPkgAuth(t *testing.T) {
	for range 10 {
		ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		uncompressed, err := ecKey.PublicKey.Bytes()
		if err != nil {
			t.Fatal(err)
		}
		var x32, y32 [32]byte
		copy(x32[:], uncompressed[1:33])
		copy(y32[:], uncompressed[33:65])
		got := P256Thumbprint(&x32, &y32)
		want, err := pkgauth.JWKThumbprint(&ecKey.PublicKey)
		if err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Fatalf("P256Thumbprint = %q; want %q", got, want)
		}
	}

	for range 10 {
		pub, _, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		got := Ed25519Thumbprint(pub)
		want, err := pkgauth.JWKThumbprint(pub)
		if err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Fatalf("Ed25519Thumbprint = %q; want %q", got, want)
		}
	}
}

func makeRawProof(hdr, payload map[string]any, sig []byte) string {
	h, _ := json.Marshal(hdr)
	p, _ := json.Marshal(payload)
	return base64.RawURLEncoding.EncodeToString(h) + "." +
		base64.RawURLEncoding.EncodeToString(p) + "." +
		base64.RawURLEncoding.EncodeToString(sig)
}

func TestVerifyHeaderAndSignatureSecurityEdgeCases(t *testing.T) {
	pubEd, _, _ := ed25519.GenerateKey(rand.Reader)
	xEd := base64.RawURLEncoding.EncodeToString(pubEd)
	dummySig := make([]byte, 64)
	payload := map[string]any{"jti": "j1"}

	// Every forbidden private JWK field (including null) must fail closed.
	for _, field := range []string{"d", "p", "q", "dp", "dq", "qi", "oth", "k"} {
		jwkObj := map[string]any{"kty": "OKP", "crv": "Ed25519", "x": xEd, field: nil}
		proof := makeRawProof(map[string]any{"typ": "dpop+jwt", "alg": "EdDSA", "jwk": jwkObj}, payload, dummySig)
		hdrB64, _, sigB64, signingInput, _ := SplitCompactJWS(proof)
		if _, err := VerifyHeaderAndSignature(hdrB64, sigB64, signingInput); err == nil {
			t.Fatalf("forbidden JWK field %q unexpectedly succeeded", field)
		}
	}

	// Off-curve P-256 point (x=1, y=1) must fail closed.
	one32 := make([]byte, 32)
	one32[31] = 1
	offCurveJWK := map[string]any{
		"kty": "EC",
		"crv": "P-256",
		"x":   base64.RawURLEncoding.EncodeToString(one32),
		"y":   base64.RawURLEncoding.EncodeToString(one32),
	}
	offCurveProof := makeRawProof(map[string]any{"typ": "dpop+jwt", "alg": "ES256", "jwk": offCurveJWK}, payload, dummySig)
	hdrB64, _, sigB64, signingInput, _ := SplitCompactJWS(offCurveProof)
	if _, err := VerifyHeaderAndSignature(hdrB64, sigB64, signingInput); err == nil {
		t.Fatal("off-curve P-256 unexpectedly succeeded")
	}

	// jwk.alg mismatch, wrong typ, non-object jwk, bad key length, bad signature.
	badHeaders := []map[string]any{
		{"typ": "dpop+jwt", "alg": "EdDSA", "jwk": map[string]any{"kty": "OKP", "crv": "Ed25519", "x": xEd, "alg": "ES256"}},
		{"typ": "jwt", "alg": "EdDSA", "jwk": map[string]any{"kty": "OKP", "crv": "Ed25519", "x": xEd}},
		{"typ": "dpop+jwt", "alg": "EdDSA", "jwk": "not-an-object"},
		{"typ": "dpop+jwt", "alg": "EdDSA", "jwk": map[string]any{"kty": "OKP", "crv": "Ed25519", "x": "AAAA"}},
		{"typ": "dpop+jwt", "alg": "EdDSA", "jwk": map[string]any{"kty": "EC", "crv": "P-256", "x": xEd}},
		{"typ": "dpop+jwt", "alg": "ES256", "jwk": map[string]any{"kty": "OKP", "crv": "Ed25519", "x": xEd}},
		{"typ": "dpop+jwt", "alg": "RS256", "jwk": map[string]any{"kty": "OKP", "crv": "Ed25519", "x": xEd}},
		{"typ": "dpop+jwt", "alg": "EdDSA", "jwk": map[string]any{"kty": "OKP", "crv": "Ed25519", "x": xEd}},
	}
	for i, hdr := range badHeaders {
		proof := makeRawProof(hdr, payload, dummySig)
		h, _, s, in, _ := SplitCompactJWS(proof)
		if _, err := VerifyHeaderAndSignature(h, s, in); err == nil {
			t.Fatalf("bad header case %d unexpectedly succeeded", i)
		}
	}

	// Short P-256 coordinate (leading zeros stripped) decodes and pads cleanly.
	var padded [32]byte
	shortCoord := big.NewInt(0x1234).Bytes()
	if !decodeP256Coord(base64.RawURLEncoding.EncodeToString(shortCoord), &padded) {
		t.Fatal("decodeP256Coord failed on short coordinate")
	}
	if padded[30] != 0x12 || padded[31] != 0x34 || padded[0] != 0 {
		t.Fatalf("decodeP256Coord padded = %x; want leading zeros + 1234", padded)
	}
	if decodeP256Coord("", &padded) || decodeP256Coord(base64.RawURLEncoding.EncodeToString(make([]byte, 33)), &padded) {
		t.Fatal("decodeP256Coord accepted empty or oversized coordinate")
	}
}

func TestVerifyClaimsAndPeekEdgeCases(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	const accessTok = "tok-123"
	const expectedHTU = "https://orchestra.chefgroep.online/v1/control/pools"

	encode := func(m map[string]any) string {
		b, _ := json.Marshal(m)
		return base64.RawURLEncoding.EncodeToString(b)
	}

	valid := encode(map[string]any{
		"jti": "jti-ok",
		"iat": now.Unix(),
		"htm": "POST",
		"htu": expectedHTU,
		"ath": pkgauth.AccessTokenHash(accessTok),
	})
	jti, err := VerifyClaims(valid, http.MethodPost, expectedHTU, accessTok, now, time.Minute)
	if err != nil || jti != "jti-ok" {
		t.Fatalf("VerifyClaims valid = (%q, %v); want (\"jti-ok\", nil)", jti, err)
	}

	badPayloads := []string{
		"!!!",
		base64.RawURLEncoding.EncodeToString([]byte("not-json")),
		encode(map[string]any{"iat": now.Unix(), "htm": "POST", "htu": expectedHTU, "ath": pkgauth.AccessTokenHash(accessTok)}),
		encode(map[string]any{"jti": "j1", "htm": "POST", "htu": expectedHTU, "ath": pkgauth.AccessTokenHash(accessTok)}),
		encode(map[string]any{"jti": "j1", "iat": now.Add(-2 * time.Minute).Unix(), "htm": "POST", "htu": expectedHTU, "ath": pkgauth.AccessTokenHash(accessTok)}),
		encode(map[string]any{"jti": "j1", "iat": now.Unix(), "htm": "GET", "htu": expectedHTU, "ath": pkgauth.AccessTokenHash(accessTok)}),
		encode(map[string]any{"jti": "j1", "iat": now.Unix(), "htm": "POST", "htu": expectedHTU + "?x=1", "ath": pkgauth.AccessTokenHash(accessTok)}),
		encode(map[string]any{"jti": "j1", "iat": now.Unix(), "htm": "POST", "htu": "https://other.example/x", "ath": pkgauth.AccessTokenHash(accessTok)}),
		encode(map[string]any{"jti": "j1", "iat": now.Unix(), "htm": "POST", "htu": expectedHTU}),
		encode(map[string]any{"jti": "j1", "iat": now.Unix(), "htm": "POST", "htu": expectedHTU, "ath": "wrong-ath"}),
	}
	for i, p := range badPayloads {
		if _, err := VerifyClaims(p, http.MethodPost, expectedHTU, accessTok, now, time.Minute); err == nil {
			t.Fatalf("bad payload case %d unexpectedly succeeded", i)
		}
	}

	nan := math.NaN()
	inf := math.Inf(1)
	huge := 1e20
	for _, v := range []*float64{nil, &nan, &inf, &huge} {
		if _, ok := parseNumericDate(v); ok {
			t.Fatalf("parseNumericDate(%v) unexpectedly succeeded", v)
		}
	}

	if alg, kid, ok := PeekCompactHeader(base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"EdDSA","kid":"k1"}`)) + ".e30.c2ln"); !ok || alg != "EdDSA" || kid != "k1" {
		t.Fatalf("PeekCompactHeader valid = (%q, %q, %v)", alg, kid, ok)
	}
	for _, bad := range []string{"", "a.b", "a.b.c.d", "!!!.b.c", base64.RawURLEncoding.EncodeToString([]byte(`{}`)) + ".e30.c2ln"} {
		if _, _, ok := PeekCompactHeader(bad); ok {
			t.Fatalf("PeekCompactHeader(%q) unexpectedly succeeded", bad)
		}
	}
}

func FuzzVerifyHeaderAndSignature(f *testing.F) {
	f.Add("", "", "")
	f.Add("e30", "c2ln", "e30.e30")
	f.Fuzz(func(t *testing.T, hdrB64, sigB64, signingInput string) {
		if _, err := VerifyHeaderAndSignature(hdrB64, sigB64, signingInput); err == nil {
			t.Fatalf("arbitrary fuzzed header/sig unexpectedly succeeded")
		}
	})
}
