package auth

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"
)

// ResolveAssertionSigner validates an explicit ES256/EdDSA signer or parses one
// from PKCS#8 / SEC 1 EC PEM bytes.
func ResolveAssertionSigner(explicit crypto.Signer, pemBytes []byte) (crypto.Signer, error) {
	return resolveAssertionSigner(explicit, pemBytes)
}

func resolveAssertionSigner(explicit crypto.Signer, pemBytes []byte) (crypto.Signer, error) {
	if explicit != nil {
		if _, err := assertionAlgorithm(explicit); err != nil {
			return nil, err
		}
		return explicit, nil
	}
	if len(pemBytes) == 0 {
		return nil, errors.New("auth: private_key_jwt requires a signing key")
	}
	return ParsePrivateKeyPEM(pemBytes)
}

// ParsePrivateKeyPEM parses an ES256 (P-256) or EdDSA (Ed25519) private key
// from PKCS#8 or SEC 1 EC PEM bytes.
func ParsePrivateKeyPEM(pemBytes []byte) (crypto.Signer, error) {
	var (
		foundBlock bool
		firstErr   error
	)
	rest := pemBytes
	for len(rest) > 0 {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		foundBlock = true
		if block.Type == "EC PARAMETERS" {
			continue
		}
		signer, err := parsePrivateKeyPEMBlock(block)
		if err == nil {
			return signer, nil
		}
		if firstErr == nil {
			firstErr = err
		}
	}
	if !foundBlock {
		return nil, errors.New("auth: private key is not valid PEM")
	}
	if firstErr != nil {
		return nil, firstErr
	}
	return nil, errors.New("auth: failed to parse private key PEM (want ES256 P-256 or Ed25519)")
}

func parsePrivateKeyPEMBlock(block *pem.Block) (crypto.Signer, error) {
	if key, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		signer, ok := key.(crypto.Signer)
		if !ok {
			return nil, errors.New("auth: unsupported PKCS#8 private key type")
		}
		if _, algErr := assertionAlgorithm(signer); algErr != nil {
			return nil, algErr
		}
		return signer, nil
	}
	if ecKey, err := x509.ParseECPrivateKey(block.Bytes); err == nil {
		if _, algErr := assertionAlgorithm(ecKey); algErr != nil {
			return nil, algErr
		}
		return ecKey, nil
	}
	return nil, errors.New("auth: failed to parse private key PEM (want ES256 P-256 or Ed25519)")
}

func assertionAlgorithm(signer crypto.Signer) (jwa.SignatureAlgorithm, error) {
	switch k := signer.(type) {
	case *ecdsa.PrivateKey:
		if k.Curve != elliptic.P256() {
			return jwa.SignatureAlgorithm{}, errors.New("auth: private_key_jwt EC key must use curve P-256 (ES256)")
		}
		return jwa.ES256(), nil
	case ed25519.PrivateKey:
		return jwa.EdDSA(), nil
	default:
		return jwa.SignatureAlgorithm{}, errors.New("auth: private_key_jwt requires an ES256 (P-256) or EdDSA (Ed25519) key")
	}
}

// SignClientAssertion signs an RFC 7523 client assertion JWT using ES256 or
// EdDSA with typ=JWT, optional kid, iss=sub=clientID, aud, iat, exp, and random jti.
func SignClientAssertion(signer crypto.Signer, kid, clientID, audience string, now time.Time, ttl time.Duration, rng io.Reader) (string, error) {
	return signClientAssertion(signer, kid, clientID, audience, now, ttl, rng)
}

func signClientAssertion(signer crypto.Signer, kid, clientID, audience string, now time.Time, ttl time.Duration, rng io.Reader) (string, error) {
	alg, err := assertionAlgorithm(signer)
	if err != nil {
		return "", err
	}
	jti, err := randomJTI(rng)
	if err != nil {
		return "", err
	}
	issued := now.UTC()
	tok, err := jwt.NewBuilder().
		Issuer(clientID).
		Subject(clientID).
		Audience([]string{audience}).
		JwtID(jti).
		IssuedAt(issued).
		Expiration(issued.Add(ttl)).
		Build()
	if err != nil {
		return "", fmt.Errorf("build assertion claims: %w", err)
	}
	headers := jws.NewHeaders()
	if err := headers.Set(jws.TypeKey, "JWT"); err != nil {
		return "", fmt.Errorf("set assertion typ header: %w", err)
	}
	if kid != "" {
		if err := headers.Set(jws.KeyIDKey, kid); err != nil {
			return "", fmt.Errorf("set assertion kid header: %w", err)
		}
	}
	signed, err := jwt.Sign(tok, jwt.WithKey(alg, signer, jws.WithProtectedHeaders(headers)))
	if err != nil {
		return "", fmt.Errorf("sign assertion JWT: %w", err)
	}
	return string(signed), nil
}

func randomJTI(rng io.Reader) (string, error) {
	var buf [16]byte
	if _, err := io.ReadFull(rng, buf[:]); err != nil {
		return "", fmt.Errorf("generate jti: %w", err)
	}
	return hex.EncodeToString(buf[:]), nil
}
