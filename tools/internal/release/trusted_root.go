package release

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
)

type trustedRootJSON struct {
	CertificateAuthorities []struct {
		CertChain struct {
			Certificates []x509CertBytes `json:"certificates"`
		} `json:"certChain"`
	} `json:"certificateAuthorities"`
}

func resolveTrustedRootPools(ctx context.Context, cfg AttestationConfig) (*x509.CertPool, *x509.CertPool, error) {
	if cfg.TrustedRootPool != nil {
		return cfg.TrustedRootPool, cfg.TrustedRootIntermediates, nil
	}
	if cfg.TrustedRootFile != "" {
		raw, err := os.ReadFile(cfg.TrustedRootFile)
		if err != nil {
			return nil, nil, fmt.Errorf("read trusted root file %q: %w", cfg.TrustedRootFile, err)
		}
		return parseTrustedRootMaterial(raw)
	}
	return loadTrustedRootFromGH(ctx)
}

func loadTrustedRootFromGH(ctx context.Context) (*x509.CertPool, *x509.CertPool, error) {
	cmd := exec.CommandContext(ctx, "gh", "attestation", "trusted-root")
	out, err := cmd.Output()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && len(exitErr.Stderr) > 0 {
			return nil, nil, fmt.Errorf("gh attestation trusted-root failed: %s", strings.TrimSpace(string(exitErr.Stderr)))
		}
		return nil, nil, fmt.Errorf("gh attestation trusted-root failed: %w", err)
	}
	return parseTrustedRootMaterial(out)
}

func parseTrustedRootMaterial(raw []byte) (*x509.CertPool, *x509.CertPool, error) {
	roots, intermediates, jsonErr := parseTrustedRootJSON(raw)
	if jsonErr == nil {
		return roots, intermediates, nil
	}
	pemRoots, count, pemErr := parseTrustedRootPEM(raw)
	if pemErr != nil {
		return nil, nil, pemErr
	}
	if count == 0 {
		return nil, nil, fmt.Errorf("trusted root material contains no valid Sigstore JSON or PEM certificates: %w", jsonErr)
	}
	return pemRoots, nil, nil
}

func parseTrustedRootPEM(raw []byte) (*x509.CertPool, int, error) {
	roots := x509.NewCertPool()
	rest := raw
	count := 0
	for {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, 0, fmt.Errorf("parse PEM certificate: %w", err)
		}
		roots.AddCert(cert)
		count++
	}
	return roots, count, nil
}

func parseTrustedRootJSON(raw []byte) (*x509.CertPool, *x509.CertPool, error) {
	docs, err := decodeTrustedRootDocs(raw)
	if err != nil {
		return nil, nil, err
	}
	roots := x509.NewCertPool()
	intermediates := x509.NewCertPool()
	caCount := 0
	rootCount := 0
	for _, doc := range docs {
		caCount += len(doc.CertificateAuthorities)
		for _, ca := range doc.CertificateAuthorities {
			rootCount += addTrustedRootChain(roots, intermediates, ca.CertChain.Certificates)
		}
	}
	if caCount == 0 {
		return nil, nil, errors.New("trusted root JSON has no certificateAuthorities")
	}
	if rootCount == 0 {
		return nil, nil, errors.New("trusted root JSON contained no parseable root certificates")
	}
	return roots, intermediates, nil
}

func decodeTrustedRootDocs(raw []byte) ([]trustedRootJSON, error) {
	trimmed := bytes.TrimSpace(bytes.TrimPrefix(raw, []byte{0xEF, 0xBB, 0xBF}))
	if len(trimmed) == 0 {
		return nil, errors.New("trusted root JSON is empty")
	}
	if trimmed[0] == '[' {
		var docs []trustedRootJSON
		if err := json.Unmarshal(trimmed, &docs); err != nil {
			return nil, err
		}
		return docs, nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	var docs []trustedRootJSON
	for {
		var doc trustedRootJSON
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		docs = append(docs, doc)
	}
	return docs, nil
}

func addTrustedRootChain(roots, intermediates *x509.CertPool, certs []x509CertBytes) int {
	if len(certs) == 0 {
		return 0
	}
	rootCount := 0
	for i, c := range certs {
		der, err := decodeBase64Flexible(c.RawBytes)
		if err != nil {
			continue
		}
		parsed, err := x509.ParseCertificate(der)
		if err != nil {
			continue
		}
		if i == len(certs)-1 {
			roots.AddCert(parsed)
			rootCount++
		} else {
			intermediates.AddCert(parsed)
		}
	}
	return rootCount
}
