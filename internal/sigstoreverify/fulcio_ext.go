package sigstoreverify

import (
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"fmt"
	"strings"
	"unicode/utf8"
)

const githubHTTPSPrefix = "https://github.com/"

func verifyFulcioIdentity(leaf *x509.Certificate, opts BundleOptions) error {
	issuer := FindFulcioExtension(leaf.Extensions, OIDFulcioIssuerV2, OIDFulcioIssuerV1)
	if issuer != opts.ExpectedIssuer {
		return fmt.Errorf("unexpected OIDC issuer %q (want %q)", issuer, opts.ExpectedIssuer)
	}
	if !matchesExpectedRepo(leaf, opts.ExpectedRepo) {
		return fmt.Errorf("certificate repository identity does not match %q", opts.ExpectedRepo)
	}
	if !matchesExpectedSignerWorkflow(leaf, opts.ExpectedSignerWorkflow, opts.ExpectedSourceRef) {
		return fmt.Errorf("certificate signer workflow does not match %q", opts.ExpectedSignerWorkflow)
	}
	if opts.ExpectedSourceSHA != "" {
		if err := verifyFulcioSourceSHA(leaf, opts.ExpectedSourceSHA); err != nil {
			return err
		}
	}
	if opts.ExpectedSourceRef != "" {
		srcRef := strings.TrimSpace(FindFulcioExtension(leaf.Extensions, OIDFulcioSourceRepoRefV2))
		if srcRef == "" {
			return fmt.Errorf("certificate missing required Fulcio V2 source repository ref extension (want %q)", opts.ExpectedSourceRef)
		}
		if !strings.EqualFold(srcRef, opts.ExpectedSourceRef) {
			return fmt.Errorf("certificate source repository ref %q does not match expected %q", srcRef, opts.ExpectedSourceRef)
		}
	}
	return nil
}

func verifyFulcioSourceSHA(leaf *x509.Certificate, expectedSourceSHA string) error {
	srcDigest := strings.TrimSpace(FindFulcioExtension(leaf.Extensions, OIDFulcioSourceRepoDigestV2))
	if srcDigest == "" {
		return fmt.Errorf("certificate missing required Fulcio V2 source repository digest extension (want %s)", expectedSourceSHA)
	}
	if !strings.EqualFold(srcDigest, expectedSourceSHA) {
		return fmt.Errorf("certificate source repository digest %q does not match expected %s", srcDigest, expectedSourceSHA)
	}
	signerDigest := strings.TrimSpace(FindFulcioExtension(leaf.Extensions, OIDFulcioBuildSignerDigestV2))
	if signerDigest == "" {
		return fmt.Errorf("certificate missing required Fulcio V2 build signer digest extension (want %s)", expectedSourceSHA)
	}
	if !strings.EqualFold(signerDigest, expectedSourceSHA) {
		return fmt.Errorf("certificate build signer digest %q does not match expected %s", signerDigest, expectedSourceSHA)
	}
	return nil
}

func matchesExpectedRepo(leaf *x509.Certificate, expectedRepo string) bool {
	if srcRepoURI := FindFulcioExtension(leaf.Extensions, OIDFulcioSourceRepoURIV2); srcRepoURI != "" {
		trimmed := strings.TrimRight(srcRepoURI, "/")
		return len(trimmed) == len(githubHTTPSPrefix)+len(expectedRepo) &&
			strings.EqualFold(trimmed[:len(githubHTTPSPrefix)], githubHTTPSPrefix) &&
			strings.EqualFold(trimmed[len(githubHTTPSPrefix):], expectedRepo)
	}
	if wfRepo := FindFulcioExtension(leaf.Extensions, OIDFulcioWorkflowRepoV1); wfRepo != "" {
		return strings.EqualFold(wfRepo, expectedRepo)
	}
	return false
}

func matchesExpectedSignerWorkflow(leaf *x509.Certificate, expectedSignerWorkflow, expectedSourceRef string) bool {
	wf := strings.TrimPrefix(expectedSignerWorkflow, "/")
	if signerURI := FindFulcioExtension(leaf.Extensions, OIDFulcioBuildSignerURIV2); signerURI != "" {
		return matchGitHubSignerURI(signerURI, wf, expectedSourceRef)
	}
	for _, u := range leaf.URIs {
		if matchGitHubSignerURI(u.String(), wf, expectedSourceRef) {
			return true
		}
	}
	return false
}

func matchGitHubSignerURI(uri, workflow, expectedSourceRef string) bool {
	if isASCII(uri) && isASCII(workflow) && isASCII(expectedSourceRef) {
		prefixLen := len(githubHTTPSPrefix) + len(workflow) + 1
		if expectedSourceRef != "" {
			if len(uri) != prefixLen+len(expectedSourceRef) {
				return false
			}
			return strings.EqualFold(uri[:len(githubHTTPSPrefix)], githubHTTPSPrefix) &&
				strings.EqualFold(uri[len(githubHTTPSPrefix):prefixLen-1], workflow) &&
				uri[prefixLen-1] == '@' &&
				strings.EqualFold(uri[prefixLen:], expectedSourceRef)
		}
		if len(uri) < prefixLen {
			return false
		}
		return strings.EqualFold(uri[:len(githubHTTPSPrefix)], githubHTTPSPrefix) &&
			strings.EqualFold(uri[len(githubHTTPSPrefix):prefixLen-1], workflow) &&
			uri[prefixLen-1] == '@'
	}
	wantPrefix := strings.ToLower(githubHTTPSPrefix + workflow + "@")
	low := strings.ToLower(uri)
	if expectedSourceRef != "" {
		return low == wantPrefix+strings.ToLower(expectedSourceRef)
	}
	return strings.HasPrefix(low, wantPrefix)
}

func isASCII(s string) bool {
	for i := range len(s) {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

// FindFulcioExtension returns the first decoded string value matching any of
// the supplied Fulcio X.509 extension OIDs.
func FindFulcioExtension(exts []pkix.Extension, oids ...asn1.ObjectIdentifier) string {
	for _, oid := range oids {
		oidLen := len(oid)
		for i := range exts {
			id := exts[i].Id
			if len(id) != oidLen {
				continue
			}
			if oidLen > 0 && id[oidLen-1] != oid[oidLen-1] {
				continue
			}
			if id.Equal(oid) {
				return decodeFulcioExtensionString(exts[i].Value)
			}
		}
	}
	return ""
}

func decodeFulcioExtensionString(raw []byte) string {
	if s, ok := decodeFastDERString(raw); ok {
		return s
	}
	var s string
	if rest, err := asn1.Unmarshal(raw, &s); err == nil && len(rest) == 0 {
		return s
	}
	return string(raw)
}

func decodeFastDERString(raw []byte) (string, bool) {
	if len(raw) < 2 {
		return "", false
	}
	tag := raw[0]
	if tag != asn1.TagUTF8String && tag != asn1.TagPrintableString && tag != asn1.TagIA5String {
		return "", false
	}
	content, ok := parseDERContent(raw)
	if !ok || !validateDERStringBytes(tag, content) {
		return "", false
	}
	return string(content), true
}

func parseDERContent(raw []byte) ([]byte, bool) {
	lenByte := raw[1]
	switch {
	case lenByte < 0x80:
		if len(raw) != 2+int(lenByte) {
			return nil, false
		}
		return raw[2:], true
	case lenByte == 0x81:
		if len(raw) < 3 || raw[2] < 0x80 || len(raw) != 3+int(raw[2]) {
			return nil, false
		}
		return raw[3:], true
	case lenByte == 0x82:
		if len(raw) < 4 {
			return nil, false
		}
		n := int(raw[2])<<8 | int(raw[3])
		if n < 256 || len(raw) != 4+n {
			return nil, false
		}
		return raw[4:], true
	default:
		return nil, false
	}
}

func validateDERStringBytes(tag byte, content []byte) bool {
	switch tag {
	case asn1.TagUTF8String:
		return utf8.Valid(content)
	case asn1.TagIA5String:
		return isASCIIBytes(content)
	case asn1.TagPrintableString:
		for _, b := range content {
			if !isASN1Printable(b) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func isASCIIBytes(b []byte) bool {
	for _, c := range b {
		if c >= 0x80 {
			return false
		}
	}
	return true
}

func isASN1Printable(b byte) bool {
	if (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') {
		return true
	}
	switch b {
	case ' ', '\'', '(', ')', '+', ',', '-', '.', '/', ':', '=', '?':
		return true
	default:
		return false
	}
}
