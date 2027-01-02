package sigstoreverify

import (
	"github.com/sigstore/sigstore-go/pkg/bundle"
	"github.com/sigstore/sigstore-go/pkg/tlog"
	"github.com/sigstore/sigstore-go/pkg/verify"
)

// cachedSignedEntity wraps a single-use *bundle.Bundle during
// VerifyOfflineBundle so repeated calls from sigstore-go's verifier to
// VerificationContent (x509.ParseCertificate), TlogEntries, Timestamps,
// SignatureContent (base64 envelope encoding), and Version execute once.
type cachedSignedEntity struct {
	b *bundle.Bundle

	verContent     verify.VerificationContent
	verContentErr  error
	verContentDone bool

	tlogEntries     []*tlog.Entry
	tlogEntriesErr  error
	tlogEntriesDone bool

	timestamps     [][]byte
	timestampsErr  error
	timestampsDone bool

	sigContent     verify.SignatureContent
	sigContentErr  error
	sigContentDone bool

	version     string
	versionErr  error
	versionDone bool
}

var _ verify.SignedEntity = (*cachedSignedEntity)(nil)

func (e *cachedSignedEntity) HasInclusionPromise() bool {
	return e.b.HasInclusionPromise()
}

func (e *cachedSignedEntity) HasInclusionProof() bool {
	return e.b.HasInclusionProof()
}

func (e *cachedSignedEntity) VerificationContent() (verify.VerificationContent, error) {
	if !e.verContentDone {
		e.verContent, e.verContentErr = e.b.VerificationContent()
		e.verContentDone = true
	}
	return e.verContent, e.verContentErr
}

func (e *cachedSignedEntity) TlogEntries() ([]*tlog.Entry, error) {
	if !e.tlogEntriesDone {
		e.tlogEntries, e.tlogEntriesErr = e.b.TlogEntries()
		e.tlogEntriesDone = true
	}
	return e.tlogEntries, e.tlogEntriesErr
}

func (e *cachedSignedEntity) Timestamps() ([][]byte, error) {
	if !e.timestampsDone {
		e.timestamps, e.timestampsErr = e.b.Timestamps()
		e.timestampsDone = true
	}
	return e.timestamps, e.timestampsErr
}

func (e *cachedSignedEntity) SignatureContent() (verify.SignatureContent, error) {
	if !e.sigContentDone {
		sc, err := e.b.SignatureContent()
		if err == nil && sc != nil {
			sc = &cachedSignatureContent{inner: sc}
		}
		e.sigContent = sc
		e.sigContentErr = err
		e.sigContentDone = true
	}
	return e.sigContent, e.sigContentErr
}

func (e *cachedSignedEntity) Version() (string, error) {
	if !e.versionDone {
		e.version, e.versionErr = e.b.Version()
		e.versionDone = true
	}
	return e.version, e.versionErr
}

// cachedSignatureContent caches the decoded Signature() bytes on top of
// sigstore-go's Envelope/MessageSignature so repeated Signature() lookups
// inside tlog, TSA, and signature verification do not repeatedly base64-decode
// the DSSE signature.
type cachedSignatureContent struct {
	inner   verify.SignatureContent
	sig     []byte
	sigDone bool
}

func (c *cachedSignatureContent) Signature() []byte {
	if !c.sigDone {
		c.sig = c.inner.Signature()
		c.sigDone = true
	}
	return c.sig
}

func (c *cachedSignatureContent) EnvelopeContent() verify.EnvelopeContent {
	return c.inner.EnvelopeContent()
}

func (c *cachedSignatureContent) MessageSignatureContent() verify.MessageSignatureContent {
	return c.inner.MessageSignatureContent()
}
