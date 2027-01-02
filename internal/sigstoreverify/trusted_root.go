package sigstoreverify

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"sync/atomic"

	"github.com/sigstore/sigstore-go/pkg/root"
	"github.com/sigstore/sigstore-go/pkg/verify"
)

var (
	utf8BOM   = []byte{0xEF, 0xBB, 0xBF}
	pemPrefix = []byte("-----BEGIN ")
)

// indexedTrustedMaterial wraps one or more parsed Sigstore trusted roots with
// pre-merged O(1) lookup structures and lazily cached stateless verifiers so
// VerifyOfflineBundle avoids per-call slice/map copying and verifier setup.
type indexedTrustedMaterial struct {
	sources    root.TrustedMaterial
	fulcioCAs  []root.CertificateAuthority
	rekorLogs  map[string]*root.TransparencyLog
	ctLogs     map[string]*root.TransparencyLog
	tsas       []root.TimestampingAuthority
	tlogOnly   atomic.Pointer[verify.Verifier]
	tsaOnly    atomic.Pointer[verify.Verifier]
	tlogAndTSA atomic.Pointer[verify.Verifier]
}

func (m *indexedTrustedMaterial) TimestampingAuthorities() []root.TimestampingAuthority {
	return m.tsas
}

func (m *indexedTrustedMaterial) FulcioCertificateAuthorities() []root.CertificateAuthority {
	return m.fulcioCAs
}

func (m *indexedTrustedMaterial) RekorLogs() map[string]*root.TransparencyLog {
	return m.rekorLogs
}

func (m *indexedTrustedMaterial) CTLogs() map[string]*root.TransparencyLog {
	return m.ctLogs
}

func (m *indexedTrustedMaterial) PublicKeyVerifier(keyID string) (root.TimeConstrainedVerifier, error) {
	return m.sources.PublicKeyVerifier(keyID)
}

func (m *indexedTrustedMaterial) PublicKeyVerifiers() []root.TimeConstrainedVerifier {
	return m.sources.PublicKeyVerifiers()
}

func (m *indexedTrustedMaterial) verifierFor(hasTlog, hasTSA bool) (*verify.Verifier, error) {
	var slot *atomic.Pointer[verify.Verifier]
	switch {
	case hasTlog && hasTSA:
		slot = &m.tlogAndTSA
	case hasTlog:
		slot = &m.tlogOnly
	case hasTSA:
		slot = &m.tsaOnly
	default:
		return nil, errors.New("bundle has neither transparency log entries nor RFC 3161 timestamps")
	}
	if v := slot.Load(); v != nil {
		return v, nil
	}
	v, err := verify.NewVerifier(m, verifierOptionsForFlags(hasTlog, hasTSA)...)
	if err != nil {
		return nil, fmt.Errorf("create Sigstore verifier: %w", err)
	}
	slot.Store(v)
	return v, nil
}

func newIndexedTrustedMaterial(sources root.TrustedMaterial, fulcioCAs []root.CertificateAuthority, rekorLogs, ctLogs map[string]*root.TransparencyLog, tsas []root.TimestampingAuthority) *indexedTrustedMaterial {
	return &indexedTrustedMaterial{
		sources:   sources,
		fulcioCAs: fulcioCAs,
		rekorLogs: rekorLogs,
		ctLogs:    ctLogs,
		tsas:      tsas,
	}
}

// LoadTrustedRootFile reads and parses a local Sigstore trusted root JSON file
// without performing any network calls.
func LoadTrustedRootFile(path string) (root.TrustedMaterial, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // operator-configured local trusted root file path
	if err != nil {
		return nil, fmt.Errorf("read trusted root file %q: %w", path, err)
	}
	return ParseTrustedRootJSON(raw)
}

// ParseTrustedRootJSON decodes one or more Sigstore trusted root JSON
// documents (single object, NDJSON stream, or JSON array) into offline
// TrustedMaterial containing at least one Fulcio CA and at least one Rekor
// transparency log or RFC 3161 timestamp authority.
func ParseTrustedRootJSON(raw []byte) (root.TrustedMaterial, error) {
	trimmed := bytes.TrimSpace(bytes.TrimPrefix(raw, utf8BOM))
	if len(trimmed) == 0 {
		return nil, errors.New("trusted root material is empty")
	}
	if bytes.HasPrefix(trimmed, pemPrefix) {
		return nil, errors.New("bare PEM trusted root files are not supported: Sigstore trusted root JSON with Rekor and/or TSA trust material is required")
	}
	// Fast path: zero-copy split of one or more top-level JSON objects (single
	// document, NDJSON stream, or JSON array of objects) avoids json.NewDecoder
	// buffer growth and json.RawMessage byte copies.
	if trimmed[0] == '{' || (trimmed[0] == '[' && trimmed[len(trimmed)-1] == ']') {
		var (
			docs [][]byte
			ok   bool
		)
		if trimmed[0] == '{' {
			docs, ok = splitTopLevelJSONObjects(trimmed, false)
		} else {
			docs, ok = splitTopLevelJSONObjects(trimmed[1:len(trimmed)-1], true)
		}
		if ok {
			if len(docs) == 1 {
				tr, err := root.NewTrustedRootFromJSON(docs[0])
				if err != nil {
					return nil, fmt.Errorf("parse Sigstore trusted root document[0]: %w", err)
				}
				return finalizeSingleTrustedRoot(tr)
			}
			return finalizeMultiTrustedRootsBytes(docs)
		}
	}

	rawDocs, err := decodeTrustedRootRawDocs(trimmed)
	if err != nil {
		return nil, fmt.Errorf("decode Sigstore trusted root JSON: %w", err)
	}
	if len(rawDocs) == 0 {
		return nil, errors.New("trusted root JSON contains no documents")
	}
	if len(rawDocs) == 1 {
		tr, err := root.NewTrustedRootFromJSON(rawDocs[0])
		if err != nil {
			return nil, fmt.Errorf("parse Sigstore trusted root document[0]: %w", err)
		}
		return finalizeSingleTrustedRoot(tr)
	}
	docs := make([][]byte, len(rawDocs))
	for i := range rawDocs {
		docs[i] = rawDocs[i]
	}
	return finalizeMultiTrustedRootsBytes(docs)
}

type jsonObjectSplitter struct {
	commaSeparated bool
	docs           [][]byte
	depth          int
	start          int
	inString       bool
	escaped        bool
	expectComma    bool
	expectObj      bool
}

func splitTopLevelJSONObjects(data []byte, commaSeparated bool) ([][]byte, bool) {
	s := jsonObjectSplitter{commaSeparated: commaSeparated}
	for i, b := range data {
		if !s.step(i, b, data) {
			return nil, false
		}
	}
	if s.depth != 0 || s.inString || s.expectObj || len(s.docs) == 0 {
		return nil, false
	}
	return s.docs, true
}

func (s *jsonObjectSplitter) step(i int, b byte, data []byte) bool {
	if s.inString {
		s.stepString(b)
		return true
	}
	switch b {
	case '"':
		if s.depth == 0 {
			return false
		}
		s.inString = true
		return true
	case '{':
		return s.openBrace(i)
	case '}':
		return s.closeBrace(i, data)
	case ',':
		return s.handleComma()
	case ' ', '\t', '\r', '\n':
		return true
	default:
		return s.depth != 0
	}
}

func (s *jsonObjectSplitter) stepString(b byte) {
	if s.escaped {
		s.escaped = false
		return
	}
	switch b {
	case '\\':
		s.escaped = true
	case '"':
		s.inString = false
	}
}

func (s *jsonObjectSplitter) openBrace(i int) bool {
	if s.depth == 0 {
		if s.expectComma {
			return false
		}
		s.start = i
		s.expectObj = false
	}
	s.depth++
	return true
}

func (s *jsonObjectSplitter) closeBrace(i int, data []byte) bool {
	if s.depth == 0 {
		return false
	}
	s.depth--
	if s.depth == 0 {
		s.docs = append(s.docs, data[s.start:i+1])
		if s.commaSeparated {
			s.expectComma = true
		}
	}
	return true
}

func (s *jsonObjectSplitter) handleComma() bool {
	if s.depth != 0 {
		return true
	}
	if !s.commaSeparated || !s.expectComma {
		return false
	}
	s.expectComma = false
	s.expectObj = true
	return true
}

func finalizeSingleTrustedRoot(tr *root.TrustedRoot) (root.TrustedMaterial, error) {
	fulcioCAs := tr.FulcioCertificateAuthorities()
	if len(fulcioCAs) == 0 {
		return nil, errors.New("trusted root JSON has no certificateAuthorities")
	}
	rekorLogs := tr.RekorLogs()
	tsas := tr.TimestampingAuthorities()
	if len(rekorLogs) == 0 && len(tsas) == 0 {
		return nil, errors.New("trusted root JSON has neither Rekor transparency logs nor RFC 3161 timestamp authorities")
	}
	return newIndexedTrustedMaterial(tr, fulcioCAs, rekorLogs, tr.CTLogs(), tsas), nil
}

func finalizeMultiTrustedRootsBytes(rawDocs [][]byte) (root.TrustedMaterial, error) {
	collection := make(root.TrustedMaterialCollection, 0, len(rawDocs))
	fulcioCAs := make([]root.CertificateAuthority, 0, len(rawDocs))
	tsas := make([]root.TimestampingAuthority, 0, len(rawDocs))
	var (
		rekorLogs map[string]*root.TransparencyLog
		ctLogs    map[string]*root.TransparencyLog
	)
	for i, doc := range rawDocs {
		tr, err := root.NewTrustedRootFromJSON(doc)
		if err != nil {
			return nil, fmt.Errorf("parse Sigstore trusted root document[%d]: %w", i, err)
		}
		collection = append(collection, tr)
		fulcioCAs = append(fulcioCAs, tr.FulcioCertificateAuthorities()...)
		tsas = append(tsas, tr.TimestampingAuthorities()...)
		if logs := tr.RekorLogs(); len(logs) > 0 {
			if rekorLogs == nil {
				rekorLogs = make(map[string]*root.TransparencyLog, len(logs))
			}
			maps.Copy(rekorLogs, logs)
		}
		if logs := tr.CTLogs(); len(logs) > 0 {
			if ctLogs == nil {
				ctLogs = make(map[string]*root.TransparencyLog, len(logs))
			}
			maps.Copy(ctLogs, logs)
		}
	}
	if len(fulcioCAs) == 0 {
		return nil, errors.New("trusted root JSON has no certificateAuthorities")
	}
	if len(rekorLogs) == 0 && len(tsas) == 0 {
		return nil, errors.New("trusted root JSON has neither Rekor transparency logs nor RFC 3161 timestamp authorities")
	}
	if rekorLogs == nil {
		rekorLogs = map[string]*root.TransparencyLog{}
	}
	if ctLogs == nil {
		ctLogs = map[string]*root.TransparencyLog{}
	}
	return newIndexedTrustedMaterial(collection, fulcioCAs, rekorLogs, ctLogs, tsas), nil
}

func decodeTrustedRootRawDocs(trimmed []byte) ([]json.RawMessage, error) {
	if trimmed[0] == '[' {
		var docs []json.RawMessage
		if err := json.Unmarshal(trimmed, &docs); err != nil {
			return nil, err
		}
		return docs, nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	docs := make([]json.RawMessage, 0, 2)
	for {
		var doc json.RawMessage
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
