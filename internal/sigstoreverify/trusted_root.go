package sigstoreverify

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/sigstore/sigstore-go/pkg/root"
)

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
	trimmed := bytes.TrimSpace(bytes.TrimPrefix(raw, []byte{0xEF, 0xBB, 0xBF}))
	if len(trimmed) == 0 {
		return nil, errors.New("trusted root material is empty")
	}
	if bytes.HasPrefix(trimmed, []byte("-----BEGIN ")) {
		return nil, errors.New("bare PEM trusted root files are not supported: Sigstore trusted root JSON with Rekor and/or TSA trust material is required")
	}
	rawDocs, err := decodeTrustedRootRawDocs(trimmed)
	if err != nil {
		return nil, fmt.Errorf("decode Sigstore trusted root JSON: %w", err)
	}
	if len(rawDocs) == 0 {
		return nil, errors.New("trusted root JSON contains no documents")
	}
	collection := make(root.TrustedMaterialCollection, 0, len(rawDocs))
	for i, doc := range rawDocs {
		tr, err := root.NewTrustedRootFromJSON(doc)
		if err != nil {
			return nil, fmt.Errorf("parse Sigstore trusted root document[%d]: %w", i, err)
		}
		collection = append(collection, tr)
	}
	if len(collection.FulcioCertificateAuthorities()) == 0 {
		return nil, errors.New("trusted root JSON has no certificateAuthorities")
	}
	if len(collection.RekorLogs()) == 0 && len(collection.TimestampingAuthorities()) == 0 {
		return nil, errors.New("trusted root JSON has neither Rekor transparency logs nor RFC 3161 timestamp authorities")
	}
	return collection, nil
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
	var docs []json.RawMessage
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
