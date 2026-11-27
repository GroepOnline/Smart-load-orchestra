package bootstrap

import (
	"bytes"
	"crypto/sha256"
	"io"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// fileMapping is the document name used in mapping-config error messages.
const fileMapping = "bootstrap-mapping.json"

// bytesReader wraps data for the JSON decoder helpers in this package.
func bytesReader(data []byte) io.Reader { return bytes.NewReader(data) }

// deterministicID derives a prefixed ULID from a natural key and a source
// timestamp. The 80 entropy bits are the SHA-256 of "<kind>\x00<natural key>",
// so repeated imports of identical sources mint identical ids without random
// entropy or wall-clock time.
func deterministicID(kind domain.EntityKind, naturalKey string, ms int64) (string, error) {
	sum := sha256.Sum256([]byte(string(kind) + "\x00" + naturalKey))
	var entropy [10]byte
	copy(entropy[:], sum[:10])
	u, err := domain.NewULID(ms, entropy)
	if err != nil {
		return "", importErr("ids", string(kind), naturalKey, "%v", err)
	}
	id := kind.Prefix() + "_" + u.String()
	if err := domain.ValidateEntityID(kind, id); err != nil {
		return "", importErr("ids", string(kind), naturalKey, "%v", err)
	}
	return id, nil
}

// unixMilliUTC validates the injected timestamp and converts it to epoch
// milliseconds. Bootstrap output must be reproducible, so the caller supplies
// the import time explicitly; zero or non-UTC values are rejected.
func unixMilliUTC(at time.Time) (int64, error) {
	if at.IsZero() {
		return 0, importErr("timestamp", "", "", "import timestamp must not be zero")
	}
	if _, offset := at.Zone(); offset != 0 {
		return 0, importErr("timestamp", "", "", "import timestamp must be UTC")
	}
	return at.UnixMilli(), nil
}
