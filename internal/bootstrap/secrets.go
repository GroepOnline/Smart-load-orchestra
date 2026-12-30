package bootstrap

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
)

var secretValuePatterns = []struct {
	name string
	re   *regexp.Regexp
}{
	{"private key", regexp.MustCompile(`-----BEGIN (?:RSA |EC |OPENSSH |PGP )?PRIVATE KEY-----`)},
	{"GitHub token", regexp.MustCompile(`(?:ghp|gho|ghu|ghs|ghr|github_pat)_[A-Za-z0-9_]{20,}`)},
	{"Slack token", regexp.MustCompile(`xox[baprs]-[A-Za-z0-9-]{10,}`)},
	{"AWS access key", regexp.MustCompile(`AKIA[0-9A-Z]{16}`)},
	{"JWT", regexp.MustCompile(`eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}`)},
}

func validateNoHardcodedSecrets(path string, raw []byte) error {
	var doc any
	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(&doc); err != nil {
		return nil //nolint:nilerr // non-JSON inputs are reported by the JSON parser
	}
	return scanJSONSecretValue(path, "$", doc)
}

func scanJSONSecretValue(path, jsonPath string, value any) error {
	switch typed := value.(type) {
	case map[string]any:
		for key, child := range typed {
			childPath := jsonPath + "." + key
			if sensitiveJSONKey(key) {
				if text, ok := child.(string); ok && text != "" {
					return fmt.Errorf("%s: hardcoded secret at %s; use a SecretRef", path, childPath)
				}
			}
			if err := scanJSONSecretValue(path, childPath, child); err != nil {
				return err
			}
		}
	case []any:
		for i, child := range typed {
			if err := scanJSONSecretValue(path, fmt.Sprintf("%s[%d]", jsonPath, i), child); err != nil {
				return err
			}
		}
	case string:
		for _, pattern := range secretValuePatterns {
			if pattern.re.MatchString(typed) {
				return fmt.Errorf("%s: hardcoded %s at %s; use a SecretRef", path, pattern.name, jsonPath)
			}
		}
	}
	return nil
}

func sensitiveJSONKey(key string) bool {
	normalized := strings.NewReplacer("_", "", "-", "").Replace(strings.ToLower(key))
	for _, sensitive := range []string{
		"password", "passphrase", "token", "accesstoken", "refreshtoken", "idtoken",
		"secret", "clientsecret", "apisecret", "apikey", "privatekey", "secretkey",
		"signingkey", "webhooksecret", "bearertoken", "authorization",
	} {
		if normalized == sensitive || strings.HasSuffix(normalized, sensitive) {
			return true
		}
	}
	return false
}
