package domain

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func addField(name string, v any) UpgradeFunc {
	return func(p json.RawMessage) (json.RawMessage, error) {
		var doc map[string]any
		if err := json.Unmarshal(p, &doc); err != nil {
			return nil, err
		}
		doc[name] = v
		return json.Marshal(doc)
	}
}

func TestUpgraderRegisterErrors(t *testing.T) {
	u := NewEntityUpgrader()
	if err := u.Register("bogus", "1.0", "2.0", addField("x", 1)); !errors.Is(err, ErrUnknownEntityKind) {
		t.Fatalf("kind: %v", err)
	}
	if err := u.Register(KindJob, "1.0", "2.0", nil); err == nil {
		t.Fatal("nil fn accepted")
	}
	if err := u.Register(KindJob, "2.0", "1.0", addField("x", 1)); !errors.Is(err, ErrDowngrade) {
		t.Fatalf("downgrade edge: %v", err)
	}
	if err := u.Register(KindJob, "1.0", "1.0", addField("x", 1)); !errors.Is(err, ErrDowngrade) {
		t.Fatalf("same-version edge: %v", err)
	}
	if err := u.Register(KindJob, "bad", "2.0", addField("x", 1)); !errors.Is(err, ErrSchemaVersion) {
		t.Fatalf("bad version: %v", err)
	}
	if err := u.Register(KindJob, "1.0", "2.0", addField("x", 1)); err != nil {
		t.Fatal(err)
	}
	if err := u.Register(KindJob, "1.0", "3.0", addField("x", 1)); err == nil {
		t.Fatal("duplicate edge accepted")
	}
}

func TestUpgraderChainsSteps(t *testing.T) {
	u := NewEntityUpgrader()
	if err := u.Register(KindJob, "1.0", "2.0", addField("v2_field", "new")); err != nil {
		t.Fatal(err)
	}
	if err := u.Register(KindJob, "2.0", "3.0", addField("v3_field", true)); err != nil {
		t.Fatal(err)
	}
	out, err := u.Upgrade(KindJob, "3.0", json.RawMessage(`{"schema_version":"1.0","id":"j1"}`))
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(out, &doc); err != nil {
		t.Fatal(err)
	}
	if doc["schema_version"] != "3.0" || doc["v2_field"] != "new" || doc["v3_field"] != true {
		t.Fatalf("bad upgrade result: %s", out)
	}
	// Same version is a no-op.
	in := json.RawMessage(`{"schema_version":"3.0"}`)
	out, err = u.Upgrade(KindJob, "3.0", in)
	if err != nil || string(out) != string(in) {
		t.Fatalf("no-op: %v %s", err, out)
	}
	// Intermediate target.
	out, err = u.Upgrade(KindJob, "2.0", json.RawMessage(`{"schema_version":"1.0"}`))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), `"schema_version":"2.0"`) {
		t.Fatalf("intermediate: %s", out)
	}
}

func TestUpgradePreservesLargeIntegers(t *testing.T) {
	u := NewEntityUpgrader()
	if err := u.Register(KindJob, "1.0", "2.0", func(payload json.RawMessage) (json.RawMessage, error) {
		return payload, nil
	}); err != nil {
		t.Fatal(err)
	}
	out, err := u.Upgrade(KindJob, "2.0", json.RawMessage(`{"schema_version":"1.0","sequence":9007199254740993}`))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), `"sequence":9007199254740993`) {
		t.Fatalf("64-bit value lost precision: %s", out)
	}
}

func TestUpgraderErrorPaths(t *testing.T) {
	u := NewEntityUpgrader()
	if err := u.Register(KindJob, "1.0", "2.0", addField("x", 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := u.Upgrade("bogus", "2.0", json.RawMessage(`{}`)); !errors.Is(err, ErrUnknownEntityKind) {
		t.Fatalf("kind: %v", err)
	}
	if _, err := u.Upgrade(KindJob, "2.0", json.RawMessage(`{"id":"x"}`)); !errors.Is(err, ErrSchemaVersion) {
		t.Fatalf("missing version: %v", err)
	}
	if _, err := u.Upgrade(KindJob, "2.0", json.RawMessage(`{`)); !errors.Is(err, ErrSchemaVersion) {
		t.Fatalf("bad json: %v", err)
	}
	if _, err := u.Upgrade(KindJob, "2.0", json.RawMessage(`{"schema_version":"z"}`)); !errors.Is(err, ErrSchemaVersion) {
		t.Fatalf("bad version: %v", err)
	}
	if _, err := u.Upgrade(KindJob, "1.0", json.RawMessage(`{"schema_version":"2.0"}`)); !errors.Is(err, ErrDowngrade) {
		t.Fatalf("downgrade: %v", err)
	}
	if _, err := u.Upgrade(KindJob, "9.0", json.RawMessage(`{"schema_version":"2.0"}`)); !errors.Is(err, ErrNoUpgradePath) {
		t.Fatalf("missing path: %v", err)
	}
	// Transform error propagates.
	u2 := NewEntityUpgrader()
	if err := u2.Register(KindJob, "1.0", "2.0", func(json.RawMessage) (json.RawMessage, error) {
		return nil, errors.New("boom")
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := u2.Upgrade(KindJob, "2.0", json.RawMessage(`{"schema_version":"1.0"}`)); err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("transform error: %v", err)
	}
	// Transform producing invalid JSON fails at the stamp step.
	u3 := NewEntityUpgrader()
	if err := u3.Register(KindJob, "1.0", "2.0", func(json.RawMessage) (json.RawMessage, error) {
		return json.RawMessage(`{`), nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := u3.Upgrade(KindJob, "2.0", json.RawMessage(`{"schema_version":"1.0"}`)); err == nil {
		t.Fatal("bad JSON output accepted")
	}
	// Cycle protection: inject a back-edge directly (same-package test seam).
	u4 := NewEntityUpgrader()
	u4.steps[KindJob] = map[SchemaVersion]upgradeStep{
		"1.0": {to: "2.0", fn: addField("x", 1)},
		"2.0": {to: "1.5", fn: addField("y", 2)},
		"1.5": {to: "1.0", fn: addField("z", 3)},
	}
	if _, err := u4.Upgrade(KindJob, "3.0", json.RawMessage(`{"schema_version":"1.0"}`)); !errors.Is(err, ErrUpgradeCycle) {
		t.Fatalf("cycle: %v", err)
	}
}

func TestUpgradeVersionAliasesAndRawValues(t *testing.T) {
	u := NewEntityUpgrader()
	calls := 0
	transform := func(p json.RawMessage) (json.RawMessage, error) { calls++; return p, nil }
	if err := u.Register(KindJob, "1", "2", transform); err != nil {
		t.Fatal(err)
	}
	if err := u.Register(KindJob, "1.0", "3", transform); err == nil {
		t.Fatal("duplicate alias accepted")
	}
	in := json.RawMessage(`{"schema_version":"1.0","n":9223372036854775807}`)
	if _, err := u.Upgrade(KindJob, "1.1", in); !errors.Is(err, ErrNoUpgradePath) || calls != 0 {
		t.Fatalf("overshooting edge: calls=%d err=%v", calls, err)
	}
	out, err := u.Upgrade(KindJob, "2.0", in)
	if err != nil || string(out) != `{"n":9223372036854775807,"schema_version":"2.0"}` {
		t.Fatalf("upgrade: %s %v", out, err)
	}
	if err := u.Register(KindJob, "2.0", "3.0", func(json.RawMessage) (json.RawMessage, error) {
		return json.RawMessage("null"), nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := u.Upgrade(KindJob, "3", in); err == nil {
		t.Fatal("null transform accepted")
	}
}
