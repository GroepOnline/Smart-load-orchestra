package domain

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

// fakeClock exercises the Clock port at call level.
type fakeClock struct{}

func (fakeClock) Now() time.Time { return t0 }

var (
	_ Clock              = fakeClock{}
	_ EntityStore        = fakeStore{}
	_ ExclusiveLeasePort = fakeExclusive{}
	_ SchemaValidator    = fakeValidator{}
	_ EventOutbox        = fakeOutbox{}
)

type fakeStore struct{}

func (fakeStore) Load(context.Context, EntityKind, string) (json.RawMessage, int64, error) {
	return nil, 0, errors.New("n/a")
}
func (fakeStore) LoadWithLifecycle(context.Context, EntityKind, string) (json.RawMessage, int64, string, error) {
	return nil, 0, "", errors.New("n/a")
}
func (fakeStore) LoadLifecycle(context.Context, EntityKind, string) (string, error) {
	return "", errors.New("n/a")
}
func (fakeStore) Create(context.Context, EntityKind, json.RawMessage) error { return nil }
func (fakeStore) Save(context.Context, EntityKind, json.RawMessage, int64) (int64, error) {
	return 0, nil
}
func (fakeStore) Remove(context.Context, EntityKind, string, int64) error { return nil }
func (fakeStore) Scan(context.Context, EntityKind, string, int) ([]json.RawMessage, string, error) {
	return nil, "", nil
}

type fakeExclusive struct{}

func (fakeExclusive) Acquire(context.Context, string, string, int64, time.Time) (bool, error) {
	return false, nil
}
func (fakeExclusive) AcquireNext(context.Context, string, string, time.Time) (int64, error) {
	return 0, nil
}
func (fakeExclusive) Renew(context.Context, string, string, int64, time.Time) error { return nil }
func (fakeExclusive) Release(context.Context, string, string, int64) error          { return nil }
func (fakeExclusive) ReapExpired(context.Context, time.Time, int64) (int64, error) {
	return 0, nil
}

type fakeValidator struct{}

func (fakeValidator) Validate(context.Context, EntityKind, json.RawMessage) error { return nil }

type fakeOutbox struct{}

func (fakeOutbox) Append(context.Context, Event) error { return nil }
func (fakeOutbox) Pending(context.Context, int64, string, int) ([]Event, error) {
	return nil, nil
}
func (fakeOutbox) Ack(context.Context, []string) error { return nil }

func TestPortsContractsUsable(t *testing.T) {
	ctx := context.Background()
	var outbox EventOutbox = fakeOutbox{}
	if err := outbox.Append(ctx, Event{Type: "x"}); err != nil {
		t.Fatal(err)
	}
	var clock Clock = fakeClock{}
	if !clock.Now().Equal(t0) {
		t.Fatal("clock")
	}
}
