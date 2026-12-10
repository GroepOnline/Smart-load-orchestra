package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"
)

const directSourceQueueSchemaVersion = "ci03-direct-source-queue/v1"

// directSourceQueueEnvelope is the contract-only shape a future event-mesh
// queue consumer must receive before it may reuse edge-verified GitHub source
// events. Smart does not activate a queue consumer in this slice; the strict
// decoder exists so convergence cannot silently accept today's lossy envelope.
type directSourceQueueEnvelope struct {
	SchemaVersion    string `json:"schema_version"`
	EventID          string `json:"event_id"`
	IdempotencyKey   string `json:"idempotency_key"`
	Source           string `json:"source"`
	Timestamp        string `json:"timestamp"`
	EdgeVerification struct {
		HMACSHA256 string `json:"hmac_sha256"`
		RawSHA256  string `json:"raw_sha256"`
	} `json:"edge_verification"`
	RawArchive struct {
		Bucket string `json:"bucket"`
		Key    string `json:"key"`
		SHA256 string `json:"sha256"`
	} `json:"raw_archive"`
	Data json.RawMessage `json:"data"`
}

type directSourceQueueDataProbe struct {
	Event      string `json:"x_github_event"`
	DeliveryID string `json:"delivery_id"`
}

func decodeDirectSourceQueueEvent(raw []byte) (directTriggerEvent, error) {
	var envelope directSourceQueueEnvelope
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&envelope); err != nil {
		return directTriggerEvent{}, fmt.Errorf("parse direct source queue envelope: %w", err)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return directTriggerEvent{}, errors.New("direct source queue envelope must contain exactly one JSON document")
	}
	if err := validateDirectSourceQueueEnvelope(&envelope); err != nil {
		return directTriggerEvent{}, err
	}

	var probe directSourceQueueDataProbe
	if err := json.Unmarshal(envelope.Data, &probe); err != nil {
		return directTriggerEvent{}, fmt.Errorf("parse direct source queue data: %w", err)
	}
	if probe.Event == "" || probe.DeliveryID == "" {
		return directTriggerEvent{}, errors.New("direct source queue data requires x_github_event and delivery_id")
	}
	if probe.DeliveryID != envelope.EventID {
		return directTriggerEvent{}, errors.New("direct source queue data delivery_id must equal event_id")
	}
	return decodeDirectTriggerEvent(probe.Event, envelope.Data, envelope.EventID)
}

func validateDirectSourceQueueEnvelope(envelope *directSourceQueueEnvelope) error {
	if envelope.SchemaVersion != directSourceQueueSchemaVersion {
		return fmt.Errorf("direct source queue schema_version must be %q", directSourceQueueSchemaVersion)
	}
	if envelope.Source != "github" {
		return errors.New("direct source queue source must be github")
	}
	if !exactNonEmptyContractString(envelope.EventID) {
		return errors.New("direct source queue event_id must be the exact delivery id")
	}
	if envelope.IdempotencyKey != "github:"+envelope.EventID {
		return errors.New("direct source queue idempotency_key must be github:<event_id>")
	}
	if err := validateDirectSourceQueueTimestamp(envelope.Timestamp); err != nil {
		return err
	}
	if envelope.EdgeVerification.HMACSHA256 != "validated" {
		return errors.New("direct source queue edge_verification.hmac_sha256 must be validated")
	}
	if !validSHA256DigestString(envelope.EdgeVerification.RawSHA256) {
		return errors.New("direct source queue edge_verification.raw_sha256 must use sha256:<64 lowercase hex>")
	}
	if err := validateDirectSourceQueueArchive(envelope); err != nil {
		return err
	}
	if envelope.RawArchive.SHA256 != envelope.EdgeVerification.RawSHA256 {
		return errors.New("direct source queue raw_archive.sha256 must match edge_verification.raw_sha256")
	}
	return nil
}

func validateDirectSourceQueueTimestamp(value string) error {
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return errors.New("direct source queue timestamp must be RFC3339Nano")
	}
	if parsed.Location() != time.UTC {
		return errors.New("direct source queue timestamp must be UTC")
	}
	return nil
}

func validateDirectSourceQueueArchive(envelope *directSourceQueueEnvelope) error {
	if !exactNonEmptyContractString(envelope.RawArchive.Bucket) || !exactNonEmptyContractString(envelope.RawArchive.Key) {
		return errors.New("direct source queue raw_archive bucket/key are required")
	}
	if !validSHA256DigestString(envelope.RawArchive.SHA256) {
		return errors.New("direct source queue raw_archive.sha256 must use sha256:<64 lowercase hex>")
	}
	return nil
}
