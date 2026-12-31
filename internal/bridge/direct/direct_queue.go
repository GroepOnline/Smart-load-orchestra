package direct

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	"io"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const directSourceQueueSchemaVersion = "ci03-direct-source-queue/v1"

const cloudflareGitHubIngressSchema = "github-ingress-v1"

var GitHubDeliveryUUIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// directSourceQueueEnvelope is the strongest contract-only shape the explicit
// event-mesh archive consumer may receive: it carries independently verifiable
// raw-archive evidence for edge-verified GitHub source events. Smart does not
// activate a background queue consumer in this slice; dispatch-source-queue
// consumes one operator-supplied envelope fail-closed.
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

// cloudflareGitHubQueueEvent is the signed-edge source evidence emitted by the
// existing chefgroep-egress-dispatcher contract. It is deliberately distinct
// from the stronger raw-archive envelope above: the edge/queue path proves
// authentication by contract and Smart still re-reads current head/tree before
// admission and again before execution.
type cloudflareGitHubQueueEvent struct {
	EventID        string          `json:"event_id"`
	EventType      string          `json:"event_type"`
	OccurredAt     string          `json:"occurred_at"`
	Source         string          `json:"source"`
	SourceID       string          `json:"source_id"`
	IdempotencyKey string          `json:"idempotency_key"`
	CorrelationID  string          `json:"correlation_id"`
	Payload        json.RawMessage `json:"payload"`
	Tags           struct {
		Schema      string `json:"schema"`
		GitHubEvent string `json:"github_event"`
	} `json:"tags"`
}

type cloudflarePushPayload struct {
	Repository           string  `json:"repository"`
	RepositoryID         int64   `json:"repository_id"`
	RepositoryVisibility string  `json:"repository_visibility"`
	RepositoryPrivate    *bool   `json:"repository_private"`
	Ref                  string  `json:"ref"`
	AfterSHA             string  `json:"after_sha"`
	BeforeSHA            *string `json:"before_sha"`
	Forced               *bool   `json:"forced"`
	URL                  string  `json:"url"`
}

type cloudflarePullRequestPayload struct {
	Repository           string  `json:"repository"`
	RepositoryID         int64   `json:"repository_id"`
	RepositoryVisibility string  `json:"repository_visibility"`
	RepositoryPrivate    *bool   `json:"repository_private"`
	Number               int     `json:"number"`
	Action               string  `json:"action"`
	HeadSHA              string  `json:"head_sha"`
	BaseSHA              *string `json:"base_sha"`
	HeadRef              string  `json:"head_ref"`
	BaseRef              string  `json:"base_ref"`
	HeadRepoID           int64   `json:"head_repo_id"`
	BaseRepoID           int64   `json:"base_repo_id"`
	HeadRepoSameAsBase   *bool   `json:"head_repo_same_as_base"`
	Draft                *bool   `json:"draft"`
	Merged               *bool   `json:"merged"`
	MergeSHA             *string `json:"merge_sha"`
	URL                  string  `json:"url"`
}

func decodeOneDirectQueueJSON(raw []byte, out any, strict bool) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if strict {
		decoder.DisallowUnknownFields()
	}
	if err := decoder.Decode(out); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("direct source queue envelope must contain exactly one JSON document")
	}
	return nil
}

func LoadDirectSourceQueueEvent(path string, stdin io.Reader) (bridgepolicy.DirectTriggerEvent, error) {
	var reader io.Reader
	if path == "-" {
		reader = stdin
	} else {
		file, err := os.Open(path) //nolint:gosec // reads validated or operator-configured file path
		if err != nil {
			return bridgepolicy.DirectTriggerEvent{}, err
		}
		defer func() { _ = file.Close() }()
		reader = file
	}
	data, err := io.ReadAll(io.LimitReader(reader, bridgepolicy.MaxDiscoveryReportBytes+1))
	if err != nil {
		return bridgepolicy.DirectTriggerEvent{}, err
	}
	if len(data) == 0 || len(data) > bridgepolicy.MaxDiscoveryReportBytes {
		return bridgepolicy.DirectTriggerEvent{}, errors.New("direct source queue input is empty or exceeds the bounded input size")
	}
	return decodeDirectSourceQueueEvent(data)
}

func decodeDirectSourceQueueEvent(raw []byte) (bridgepolicy.DirectTriggerEvent, error) {
	var probe struct {
		SchemaVersion string `json:"schema_version"`
		EventType     string `json:"event_type"`
	}
	if err := decodeOneDirectQueueJSON(raw, &probe, false); err != nil {
		return bridgepolicy.DirectTriggerEvent{}, fmt.Errorf("parse direct source queue envelope: %w", err)
	}
	if probe.EventType != "" {
		return decodeCloudflareGitHubQueueEvent(raw)
	}
	return decodeRawArchiveDirectSourceQueueEvent(raw)
}

func decodeRawArchiveDirectSourceQueueEvent(raw []byte) (bridgepolicy.DirectTriggerEvent, error) {
	var envelope directSourceQueueEnvelope
	if err := decodeOneDirectQueueJSON(raw, &envelope, true); err != nil {
		return bridgepolicy.DirectTriggerEvent{}, fmt.Errorf("parse direct source queue envelope: %w", err)
	}
	if err := validateDirectSourceQueueEnvelope(&envelope); err != nil {
		return bridgepolicy.DirectTriggerEvent{}, err
	}

	var probe directSourceQueueDataProbe
	if err := json.Unmarshal(envelope.Data, &probe); err != nil {
		return bridgepolicy.DirectTriggerEvent{}, fmt.Errorf("parse direct source queue data: %w", err)
	}
	if probe.Event == "" || probe.DeliveryID == "" {
		return bridgepolicy.DirectTriggerEvent{}, errors.New("direct source queue data requires x_github_event and delivery_id")
	}
	if probe.DeliveryID != envelope.EventID {
		return bridgepolicy.DirectTriggerEvent{}, errors.New("direct source queue data delivery_id must equal event_id")
	}
	return decodeDirectTriggerEvent(probe.Event, envelope.Data, envelope.EventID)
}

func decodeCloudflareGitHubQueueEvent(raw []byte) (bridgepolicy.DirectTriggerEvent, error) {
	var event cloudflareGitHubQueueEvent
	if err := decodeOneDirectQueueJSON(raw, &event, true); err != nil {
		return bridgepolicy.DirectTriggerEvent{}, fmt.Errorf("parse cloudflare github ingress event: %w", err)
	}
	delivery, err := validateCloudflareGitHubQueueEnvelope(&event)
	if err != nil {
		return bridgepolicy.DirectTriggerEvent{}, err
	}
	if event.EventType == "github.pull_request_target" || event.Tags.GitHubEvent == "pull_request_target" {
		return bridgepolicy.DirectTriggerEvent{}, errors.New("pull_request_target is trusted-base evidence and never direct candidate execution")
	}
	var out bridgepolicy.DirectTriggerEvent
	switch {
	case event.EventType == "github.push" && event.Tags.GitHubEvent == "push":
		out, err = decodeCloudflarePushPayload(event.Payload, delivery)
	case event.EventType == "github.pull_request" && event.Tags.GitHubEvent == "pull_request":
		out, err = decodeCloudflarePullRequestPayload(event.Payload, delivery)
	default:
		return bridgepolicy.DirectTriggerEvent{}, fmt.Errorf("unsupported cloudflare github ingress event type %q/%q", event.EventType, event.Tags.GitHubEvent)
	}
	if err != nil {
		return out, err
	}
	if event.SourceID != out.Repo {
		return bridgepolicy.DirectTriggerEvent{}, errors.New("cloudflare github ingress source_id must equal payload repository")
	}
	expectedCorrelation := out.HeadSHA
	if out.Event == "pull_request" {
		expectedCorrelation = fmt.Sprintf("%s#%d", out.Repo, out.PullNumber)
	}
	if event.CorrelationID != expectedCorrelation {
		return bridgepolicy.DirectTriggerEvent{}, errors.New("cloudflare github ingress correlation_id does not match source evidence")
	}
	return out, nil
}

func validateCloudflareGitHubQueueEnvelope(event *cloudflareGitHubQueueEvent) (string, error) {
	if event.Tags.Schema != cloudflareGitHubIngressSchema {
		return "", fmt.Errorf("cloudflare github ingress tags.schema must be %q", cloudflareGitHubIngressSchema)
	}
	if event.Source != "github-webhook" {
		return "", errors.New("cloudflare github ingress source must be github-webhook")
	}
	if !bridgepolicy.ExactNonEmptyContractString(event.SourceID) {
		return "", errors.New("cloudflare github ingress source_id is required")
	}
	if !bridgepolicy.ExactNonEmptyContractString(event.CorrelationID) {
		return "", errors.New("cloudflare github ingress correlation_id is required")
	}
	if len(event.Payload) == 0 || string(event.Payload) == "null" {
		return "", errors.New("cloudflare github ingress payload is required")
	}
	if err := validateDirectSourceQueueTimestamp(event.OccurredAt); err != nil {
		return "", err
	}
	const eventPrefix = "evt-gh-"
	if !strings.HasPrefix(event.EventID, eventPrefix) {
		return "", errors.New("cloudflare github ingress event_id must use evt-gh-<delivery>")
	}
	delivery := strings.TrimPrefix(event.EventID, eventPrefix)
	if !GitHubDeliveryUUIDPattern.MatchString(delivery) {
		return "", errors.New("cloudflare github ingress delivery id must be exact lowercase uuid provenance")
	}
	if event.IdempotencyKey != "github:"+delivery {
		return "", errors.New("cloudflare github ingress idempotency_key must be github:<delivery>")
	}
	return delivery, nil
}

func decodeCloudflarePayload(raw json.RawMessage, out any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(out); err != nil {
		return fmt.Errorf("parse cloudflare github ingress payload: %w", err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("cloudflare github ingress payload must contain exactly one JSON document")
	}
	return nil
}

func decodeCloudflarePushPayload(raw json.RawMessage, delivery string) (bridgepolicy.DirectTriggerEvent, error) {
	var payload cloudflarePushPayload
	event := bridgepolicy.DirectTriggerEvent{Event: "push", DeliveryID: delivery}
	if err := decodeCloudflarePayload(raw, &payload); err != nil {
		return event, err
	}
	if err := validateCloudflareRepository(payload.Repository); err != nil {
		return event, err
	}
	if err := setCloudflareRepositoryMetadata(&event, payload.RepositoryID, payload.RepositoryVisibility, payload.RepositoryPrivate); err != nil {
		return event, err
	}
	event.Repo = payload.Repository
	event.Ref = payload.Ref
	if !bridgepolicy.ExactNonEmptyContractString(event.Ref) || !strings.HasPrefix(event.Ref, "refs/heads/") || !domain.ValidFreshnessRef(event.Ref) {
		return event, errors.New("cloudflare push ref must be a conservative exact refs/heads branch ref")
	}
	event.FreshnessRef = event.Ref
	if payload.BeforeSHA == nil || !bridgepolicy.ValidBridgeGitSHA(*payload.BeforeSHA) {
		return event, errors.New("cloudflare push before_sha must be exact lowercase SHA provenance")
	}
	event.Before = *payload.BeforeSHA
	if payload.Forced == nil {
		return event, errors.New("cloudflare push forced boolean provenance is required")
	}
	event.Forced = *payload.Forced
	event.HeadSHA = payload.AfterSHA
	if !bridgepolicy.ValidNonZeroBridgeGitSHA(event.HeadSHA) {
		return event, errors.New("cloudflare push after_sha must be a non-zero lowercase 40-character hex SHA")
	}
	if payload.URL != "https://github.com/"+payload.Repository+"/commit/"+payload.AfterSHA {
		return event, errors.New("cloudflare push url must match exact repository/head evidence")
	}
	return event, nil
}

func decodeCloudflarePullRequestPayload(raw json.RawMessage, delivery string) (bridgepolicy.DirectTriggerEvent, error) {
	var payload cloudflarePullRequestPayload
	event := bridgepolicy.DirectTriggerEvent{Event: "pull_request", DeliveryID: delivery}
	if err := decodeCloudflarePayload(raw, &payload); err != nil {
		return event, err
	}
	if err := validateCloudflareRepository(payload.Repository); err != nil {
		return event, err
	}
	if err := setCloudflareRepositoryMetadata(&event, payload.RepositoryID, payload.RepositoryVisibility, payload.RepositoryPrivate); err != nil {
		return event, err
	}
	event.Repo = payload.Repository
	if payload.Number <= 0 {
		return event, errors.New("cloudflare pull_request number must be positive exact event provenance")
	}
	event.PullNumber = payload.Number
	if payload.Draft == nil || payload.Merged == nil {
		return event, errors.New("cloudflare pull_request draft/merged boolean provenance is required")
	}
	event.Draft = payload.Draft
	event.Merged = *payload.Merged
	if !bridgepolicy.ExactNonEmptyContractString(payload.Action) {
		return event, errors.New("cloudflare pull_request action must be exact event provenance")
	}
	event.Action = payload.Action
	// github-ingress-v1 emits pull_request edited only after the edge validates
	// an exact changes.base retarget. The normalized payload intentionally does
	// not duplicate that metadata; its presence is the validated retarget signal.
	event.BaseRetarget = payload.Action == "edited"
	if err := validateCloudflarePullRequestLifecycle(&payload); err != nil {
		return event, err
	}
	if err := validateCloudflarePullRequestIdentity(&payload); err != nil {
		return event, err
	}
	event.Ref = payload.HeadRef
	event.BaseRef = payload.BaseRef
	if payload.BaseSHA != nil {
		event.BaseSHA = *payload.BaseSHA
	}
	event.FreshnessRef = "refs/heads/" + event.Ref
	event.HeadSHA = payload.HeadSHA
	if payload.URL != fmt.Sprintf("https://github.com/%s/pull/%d", payload.Repository, payload.Number) {
		return event, errors.New("cloudflare pull_request url must match exact repository/number evidence")
	}
	return event, nil
}

func validateCloudflareRepositoryMetadata(id int64, visibility string, private *bool) error {
	if id <= 0 {
		return errors.New("cloudflare repository_id must be positive exact repository provenance")
	}
	switch visibility {
	case "public", "private", "internal":
	default:
		return errors.New("cloudflare repository_visibility must be exact public/private/internal provenance")
	}
	if private == nil {
		return errors.New("cloudflare repository_private boolean provenance is required")
	}
	if (visibility == "public") == *private {
		return errors.New("cloudflare repository visibility/privacy metadata is internally inconsistent")
	}
	return nil
}

func setCloudflareRepositoryMetadata(event *bridgepolicy.DirectTriggerEvent, id int64, visibility string, private *bool) error {
	if err := validateCloudflareRepositoryMetadata(id, visibility, private); err != nil {
		return err
	}
	event.RepositoryID = id
	event.RepositoryVisibility = visibility
	event.RepositoryPrivate = *private
	return nil
}

func validateCloudflareRepository(repository string) error {
	if _, _, err := bridgepolicy.SplitGitHubRepo(repository); err != nil {
		return err
	}
	return nil
}

func validateCloudflarePullRequestLifecycle(payload *cloudflarePullRequestPayload) error {
	if payload.Draft == nil || payload.Merged == nil {
		return errors.New("cloudflare pull_request draft/merged boolean provenance is required")
	}
	if payload.Action == "ready_for_review" && *payload.Draft {
		return errors.New("cloudflare pull_request ready_for_review action conflicts with draft state")
	}
	if payload.Action == "converted_to_draft" && !*payload.Draft {
		return errors.New("cloudflare pull_request converted_to_draft action conflicts with non-draft state")
	}
	if *payload.Merged && payload.Action != "closed" {
		return errors.New("cloudflare pull_request merged evidence conflicts with non-closed action")
	}
	return nil
}

func validateCloudflarePullRequestIdentity(payload *cloudflarePullRequestPayload) error {
	if err := validateCloudflarePullRequestRefs(payload); err != nil {
		return err
	}
	if err := validateCloudflarePullRequestRepoIdentity(payload); err != nil {
		return err
	}
	return validateCloudflarePullRequestSHAs(payload)
}

func validateCloudflarePullRequestRefs(payload *cloudflarePullRequestPayload) error {
	if !bridgepolicy.ExactNonEmptyContractString(payload.HeadRef) || len(payload.HeadRef) > 256 || strings.HasPrefix(payload.HeadRef, "refs/") {
		return errors.New("cloudflare pull_request head_ref must be exact branch-name provenance")
	}
	if !bridgepolicy.ExactNonEmptyContractString(payload.BaseRef) || len(payload.BaseRef) > 256 {
		return errors.New("cloudflare pull_request base_ref must be exact branch-name provenance")
	}
	if !domain.ValidFreshnessRef("refs/heads/" + payload.HeadRef) {
		return errors.New("cloudflare pull_request head_ref must form a conservative exact branch freshness ref")
	}
	return nil
}

func validateCloudflarePullRequestRepoIdentity(payload *cloudflarePullRequestPayload) error {
	if payload.HeadRepoID <= 0 || payload.BaseRepoID <= 0 {
		return errors.New("cloudflare pull_request head/base repository ids must be positive exact provenance")
	}
	if payload.HeadRepoSameAsBase == nil || *payload.HeadRepoSameAsBase != (payload.HeadRepoID == payload.BaseRepoID) {
		return errors.New("cloudflare pull_request repository id equality evidence is inconsistent")
	}
	if !*payload.HeadRepoSameAsBase {
		return errors.New("cloudflare pull_request fork or cross-repository head is blocked")
	}
	if payload.HeadRepoID != payload.RepositoryID || payload.BaseRepoID != payload.RepositoryID {
		return errors.New("cloudflare pull_request same-repository head/base ids must equal repository_id")
	}
	return nil
}

func validateCloudflarePullRequestSHAs(payload *cloudflarePullRequestPayload) error {
	if !bridgepolicy.ValidNonZeroBridgeGitSHA(payload.HeadSHA) {
		return errors.New("cloudflare pull_request head_sha must be a non-zero lowercase 40-character hex SHA")
	}
	if payload.BaseSHA == nil || !bridgepolicy.ValidNonZeroBridgeGitSHA(*payload.BaseSHA) {
		return errors.New("cloudflare pull_request base_sha must be exact nonzero lowercase SHA provenance")
	}
	if payload.MergeSHA != nil && !bridgepolicy.ValidNonZeroBridgeGitSHA(*payload.MergeSHA) {
		return errors.New("cloudflare pull_request merge_sha must be exact lowercase SHA provenance when present")
	}
	return nil
}

func validateDirectSourceQueueEnvelope(envelope *directSourceQueueEnvelope) error {
	if envelope.SchemaVersion != directSourceQueueSchemaVersion {
		return fmt.Errorf("direct source queue schema_version must be %q", directSourceQueueSchemaVersion)
	}
	if envelope.Source != "github" {
		return errors.New("direct source queue source must be github")
	}
	if !bridgepolicy.ExactNonEmptyContractString(envelope.EventID) {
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
	if !bridgepolicy.ValidSHA256DigestString(envelope.EdgeVerification.RawSHA256) {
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
	if !bridgepolicy.ExactNonEmptyContractString(envelope.RawArchive.Bucket) || !bridgepolicy.ExactNonEmptyContractString(envelope.RawArchive.Key) {
		return errors.New("direct source queue raw_archive bucket/key are required")
	}
	if !bridgepolicy.ValidSHA256DigestString(envelope.RawArchive.SHA256) {
		return errors.New("direct source queue raw_archive.sha256 must use sha256:<64 lowercase hex>")
	}
	return nil
}
