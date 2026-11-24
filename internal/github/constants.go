package github

// Class-A protocol constants for the GitHub bridge (SPEC v2.4 section 3).
// TestZeroHardcodeCompliance requires source/checked attribution on every
// const in this package; runner labels and other policy values are never
// constants here (Class C data arrives via configuration).

// Checks API output field limits.
const (
	// MaxCheckRunTextBytes bounds check-run output.text to 65,000 bytes,
	// below GitHub's documented 65,535-character field limit; truncation
	// happens on a UTF-8 rune boundary so the payload stays valid.
	// source: https://docs.github.com/en/rest/checks/runs
	// checked: 2026-11-24
	MaxCheckRunTextBytes = 65000

	// MaxAnnotationsPerRequest is the maximum number of annotations the
	// Checks API accepts per request; larger lists are appended through
	// sequential update calls.
	// source: https://docs.github.com/en/rest/checks/runs#update-a-check-run
	// checked: 2026-11-24
	MaxAnnotationsPerRequest = 50

	// MaxWebhookBodyBytes bounds the pre-authentication webhook body read
	// to GitHub's documented 25 MB webhook delivery payload ceiling; the
	// bridge rejects larger bodies before any signature work.
	// source: https://docs.github.com/en/webhooks/webhook-events-and-payloads
	// checked: 2026-11-24
	MaxWebhookBodyBytes = 25 << 20
)

// GitHubAPIVersion is the REST API version pinned on outbound calls.
// source: https://docs.github.com/en/rest/about-the-rest-api/api-versions
// checked: 2026-11-24
const GitHubAPIVersion = "2026-03-10"

// DefaultAPIBaseURL is the github.com REST API base URL.
// source: https://docs.github.com/en/rest/overview/endpoints-available-for-github-apps
// checked: 2026-11-24
const DefaultAPIBaseURL = "https://api.github.com"

// Delivery headers GitHub sends with every webhook POST.
// source: https://docs.github.com/en/webhooks/webhook-events-and-payloads#delivery-headers
// checked: 2026-11-24
const (
	// HeaderSignature256 carries the HMAC-SHA256 hex digest ("sha256=<hex>").
	HeaderSignature256 = "X-Hub-Signature-256"
	// HeaderDeliveryID carries the unique delivery GUID used for deduplication.
	HeaderDeliveryID = "X-GitHub-Delivery"
	// HeaderEvent carries the webhook event name (for example "workflow_job").
	HeaderEvent = "X-GitHub-Event"
)

// signatureScheme prefixes the hex digest in HeaderSignature256.
// source: https://docs.github.com/en/webhooks/using-webhooks/validating-webhook-deliveries
// checked: 2026-11-24
const signatureScheme = "sha256="

// workflow_job event name and lifecycle action values.
// source: https://docs.github.com/en/webhooks/webhook-events-and-payloads#workflow_job
// checked: 2026-11-24
const (
	// EventWorkflowJob is the X-GitHub-Event value for Actions job lifecycle events.
	EventWorkflowJob = "workflow_job"
	// ActionQueued fires when a workflow job is queued for a runner.
	ActionQueued = "queued"
	// ActionCompleted fires when a workflow job reaches a terminal state.
	ActionCompleted = "completed"
)

// Check-run status values accepted by the Checks API.
// source: https://docs.github.com/en/rest/checks/runs
// checked: 2026-11-24
const (
	CheckRunStatusQueued     = "queued"
	CheckRunStatusInProgress = "in_progress"
	CheckRunStatusCompleted  = "completed"
)

// Check-run conclusion values; workflow_job deliveries reuse the same
// conclusion vocabulary.
// source: https://docs.github.com/en/rest/checks/runs
// checked: 2026-11-24
const (
	CheckRunConclusionActionRequired = "action_required"
	CheckRunConclusionCancelled      = "cancelled"
	CheckRunConclusionFailure        = "failure"
	CheckRunConclusionNeutral        = "neutral"
	CheckRunConclusionSkipped        = "skipped"
	CheckRunConclusionStale          = "stale"
	CheckRunConclusionSuccess        = "success"
	CheckRunConclusionTimedOut       = "timed_out"
)

// Check-run annotation levels accepted by the Checks API.
// source: https://docs.github.com/en/rest/checks/runs#update-a-check-run
// checked: 2026-11-24
const (
	AnnotationLevelNotice  = "notice"
	AnnotationLevelWarning = "warning"
	AnnotationLevelFailure = "failure"
)
