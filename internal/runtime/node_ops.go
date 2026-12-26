package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/coder/websocket"
)

// Heartbeat posts capacity and slot availability; expected status 202.
func (c *NodeClient) Heartbeat(ctx context.Context, hb Heartbeat) error {
	if err := hb.validate(); err != nil {
		return err
	}
	return c.do(ctx, http.MethodPost, "/v1/node/"+c.sysID+"/heartbeat", hb, nil, http.StatusAccepted, nil)
}

type Ticket struct {
	ExpiresAt time.Time `json:"expires_at"`
	Ticket    string    `json:"ticket"`
}

// IssueTicket mints the short-lived one-time ticket used to upgrade the node
// channel. The bearer JWT authorizes issuance; the ticket itself authorizes
// exactly one websocket upgrade.
func (c *NodeClient) IssueTicket(ctx context.Context) (Ticket, error) {
	var ticket Ticket
	err := c.do(ctx, http.MethodPost, "/v1/node/"+c.sysID+"/ws-ticket", nil, &ticket, http.StatusOK, nil)
	return ticket, err
}

// OpenOfferChannel mints a ticket and opens the node channel with endpoint
// fallback. The ticket is carried as a WebSocket subprotocol, never in a URL.
func (c *NodeClient) OpenOfferChannel(ctx context.Context) (*websocket.Conn, error) {
	callCtx, cancelCall := context.WithTimeout(ctx, c.timeout)
	defer cancelCall()
	ticket, err := c.IssueTicket(callCtx)
	if err != nil {
		return nil, fmt.Errorf("runtime: issue node channel ticket: %w", err)
	}
	failures := make([]error, 0, len(c.endpoints))
	for i, endpoint := range c.endpoints {
		wsURL, err := websocketEndpoint(endpoint, "/v1/node/"+c.sysID+"/channel")
		if err != nil {
			return nil, err
		}
		dialCtx, cancelDial := endpointAttemptContext(callCtx, c.timeout, len(c.endpoints)-i)
		conn, res, err := httpclient.Dial(dialCtx, wsURL, "runner", c.version, "ticket."+ticket.Ticket)
		cancelDial()
		if err == nil {
			return conn, nil
		}
		if res != nil {
			return nil, fmt.Errorf("runtime: node channel rejected with HTTP %d", res.StatusCode)
		}
		failures = append(failures, fmt.Errorf("%s: %w", endpoint, err))
		if callCtx.Err() != nil {
			break
		}
	}
	return nil, fmt.Errorf("runtime: node channel unavailable: %w", errors.Join(failures...))
}

// WaitOffer reads one offer frame and returns the offered attempt ID. The
// channel schema carries a typed payload object; unknown or malformed frames
// are errors rather than silent scheduler guesses.
func WaitOffer(ctx context.Context, conn *websocket.Conn) (string, error) {
	typ, raw, err := conn.Read(ctx)
	if err != nil {
		return "", err
	}
	if typ != websocket.MessageText {
		return "", errors.New("runtime: node channel frame is not text")
	}
	var frame struct {
		Type    string `json:"type"`
		Payload struct {
			Attempt struct {
				ID string `json:"id"`
			} `json:"attempt"`
		} `json:"payload"`
	}
	if err := json.Unmarshal(raw, &frame); err != nil {
		return "", fmt.Errorf("runtime: decode node channel frame: %w", err)
	}
	if frame.Type != "offer" || frame.Payload.Attempt.ID == "" {
		return "", errors.New("runtime: node channel frame is not an offer")
	}
	return frame.Payload.Attempt.ID, nil
}

// ClaimLease claims an offered attempt; expected status 200 with the Attempt.
func (c *NodeClient) ClaimLease(ctx context.Context, attemptID string) (Attempt, error) {
	if err := validatePathID("attempt id", attemptID); err != nil {
		return Attempt{}, err
	}
	var att Attempt
	err := c.do(ctx, http.MethodPost, "/v1/node/"+c.sysID+"/leases/claim",
		claimRequest{AttemptID: attemptID}, &att, http.StatusOK, nil)
	return att, err
}

// GetAttemptJob reads the canonical job impact for a live lease holder;
// expected status 200. This GET does not carry an Idempotency-Key because it
// is not a mutation.
func (c *NodeClient) GetAttemptJob(ctx context.Context, attemptID string) (AttemptJob, error) {
	if err := validatePathID("attempt id", attemptID); err != nil {
		return AttemptJob{}, err
	}
	var out AttemptJob
	err := c.doRead(ctx, http.MethodGet, "/v1/node/attempts/"+attemptID+"/job", &out, http.StatusOK)
	if err != nil {
		return AttemptJob{}, err
	}
	if out.JobID == "" || out.SourceID == "" || out.ProfileID == "" || out.TrustTier == "" || out.HandoffMode == "" {
		return AttemptJob{}, errors.New("runtime: attempt job response missing canonical execution identity")
	}
	if err := domain.ValidateEntityID(domain.KindJob, out.JobID); err != nil {
		return AttemptJob{}, fmt.Errorf("runtime: attempt job response job id: %w", err)
	}
	if err := domain.ValidateEntityID(domain.KindSource, out.SourceID); err != nil {
		return AttemptJob{}, fmt.Errorf("runtime: attempt job response source id: %w", err)
	}
	if err := domain.ValidateEntityID(domain.KindExecutionProfile, out.ProfileID); err != nil {
		return AttemptJob{}, fmt.Errorf("runtime: attempt job response profile id: %w", err)
	}
	if !domain.HandoffMode(out.HandoffMode).Valid() {
		return AttemptJob{}, fmt.Errorf("runtime: attempt job response invalid handoff mode %q", out.HandoffMode)
	}
	return out, nil
}

// RenewLease renews the attempt lease under the presented fence token;
// expected status 200 with the refreshed Attempt.
func (c *NodeClient) RenewLease(ctx context.Context, attemptID string, fenceToken int64) (Attempt, error) {
	if err := validatePathID("attempt id", attemptID); err != nil {
		return Attempt{}, err
	}
	if err := validateFenceToken(fenceToken); err != nil {
		return Attempt{}, err
	}
	var att Attempt
	err := c.do(ctx, http.MethodPost, "/v1/node/attempts/"+attemptID+"/lease/renew",
		nil, &att, http.StatusOK, &fenceToken)
	return att, err
}

// AppendLogs ships buffered log lines for the attempt; expected status 202.
func (c *NodeClient) AppendLogs(ctx context.Context, attemptID string, fenceToken int64, offset int64, messages []string) error {
	if err := validatePathID("attempt id", attemptID); err != nil {
		return err
	}
	if err := validateFenceToken(fenceToken); err != nil {
		return err
	}
	if offset < 0 {
		return fmt.Errorf("runtime: log offset must be >= 0 (got %d)", offset)
	}
	return c.do(ctx, http.MethodPost, "/v1/node/attempts/"+attemptID+"/logs",
		logBatchRequest{Offset: offset, Messages: messages}, nil, http.StatusAccepted, &fenceToken)
}

// CompleteAttempt finishes the attempt under the presented fence token;
// expected status 200 with the terminal Attempt.
func (c *NodeClient) CompleteAttempt(ctx context.Context, attemptID string, fenceToken int64, completion Completion) (Attempt, error) {
	if err := validatePathID("attempt id", attemptID); err != nil {
		return Attempt{}, err
	}
	if err := validateFenceToken(fenceToken); err != nil {
		return Attempt{}, err
	}
	var att Attempt
	err := c.doWithIdempotencyKey(ctx, http.MethodPost, "/v1/node/attempts/"+attemptID+"/complete",
		completion, &att, http.StatusOK, &fenceToken, completionIdempotencyKey(c.idemNamespace, attemptID, completion.CompletionID))
	return att, err
}

// IssueAttemptCredentials mints a single-repository, lease-bounded ephemeral
// token for the active attempt under the presented fence token; expected status
// 200 with Credentials.
func (c *NodeClient) IssueAttemptCredentials(ctx context.Context, attemptID string, fenceToken int64) (Credentials, error) {
	if err := validatePathID("attempt id", attemptID); err != nil {
		return Credentials{}, err
	}
	if err := validateFenceToken(fenceToken); err != nil {
		return Credentials{}, err
	}
	var creds Credentials
	if err := c.do(ctx, http.MethodPost, "/v1/node/attempts/"+attemptID+"/credentials", nil, &creds, http.StatusOK, &fenceToken); err != nil {
		return Credentials{}, err
	}
	if creds.SecretRef == "" || creds.Token == "" || creds.ExpiresAt.IsZero() {
		return Credentials{}, errors.New("runtime: attempt credentials response missing secret_ref, token or expires_at")
	}
	return creds, nil
}

// PresignArtifact requests an STS-scoped presigned GET or PUT artifact URL for
// the active attempt under the presented fence token; expected status 200.
func (c *NodeClient) PresignArtifact(ctx context.Context, attemptID string, fenceToken int64, req PresignRequest) (Presign, error) {
	if err := validatePathID("attempt id", attemptID); err != nil {
		return Presign{}, err
	}
	if err := validateFenceToken(fenceToken); err != nil {
		return Presign{}, err
	}
	if strings.TrimSpace(req.ArtifactPath) == "" || (req.Method != http.MethodGet && req.Method != http.MethodPut) {
		return Presign{}, errors.New("runtime: presign requires artifact_path and GET or PUT method")
	}
	var out Presign
	if err := c.do(ctx, http.MethodPost, "/v1/node/attempts/"+attemptID+"/artifacts/presign", req, &out, http.StatusOK, &fenceToken); err != nil {
		return Presign{}, err
	}
	if strings.TrimSpace(out.URL) == "" || out.ExpiresAt.IsZero() {
		return Presign{}, errors.New("runtime: presign response missing url or expires_at")
	}
	return out, nil
}

// UploadArtifact requests an STS-scoped presigned PUT URL from Plane 2 and
// streams body directly to object storage without attaching the node bearer
// JWT.
func (c *NodeClient) UploadArtifact(ctx context.Context, attemptID string, fenceToken int64, artifactPath string, body io.Reader) error {
	presigned, err := c.PresignArtifact(ctx, attemptID, fenceToken, PresignRequest{
		ArtifactPath: artifactPath,
		Method:       http.MethodPut,
	})
	if err != nil {
		return err
	}
	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPut, presigned.URL, body)
	if err != nil {
		return fmt.Errorf("runtime: build presigned artifact PUT: %w", err)
	}
	res, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("runtime: upload presigned artifact: %w", err)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, c.maxResponse))
	_ = res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("runtime: upload presigned artifact returned HTTP %d", res.StatusCode)
	}
	return nil
}

// DownloadArtifact requests an STS-scoped presigned GET URL from Plane 2 and
// reads the bounded artifact body from object storage without attaching the
// node bearer JWT.
func (c *NodeClient) DownloadArtifact(ctx context.Context, attemptID string, fenceToken int64, artifactPath string) ([]byte, error) {
	presigned, err := c.PresignArtifact(ctx, attemptID, fenceToken, PresignRequest{
		ArtifactPath: artifactPath,
		Method:       http.MethodGet,
	})
	if err != nil {
		return nil, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, presigned.URL, nil)
	if err != nil {
		return nil, fmt.Errorf("runtime: build presigned artifact GET: %w", err)
	}
	res, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("runtime: download presigned artifact: %w", err)
	}
	defer func() { _ = res.Body.Close() }()
	readCap := c.maxResponse
	if readCap < math.MaxInt64 {
		readCap++
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, readCap))
	if err != nil {
		return nil, fmt.Errorf("runtime: read presigned artifact: %w", err)
	}
	if int64(len(data)) > c.maxResponse {
		return nil, fmt.Errorf("runtime: presigned artifact exceeds %d bytes", c.maxResponse)
	}
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("runtime: download presigned artifact returned HTTP %d", res.StatusCode)
	}
	return data, nil
}
