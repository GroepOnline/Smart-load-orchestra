package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/coder/websocket"
)

// NodeFrame represents one decoded server-to-runner control or offer frame
// received over the node WebSocket channel.
type NodeFrame struct {
	Type            string
	Sequence        int64
	AttemptID       string
	Reason          string
	DrainDeadlineAt *time.Time
	Force           bool
}

// ReadNodeFrame reads and decodes one text frame from the node channel.
func ReadNodeFrame(ctx context.Context, conn *websocket.Conn) (NodeFrame, error) {
	typ, raw, err := conn.Read(ctx)
	if err != nil {
		return NodeFrame{}, err
	}
	if typ != websocket.MessageText {
		return NodeFrame{}, errors.New("runtime: node channel frame is not text")
	}
	var wire struct {
		Type     string `json:"type"`
		Sequence int64  `json:"sequence"`
		Payload  struct {
			Attempt struct {
				ID string `json:"id"`
			} `json:"attempt"`
			AttemptID       string `json:"attempt_id"`
			Reason          string `json:"reason"`
			DrainDeadlineAt string `json:"drain_deadline_at"`
			Force           bool   `json:"force"`
		} `json:"payload"`
	}
	if err := json.Unmarshal(raw, &wire); err != nil {
		return NodeFrame{}, fmt.Errorf("runtime: decode node channel frame: %w", err)
	}
	attemptID := wire.Payload.Attempt.ID
	if attemptID == "" {
		attemptID = wire.Payload.AttemptID
	}
	var drainDeadline *time.Time
	switch wire.Type {
	case "offer":
		if attemptID == "" {
			return NodeFrame{}, errors.New("runtime: node channel offer frame missing attempt id")
		}
	case "cancel":
		if attemptID == "" {
			return NodeFrame{}, errors.New("runtime: node channel cancel frame missing attempt id")
		}
	case "drain":
		if wire.Payload.DrainDeadlineAt != "" {
			ts, parseErr := time.Parse(time.RFC3339Nano, wire.Payload.DrainDeadlineAt)
			if parseErr != nil {
				return NodeFrame{}, fmt.Errorf("runtime: invalid drain_deadline_at %q: %w", wire.Payload.DrainDeadlineAt, parseErr)
			}
			utc := ts.UTC()
			drainDeadline = &utc
		}
	default:
		return NodeFrame{}, fmt.Errorf("runtime: unsupported node channel frame type %q", wire.Type)
	}
	return NodeFrame{
		Type:            wire.Type,
		Sequence:        wire.Sequence,
		AttemptID:       attemptID,
		Reason:          wire.Payload.Reason,
		DrainDeadlineAt: drainDeadline,
		Force:           wire.Payload.Force,
	}, nil
}

// WriteNodeAck sends a client acknowledgement frame for a received server
// control frame using the caller-supplied policy timeout.
func WriteNodeAck(ctx context.Context, conn *websocket.Conn, seq int64, frameType string, timeout time.Duration) error {
	if conn == nil || seq < 0 {
		return nil
	}
	payload, err := json.Marshal(struct {
		Type     string         `json:"type"`
		Sequence int64          `json:"sequence"`
		Payload  map[string]any `json:"payload"`
	}{
		Type:     "ack",
		Sequence: seq,
		Payload: map[string]any{
			"ack_type": frameType,
		},
	})
	if err != nil {
		return err
	}
	writeCtx := ctx
	if timeout > 0 {
		var cancel context.CancelFunc
		writeCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	return conn.Write(writeCtx, websocket.MessageText, payload)
}
