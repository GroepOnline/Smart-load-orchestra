package main

import (
	"context"
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

func TestSubscriptionWebhookProberAdapter(t *testing.T) {
	secret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))
	resolve := func(_ context.Context, _ []string) ([]string, error) {
		return []string{secret}, nil
	}

	var status int
	var respBody string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, respBody)
	}))
	defer srv.Close()

	pin := redisstore.Pin{Local: 1, Timeout: time.Second}
	slots := &stubSlotClientProvider{}
	dispatcher, err := webhook.NewSubscriptionDispatcherWithClient(srv.Client(), resolve, slots, pin, time.Now)
	if err != nil {
		t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
	}
	prober := subscriptionWebhookProber{dispatcher: dispatcher}

	status = http.StatusOK
	respBody = "pong"
	okRes := prober.ProbeWebhook(context.Background(), controlsvc.WebhookProbeRequest{
		DeliveryID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Endpoint:   srv.URL,
		EventType:  controlsvc.WebhookPingEventType,
		Payload:    []byte(`{"type":"webhook.ping"}`),
		SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
	})
	if !okRes.OK || okRes.StatusCode != http.StatusOK || okRes.Error != "" || okRes.ResponseSnippet != "pong" {
		t.Fatalf("unexpected success probe result: %+v", okRes)
	}

	status = http.StatusBadGateway
	respBody = "upstream down"
	failRes := prober.ProbeWebhook(context.Background(), controlsvc.WebhookProbeRequest{
		DeliveryID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FAW",
		Endpoint:   srv.URL,
		EventType:  controlsvc.WebhookPingEventType,
		Payload:    []byte(`{"type":"webhook.ping"}`),
		SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
	})
	if failRes.OK || failRes.StatusCode != http.StatusBadGateway || !failRes.Retryable || failRes.Error == "" || failRes.ResponseSnippet != "upstream down" {
		t.Fatalf("unexpected failure probe result: %+v", failRes)
	}
}

type stubSlotClientProvider struct {
	redisstore.SlotClientProvider
}
