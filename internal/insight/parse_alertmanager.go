package insight

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

type alertmanagerPayload struct {
	Version string              `json:"version"`
	Status  string              `json:"status"`
	Alerts  []alertmanagerAlert `json:"alerts"`
}

type alertmanagerAlert struct {
	Status       string            `json:"status"`
	Labels       map[string]string `json:"labels"`
	Annotations  map[string]string `json:"annotations"`
	StartsAt     string            `json:"startsAt"`
	EndsAt       string            `json:"endsAt"`
	GeneratorURL string            `json:"generatorURL"`
	Fingerprint  string            `json:"fingerprint"`
}

func parseAlertmanager(data []byte) ([]Event, error) {
	var payload alertmanagerPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		return nil, fmt.Errorf("decode Alertmanager payload: %w", err)
	}
	if payload.Alerts == nil {
		return nil, errors.New("alertmanager payload has no alerts array")
	}
	events := make([]Event, 0, len(payload.Alerts))
	for _, alert := range payload.Alerts {
		if strings.EqualFold(alert.Status, "resolved") || strings.EqualFold(payload.Status, "resolved") {
			continue
		}
		alertname := strings.TrimSpace(alert.Labels["alertname"])
		if alertname == "" {
			continue
		}
		message := strings.TrimSpace(alert.Annotations["summary"])
		description := strings.TrimSpace(alert.Annotations["description"])
		if message == "" {
			message = description
		}
		if message == "" {
			message = alertname
		}
		fields := map[string]string{
			"alert":       alertname,
			"description": description,
			"instance":    alert.Labels["instance"],
			"job":         alert.Labels["job"],
			"severity":    alert.Labels["severity"],
			"status":      alert.Status,
		}
		if component := alert.Labels["component"]; component != "" {
			fields["component"] = component
		}
		events = append(events, Event{
			Source:     SourceAlert,
			ID:         alertID(alert),
			Signal:     alertname,
			Component:  alert.Labels["component"],
			Severity:   ParseSeverity(alert.Labels["severity"]),
			Message:    message,
			Link:       alert.GeneratorURL,
			OccurredAt: parseTimestamp(alert.StartsAt),
			Fields:     fields,
		})
	}
	return normalizeParsed(events), nil
}

func alertID(alert alertmanagerAlert) string {
	if alert.Fingerprint == "" {
		return ""
	}
	return "alert:" + alert.Fingerprint + ":" + alert.StartsAt
}
