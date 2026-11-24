package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
)

// webhookJob is the normalized view of a GitHub webhook job delivery the
// bridge routes on. Flags take precedence over payload fields.
type webhookJob struct {
	Repo       string
	Labels     []string
	DeliveryID string
}

// UnmarshalJSON accepts the canonical bridge payload
// {"repo": "...", "labels": [...], "delivery_id": "..."} plus common
// GitHub shapes: "repository.full_name", label objects {"name": ...} and
// the "deliveryId" alias.
func (j *webhookJob) UnmarshalJSON(data []byte) error {
	var probe struct {
		Repo       json.RawMessage `json:"repo"`
		Repository *struct {
			FullName string `json:"full_name"`
		} `json:"repository"`
		Labels       json.RawMessage `json:"labels"`
		DeliveryID   string          `json:"delivery_id"`
		DeliveryIDV2 string          `json:"deliveryId"`
	}
	if err := json.Unmarshal(data, &probe); err != nil {
		return err
	}
	switch {
	case len(probe.Repo) > 0 && string(probe.Repo) != "null":
		var name string
		if err := json.Unmarshal(probe.Repo, &name); err == nil {
			j.Repo = name
			break
		}
		var obj struct {
			FullName string `json:"full_name"`
		}
		if err := json.Unmarshal(probe.Repo, &obj); err != nil || obj.FullName == "" {
			return errors.New("repo must be a string or an object with full_name")
		}
		j.Repo = obj.FullName
	case probe.Repository != nil:
		j.Repo = probe.Repository.FullName
	}
	if len(probe.Labels) > 0 && string(probe.Labels) != "null" {
		var list []string
		if err := json.Unmarshal(probe.Labels, &list); err == nil {
			j.Labels = list
		} else {
			var objs []struct {
				Name string `json:"name"`
			}
			if err := json.Unmarshal(probe.Labels, &objs); err == nil {
				for _, o := range objs {
					j.Labels = append(j.Labels, o.Name)
				}
			} else {
				var single string
				if err := json.Unmarshal(probe.Labels, &single); err != nil {
					return errors.New("labels must be an array of strings or objects")
				}
				if single != "" {
					j.Labels = []string{single}
				}
			}
		}
	}
	j.DeliveryID = probe.DeliveryID
	if j.DeliveryID == "" {
		j.DeliveryID = probe.DeliveryIDV2
	}
	return nil
}

// resolveJob merges --payload input (a file path, or "-" for stdin) with
// explicit flag overrides, then enforces the fields routing requires.
// fs.Visit detects which override flags were actually set.
func resolveJob(fs *flag.FlagSet, payloadPath string, repoFlag, labelsFlag, deliveryFlag *string, stdin io.Reader) (webhookJob, error) {
	var job webhookJob
	if payloadPath != "" {
		var (
			data []byte
			err  error
		)
		if payloadPath == "-" {
			data, err = io.ReadAll(stdin)
		} else {
			data, err = os.ReadFile(payloadPath)
		}
		if err != nil {
			return job, fmt.Errorf("read webhook payload: %w", err)
		}
		if err := json.Unmarshal(data, &job); err != nil {
			return job, fmt.Errorf("parse webhook payload: %w", err)
		}
	}
	set := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })
	if set["repo"] {
		job.Repo = strings.TrimSpace(*repoFlag)
	}
	if set["delivery-id"] {
		job.DeliveryID = strings.TrimSpace(*deliveryFlag)
	}
	if set["labels"] {
		job.Labels = splitLabels(*labelsFlag)
	}
	if job.DeliveryID == "" {
		return job, errors.New("delivery_id is required (use --delivery-id or include it in --payload)")
	}
	if job.Repo == "" {
		return job, errors.New("repo is required (use --repo or include it in --payload)")
	}
	return job, nil
}

func splitLabels(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if label := strings.TrimSpace(part); label != "" {
			out = append(out, label)
		}
	}
	return out
}
