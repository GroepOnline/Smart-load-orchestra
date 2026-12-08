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
	Repo           string
	Labels         []string
	DeliveryID     string
	HeadSHA        string
	CurrentHeadSHA string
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
		Labels         json.RawMessage `json:"labels"`
		DeliveryID     string          `json:"delivery_id"`
		DeliveryIDV2   string          `json:"deliveryId"`
		HeadSHA        string          `json:"head_sha"`
		HeadSHAV2      string          `json:"headSha"`
		CurrentHeadSHA string          `json:"current_head_sha"`
		WorkflowJob    *struct {
			HeadSHA string `json:"head_sha"`
		} `json:"workflow_job"`
		CheckRun *struct {
			HeadSHA string `json:"head_sha"`
		} `json:"check_run"`
	}
	if err := json.Unmarshal(data, &probe); err != nil {
		return err
	}
	repo, err := decodeRepo(probe.Repo, probe.Repository)
	if err != nil {
		return err
	}
	j.Repo = repo
	labels, err := decodeLabels(probe.Labels)
	if err != nil {
		return err
	}
	j.Labels = labels
	j.DeliveryID = probe.DeliveryID
	if j.DeliveryID == "" {
		j.DeliveryID = probe.DeliveryIDV2
	}
	j.HeadSHA = probe.HeadSHA
	if j.HeadSHA == "" {
		j.HeadSHA = probe.HeadSHAV2
	}
	if j.HeadSHA == "" && probe.WorkflowJob != nil {
		j.HeadSHA = probe.WorkflowJob.HeadSHA
	}
	if j.HeadSHA == "" && probe.CheckRun != nil {
		j.HeadSHA = probe.CheckRun.HeadSHA
	}
	j.CurrentHeadSHA = probe.CurrentHeadSHA
	return nil
}

// decodeRepo accepts a repo string, a {"full_name": ...} object, or the
// GitHub "repository" wrapper.
func decodeRepo(raw json.RawMessage, repository *struct {
	FullName string `json:"full_name"`
}) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		if repository != nil {
			return repository.FullName, nil
		}
		return "", nil
	}
	var name string
	if err := json.Unmarshal(raw, &name); err == nil {
		return name, nil
	}
	var obj struct {
		FullName string `json:"full_name"`
	}
	if err := json.Unmarshal(raw, &obj); err != nil || obj.FullName == "" {
		return "", errors.New("repo must be a string or an object with full_name")
	}
	return obj.FullName, nil
}

// decodeLabels accepts ["a","b"], [{"name":"a"}] or a bare string.
func decodeLabels(raw json.RawMessage) ([]string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var list []string
	if err := json.Unmarshal(raw, &list); err == nil {
		return list, nil
	}
	var objs []struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal(raw, &objs); err == nil {
		labels := make([]string, 0, len(objs))
		for _, o := range objs {
			labels = append(labels, o.Name)
		}
		return labels, nil
	}
	var single string
	if err := json.Unmarshal(raw, &single); err != nil {
		return nil, errors.New("labels must be an array of strings or objects")
	}
	if single == "" {
		return nil, nil
	}
	return []string{single}, nil
}

// resolveJob merges --payload input (a file path, or "-" for stdin) with
// explicit flag overrides, then enforces the fields routing requires.
// fs.Visit detects which override flags were actually set.
func resolveJob(fs *flag.FlagSet, payloadPath string, repoFlag, labelsFlag, deliveryFlag, headSHAFlag, currentHeadSHAFlag *string, stdin io.Reader) (webhookJob, error) {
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
	if set["head-sha"] {
		job.HeadSHA = strings.TrimSpace(*headSHAFlag)
	}
	if set["current-head-sha"] {
		job.CurrentHeadSHA = strings.TrimSpace(*currentHeadSHAFlag)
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
