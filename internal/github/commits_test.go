package github

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestGetCommitTreeValidation(t *testing.T) {
	commitSHA := "1111111111111111111111111111111111111111"
	treeSHA := "2222222222222222222222222222222222222222"
	zeroSHA := "0000000000000000000000000000000000000000"

	for _, tt := range []struct {
		name    string
		commit  string
		body    string
		wantErr bool
	}{
		{name: "success", commit: commitSHA, body: `{"commit":{"tree":{"sha":"` + treeSHA + `"}}}`},
		{name: "zero commit rejected before request", commit: zeroSHA, wantErr: true},
		{name: "malformed tree rejected", commit: commitSHA, body: `{"commit":{"tree":{"sha":"bad"}}}`, wantErr: true},
		{name: "zero tree rejected", commit: commitSHA, body: `{"commit":{"tree":{"sha":"` + zeroSHA + `"}}}`, wantErr: true},
		{name: "missing tree rejected", commit: commitSHA, body: `{"commit":{}}`, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			requests := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests++
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(tt.body))
			}))
			defer server.Close()
			client, err := NewChecksClient(server.URL, "token", "test", time.Second)
			if err != nil {
				t.Fatal(err)
			}
			tree, err := client.GetCommitTree(context.Background(), "org", "repo", tt.commit)
			if (err != nil) != tt.wantErr {
				t.Fatalf("tree=%q err=%v wantErr=%v", tree, err, tt.wantErr)
			}
			if tt.wantErr && tree != "" {
				t.Fatalf("error returned tree %q", tree)
			}
			if !tt.wantErr && tree != treeSHA {
				t.Fatalf("tree=%q want %q", tree, treeSHA)
			}
			if tt.commit == zeroSHA && requests != 0 {
				t.Fatal("invalid zero commit reached the API")
			}
		})
	}
}

func TestGetRefHeadContract(t *testing.T) {
	commitSHA := "1111111111111111111111111111111111111111"
	ref := "refs/heads/feature/exact-head"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/repos/org/repo/git/ref/heads/feature/exact-head" {
			t.Fatalf("path=%q", r.URL.Path)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ref":"` + ref + `","object":{"sha":"` + commitSHA + `","type":"commit"}}`))
	}))
	defer server.Close()
	client, err := NewChecksClient(server.URL, "token", "test", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	head, err := client.GetRefHead(context.Background(), "org", "repo", ref)
	if err != nil || head != commitSHA {
		t.Fatalf("head=%q err=%v", head, err)
	}
}

func TestGetRefHeadValidation(t *testing.T) {
	commitSHA := "1111111111111111111111111111111111111111"
	for _, tt := range []struct {
		name    string
		ref     string
		body    string
		wantErr bool
	}{
		{name: "non canonical ref rejected", ref: "main", wantErr: true},
		{name: "ref traversal rejected", ref: "refs/heads/../main", wantErr: true},
		{name: "mismatched response ref rejected", ref: "refs/heads/main", body: `{"ref":"refs/heads/other","object":{"sha":"` + commitSHA + `","type":"commit"}}`, wantErr: true},
		{name: "tag object rejected", ref: "refs/heads/main", body: `{"ref":"refs/heads/main","object":{"sha":"` + commitSHA + `","type":"tag"}}`, wantErr: true},
		{name: "malformed sha rejected", ref: "refs/heads/main", body: `{"ref":"refs/heads/main","object":{"sha":"bad","type":"commit"}}`, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			requests := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests++
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(tt.body))
			}))
			defer server.Close()
			client, err := NewChecksClient(server.URL, "token", "test", time.Second)
			if err != nil {
				t.Fatal(err)
			}
			head, err := client.GetRefHead(context.Background(), "org", "repo", tt.ref)
			if (err != nil) != tt.wantErr {
				t.Fatalf("head=%q err=%v wantErr=%v", head, err, tt.wantErr)
			}
			if !tt.wantErr && head != commitSHA {
				t.Fatalf("head=%q", head)
			}
			if (tt.ref == "main" || tt.ref == "refs/heads/../main") && requests != 0 {
				t.Fatal("invalid ref reached the API")
			}
		})
	}
}
