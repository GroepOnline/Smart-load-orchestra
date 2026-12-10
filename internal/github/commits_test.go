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
