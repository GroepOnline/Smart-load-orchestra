package github

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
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

func TestGetRefHeadPullMergeContract(t *testing.T) {
	commitSHA := "1111111111111111111111111111111111111111"
	ref := "refs/pull/7/merge"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/repos/org/repo/git/ref/pull/7/merge" {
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
		t.Fatalf("merge head=%q err=%v", head, err)
	}
}

func TestGetCommitParentsContract(t *testing.T) {
	commitSHA := "1111111111111111111111111111111111111111"
	baseSHA := "2222222222222222222222222222222222222222"
	headSHA := "3333333333333333333333333333333333333333"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/repos/org/repo/commits/"+commitSHA {
			t.Fatalf("path=%q", r.URL.Path)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"sha":"` + commitSHA + `","parents":[{"sha":"` + baseSHA + `"},{"sha":"` + headSHA + `"}]}`))
	}))
	defer server.Close()
	client, err := NewChecksClient(server.URL, "token", "test", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	parents, err := client.GetCommitParents(context.Background(), "org", "repo", commitSHA)
	if err != nil || len(parents) != 2 || parents[0] != baseSHA || parents[1] != headSHA {
		t.Fatalf("parents=%v err=%v", parents, err)
	}
}

func TestGetCommitParentsValidation(t *testing.T) {
	commitSHA := "1111111111111111111111111111111111111111"
	for _, tt := range []struct {
		name    string
		commit  string
		body    string
		wantErr bool
	}{
		{name: "zero commit rejected before request", commit: strings.Repeat("0", 40), wantErr: true},
		{name: "malformed parent rejected", commit: commitSHA, body: `{"parents":[{"sha":"bad"}]}`, wantErr: true},
		{name: "zero parent rejected", commit: commitSHA, body: `{"parents":[{"sha":"` + strings.Repeat("0", 40) + `"}]}`, wantErr: true},
		{name: "empty parents accepted as exact empty evidence", commit: commitSHA, body: `{"parents":[]}`},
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
			parents, err := client.GetCommitParents(context.Background(), "org", "repo", tt.commit)
			if (err != nil) != tt.wantErr {
				t.Fatalf("parents=%v err=%v wantErr=%v", parents, err, tt.wantErr)
			}
			if tt.commit == strings.Repeat("0", 40) && requests != 0 {
				t.Fatal("invalid zero commit reached the API")
			}
		})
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

func TestGetFileContentContract(t *testing.T) {
	commitSHA := "1111111111111111111111111111111111111111"
	blobSHA := "2222222222222222222222222222222222222222"
	content := []byte("name: test\n")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/repos/org/repo/contents/.github/workflows/ci.yml" || r.URL.Query().Get("ref") != commitSHA {
			t.Fatalf("path=%q query=%q", r.URL.Path, r.URL.RawQuery)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"type":"file","path":".github/workflows/ci.yml","sha":"` + blobSHA + `","size":11,"encoding":"base64","content":"bmFtZTogdGVzdAo="}`))
	}))
	defer server.Close()
	client, err := NewChecksClient(server.URL, "token", "test", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	got, sha, err := client.GetFileContent(context.Background(), "org", "repo", ".github/workflows/ci.yml", commitSHA)
	if err != nil || string(got) != string(content) || sha != blobSHA {
		t.Fatalf("content=%q sha=%q err=%v", got, sha, err)
	}
}

func TestGetFileContentValidation(t *testing.T) {
	commitSHA := "1111111111111111111111111111111111111111"
	blobSHA := "2222222222222222222222222222222222222222"
	for _, tt := range []struct {
		name    string
		path    string
		commit  string
		body    string
		wantErr bool
	}{
		{name: "traversal path rejected", path: "../secret", commit: commitSHA, wantErr: true},
		{name: "zero commit rejected", path: ".github/workflows/ci.yml", commit: "0000000000000000000000000000000000000000", wantErr: true},
		{name: "directory rejected", path: ".github/workflows/ci.yml", commit: commitSHA, body: `{"type":"dir","path":".github/workflows/ci.yml","sha":"` + blobSHA + `","size":11,"encoding":"base64","content":"bmFtZTogdGVzdAo="}`, wantErr: true},
		{name: "path mismatch rejected", path: ".github/workflows/ci.yml", commit: commitSHA, body: `{"type":"file","path":".github/workflows/other.yml","sha":"` + blobSHA + `","size":11,"encoding":"base64","content":"bmFtZTogdGVzdAo="}`, wantErr: true},
		{name: "size mismatch rejected", path: ".github/workflows/ci.yml", commit: commitSHA, body: `{"type":"file","path":".github/workflows/ci.yml","sha":"` + blobSHA + `","size":12,"encoding":"base64","content":"bmFtZTogdGVzdAo="}`, wantErr: true},
		{name: "non base64 rejected", path: ".github/workflows/ci.yml", commit: commitSHA, body: `{"type":"file","path":".github/workflows/ci.yml","sha":"` + blobSHA + `","size":11,"encoding":"utf-8","content":"bmFtZTogdGVzdAo="}`, wantErr: true},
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
			content, sha, err := client.GetFileContent(context.Background(), "org", "repo", tt.path, tt.commit)
			if (err != nil) != tt.wantErr {
				t.Fatalf("content=%q sha=%q err=%v wantErr=%v", content, sha, err, tt.wantErr)
			}
			if tt.wantErr && (len(content) != 0 || sha != "") {
				t.Fatal("error returned content evidence")
			}
			if (tt.path == "../secret" || tt.commit != commitSHA) && requests != 0 {
				t.Fatal("invalid input reached the API")
			}
		})
	}
}

func TestListPullRequestFilesPaginationAndShape(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/repos/org/repo/pulls/7/files" {
			t.Fatalf("path=%q", r.URL.Path)
		}
		if r.URL.Query().Get("per_page") != "100" {
			t.Fatalf("query=%q", r.URL.RawQuery)
		}
		w.WriteHeader(http.StatusOK)
		switch r.URL.Query().Get("page") {
		case "1":
			items := make([]string, 0, 100)
			for i := 0; i < 100; i++ {
				items = append(items, fmt.Sprintf(`{"filename":"internal/f%03d.go","status":"modified"}`, i))
			}
			_, _ = w.Write([]byte("[" + strings.Join(items, ",") + "]"))
		case "2":
			_, _ = w.Write([]byte(`[{"filename":"README.md","status":"added"}]`))
		default:
			t.Fatalf("unexpected page=%q", r.URL.RawQuery)
		}
	}))
	defer server.Close()
	client, err := NewChecksClient(server.URL, "token", "test", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	files, err := client.ListPullRequestFiles(context.Background(), "org", "repo", 7)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 101 || files[100] != "README.md" {
		t.Fatalf("files len=%d tail=%v", len(files), files[len(files)-1])
	}
}

func TestListPullRequestFilesFailClosedShapes(t *testing.T) {
	for name, body := range map[string]string{
		"rename unsupported": `[{"filename":"new.go","status":"renamed","previous_filename":"old.go"}]`,
		"copy unsupported":   `[{"filename":"copy.go","status":"copied"}]`,
		"bad path":           `[{"filename":"../escape","status":"modified"}]`,
		"duplicate":          `[{"filename":"a.go","status":"modified"},{"filename":"a.go","status":"modified"}]`,
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(body))
			}))
			defer server.Close()
			client, err := NewChecksClient(server.URL, "token", "test", time.Second)
			if err != nil {
				t.Fatal(err)
			}
			if files, err := client.ListPullRequestFiles(context.Background(), "org", "repo", 7); err == nil || files != nil {
				t.Fatalf("files=%v err=%v", files, err)
			}
		})
	}
}

func TestCompareCommitFilesContract(t *testing.T) {
	before := "1111111111111111111111111111111111111111"
	after := "2222222222222222222222222222222222222222"
	for _, status := range []string{"ahead", "identical", "diverged"} {
		t.Run(status, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/repos/org/repo/compare/"+before+"..."+after {
					t.Fatalf("path=%q", r.URL.Path)
				}
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"status":"` + status + `","files":[{"filename":"internal/a.go","status":"modified"},{"filename":"docs/a.md","status":"added"}]}`))
			}))
			defer server.Close()
			client, err := NewChecksClient(server.URL, "token", "test", time.Second)
			if err != nil {
				t.Fatal(err)
			}
			files, relation, err := client.CompareCommitFiles(context.Background(), "org", "repo", before, after)
			if err != nil {
				t.Fatal(err)
			}
			if relation != status || len(files) != 2 || files[0] != "internal/a.go" || files[1] != "docs/a.md" {
				t.Fatalf("files=%v", files)
			}
		})
	}
}

func TestCompareCommitFilesFailClosedShapes(t *testing.T) {
	before := "1111111111111111111111111111111111111111"
	after := "2222222222222222222222222222222222222222"
	for name, body := range map[string]string{
		"rename unsupported": `{"status":"ahead","files":[{"filename":"new.go","status":"renamed","previous_filename":"old.go"}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(body))
			}))
			defer server.Close()
			client, err := NewChecksClient(server.URL, "token", "test", time.Second)
			if err != nil {
				t.Fatal(err)
			}
			if files, _, err := client.CompareCommitFiles(context.Background(), "org", "repo", before, after); err == nil || files != nil {
				t.Fatalf("files=%v err=%v", files, err)
			}
		})
	}
	zero := "0000000000000000000000000000000000000000"
	client, err := NewChecksClient("http://127.0.0.1", "token", "test", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := client.CompareCommitFiles(context.Background(), "org", "repo", zero, after); err == nil {
		t.Fatal("zero before accepted")
	}
}

func TestGetRepositoryIdentityContract(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/repos/GroepOnline/design-system" {
			t.Fatalf("path=%q", r.URL.Path)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":1322419725,"name":"design-system","full_name":"GroepOnline/design-system","visibility":"public","private":false}`))
	}))
	defer server.Close()
	client, err := NewChecksClient(server.URL, "token", "test", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id, visibility, err := client.GetRepositoryIdentity(context.Background(), "GroepOnline", "design-system")
	if err != nil || id != 1322419725 || visibility != "public" {
		t.Fatalf("id=%d visibility=%q err=%v", id, visibility, err)
	}
}

func TestGetRepositoryIdentityValidation(t *testing.T) {
	for _, tt := range []struct {
		name string
		body string
	}{
		{name: "zero id", body: `{"id":0,"full_name":"org/repo","visibility":"public","private":false}`},
		{name: "name mismatch", body: `{"id":1,"full_name":"org/other","visibility":"public","private":false}`},
		{name: "invalid visibility", body: `{"id":1,"full_name":"org/repo","visibility":"internal-ish","private":false}`},
		{name: "public private inconsistent", body: `{"id":1,"full_name":"org/repo","visibility":"public","private":true}`},
		{name: "private public inconsistent", body: `{"id":1,"full_name":"org/repo","visibility":"private","private":false}`},
		{name: "internal public inconsistent", body: `{"id":1,"full_name":"org/repo","visibility":"internal","private":false}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(tt.body))
			}))
			defer server.Close()
			client, err := NewChecksClient(server.URL, "token", "test", time.Second)
			if err != nil {
				t.Fatal(err)
			}
			id, visibility, err := client.GetRepositoryIdentity(context.Background(), "org", "repo")
			if err == nil || id != 0 || visibility != "" {
				t.Fatalf("id=%d visibility=%q err=%v", id, visibility, err)
			}
		})
	}
}
