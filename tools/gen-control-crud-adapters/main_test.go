package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestGenerateFilesMatchesCommittedControlAdapters(t *testing.T) {
	tmp := t.TempDir()
	implOut := filepath.Join(tmp, "adapter_crud.gen.go")
	testOut := filepath.Join(tmp, "adapter_crud_gen_test.go")
	if err := generateFiles(implOut, testOut); err != nil {
		t.Fatalf("generateFiles: %v", err)
	}
	for _, pair := range [][2]string{
		{implOut, filepath.Join("..", "..", "internal", "httpapi", "control", "adapter_crud.gen.go")},
		{testOut, filepath.Join("..", "..", "internal", "httpapi", "control", "adapter_crud_gen_test.go")},
	} {
		got, err := os.ReadFile(pair[0])
		if err != nil {
			t.Fatal(err)
		}
		want, err := os.ReadFile(pair[1])
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != string(want) {
			t.Fatalf("%s differs from committed %s", pair[0], pair[1])
		}
	}
	if got := lowerFirst(""); got != "" {
		t.Fatalf("lowerFirst empty = %q", got)
	}
}
