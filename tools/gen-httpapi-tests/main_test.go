package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestGenerateMatchesCommittedTransportTests(t *testing.T) {
	for _, plane := range []string{"control", "node", "telemetry"} {
		t.Run(plane, func(t *testing.T) {
			dir := filepath.Join("..", "..", "internal", "httpapi", plane)
			inPath := filepath.Join(dir, "server.gen.go")
			wantPath := filepath.Join(dir, "transport_gen_test.go")
			outPath := filepath.Join(t.TempDir(), "transport_gen_test.go")
			if err := run(inPath, outPath); err != nil {
				t.Fatalf("run(%s): %v", plane, err)
			}
			got, err := os.ReadFile(outPath)
			if err != nil {
				t.Fatal(err)
			}
			want, err := os.ReadFile(wantPath)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != string(want) {
				t.Fatalf("%s: generated transport_gen_test.go differs from committed file", plane)
			}
		})
	}
}

func TestGenerateErrors(t *testing.T) {
	if _, err := generate("not go"); err == nil {
		t.Fatal("expected error for missing package")
	}
	if _, err := generate("package control\n"); err == nil {
		t.Fatal("expected error for missing routes/responses")
	}
	if err := run(filepath.Join(t.TempDir(), "missing.go"), filepath.Join(t.TempDir(), "out.go")); err == nil {
		t.Fatal("expected error for missing input file")
	}
}
