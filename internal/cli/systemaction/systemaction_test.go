package systemaction

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/spf13/pflag"
)

func TestFlagsBuildBody(t *testing.T) {
	t.Run("empty_drain_returns_nil", func(t *testing.T) {
		fs := pflag.NewFlagSet("drain", pflag.ContinueOnError)
		f := Register(fs, "drain")
		if err := fs.Parse(nil); err != nil {
			t.Fatalf("parse: %v", err)
		}
		body, err := f.BuildBody()
		if err != nil || body != nil {
			t.Fatalf("body=%q err=%v; want nil, nil", body, err)
		}
	})

	t.Run("pause_reason_trimmed_and_whitespace_omitted", func(t *testing.T) {
		fs := pflag.NewFlagSet("pause", pflag.ContinueOnError)
		f := Register(fs, "pause")
		if err := fs.Parse([]string{"--reason", "  kernel patch  "}); err != nil {
			t.Fatalf("parse: %v", err)
		}
		body, err := f.BuildBody()
		if err != nil {
			t.Fatalf("BuildBody: %v", err)
		}
		var got map[string]any
		if err := json.Unmarshal(body, &got); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if len(got) != 1 || got["reason"] != "kernel patch" {
			t.Fatalf("got=%v", got)
		}

		fsBlank := pflag.NewFlagSet("pause", pflag.ContinueOnError)
		fBlank := Register(fsBlank, "pause")
		if err := fsBlank.Parse([]string{"--reason", "   "}); err != nil {
			t.Fatalf("parse blank: %v", err)
		}
		body, err = fBlank.BuildBody()
		if err != nil || body != nil {
			t.Fatalf("blank body=%q err=%v; want nil, nil", body, err)
		}
	})

	t.Run("drain_all_fields", func(t *testing.T) {
		fs := pflag.NewFlagSet("drain", pflag.ContinueOnError)
		f := Register(fs, "drain")
		if err := fs.Parse([]string{"--reason", "maint", "--deadline-seconds", "60", "--force"}); err != nil {
			t.Fatalf("parse: %v", err)
		}
		body, err := f.BuildBody()
		if err != nil {
			t.Fatalf("BuildBody: %v", err)
		}
		var got map[string]any
		if err := json.Unmarshal(body, &got); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if got["reason"] != "maint" || got["deadline_seconds"] != float64(60) || got["force"] != true {
			t.Fatalf("got=%v", got)
		}
	})

	t.Run("validation_errors", func(t *testing.T) {
		fsNeg := pflag.NewFlagSet("drain", pflag.ContinueOnError)
		fNeg := Register(fsNeg, "drain")
		if err := fsNeg.Parse([]string{"--deadline-seconds", "-1"}); err != nil {
			t.Fatalf("parse: %v", err)
		}
		if _, err := fNeg.BuildBody(); err == nil {
			t.Fatal("expected negative deadline error")
		}

		fsLong := pflag.NewFlagSet("pause", pflag.ContinueOnError)
		fLong := Register(fsLong, "pause")
		if err := fsLong.Parse([]string{"--reason", strings.Repeat("x", MaxReasonLen+1)}); err != nil {
			t.Fatalf("parse: %v", err)
		}
		if _, err := fLong.BuildBody(); err == nil {
			t.Fatal("expected overlong reason error")
		}
	})
}
