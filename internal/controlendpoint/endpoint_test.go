package controlendpoint

import (
	"strings"
	"testing"
)

func TestValidate(t *testing.T) {
	tests := []struct {
		name      string
		candidate string
		want      string
		wantErr   string
	}{
		{"https origin", "https://control.example.test/", "https://control.example.test", ""},
		{"loopback http", "http://127.0.0.1:8080/", "http://127.0.0.1:8080", ""},
		{"localhost http", "http://localhost:8080", "http://localhost:8080", ""},
		{"remote http", "http://192.0.2.10:8080", "", "scheme must be https"},
		{"userinfo", "https://user:secret@control.example.test", "", "without userinfo"},
		{"query", "https://control.example.test?x=1", "", "without userinfo"},
		{"relative", "control.example.test", "", "without userinfo"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Validate(tt.candidate)
			if tt.wantErr == "" {
				if err != nil || got != tt.want {
					t.Fatalf("Validate()=%q, %v; want %q", got, err, tt.want)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("err=%v; want %q", err, tt.wantErr)
			}
		})
	}
}
