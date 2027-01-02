package clientctx

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestParseValidation(t *testing.T) {
	t.Parallel()

	got := Parse("display_mode=standalone; viewport_class=compact; app_version=0.1.0")
	if got.DisplayMode != "standalone" || got.ViewportClass != "compact" || got.ClientRelease != "0.1.0" {
		t.Fatalf("Parse valid = %+v", got)
	}

	alias := Parse("display_mode=MINIMAL-UI;viewport_class=MOBILE;client_release=2.4.1-rc.1;ignored=foo;noequals")
	if alias.DisplayMode != "minimal-ui" || alias.ViewportClass != "mobile" || alias.ClientRelease != "2.4.1-rc.1" {
		t.Fatalf("Parse alias = %+v", alias)
	}

	for _, bad := range []string{
		"",
		"   ",
		strings.Repeat("a", maxHeaderBytes+1),
		"display_mode=standalone\r\nX-Injected: 1",
		"display_mode=evil;viewport_class=huge;app_version=alice@example.com",
		"app_version=has spaces",
	} {
		if parsed := Parse(bad); !parsed.IsZero() {
			t.Errorf("Parse(%q) = %+v; want zero", bad, parsed)
		}
	}
}

func TestContextAndRequestHelpers(t *testing.T) {
	t.Parallel()

	if !FromContext(context.Background()).IsZero() || !FromRequest(nil).IsZero() {
		t.Fatal("empty context/request should yield zero Context")
	}
	cc := Context{DisplayMode: "standalone", ViewportClass: "compact", ClientRelease: "0.1.0"}
	ctx := With(context.Background(), cc)
	if got := FromContext(ctx); got != cc {
		t.Fatalf("FromContext = %+v; want %+v", got, cc)
	}
	req := httptest.NewRequest(http.MethodGet, "/v1/control/jobs", nil).WithContext(ctx)
	if got := FromRequest(req); got != cc {
		t.Fatalf("FromRequest(ctx) = %+v; want %+v", got, cc)
	}
	req2 := httptest.NewRequest(http.MethodGet, "/v1/control/jobs", nil)
	req2.Header.Set(HeaderName, "display_mode=browser;viewport_class=expanded;app_version=1.0.0")
	if got := FromRequest(req2); got.DisplayMode != "browser" || got.ViewportClass != "expanded" || got.ClientRelease != "1.0.0" {
		t.Fatalf("FromRequest(header) = %+v", got)
	}

	attrs := cc.AppendLogAttrs(nil)
	if len(attrs) != 3 {
		t.Fatalf("AppendLogAttrs len = %d; want 3", len(attrs))
	}
	if got := (Context{}).AppendLogAttrs(nil); len(got) != 0 {
		t.Fatalf("zero Context AppendLogAttrs len = %d; want 0", len(got))
	}
	if got := With(context.Background(), Context{}); !FromContext(got).IsZero() {
		t.Fatal("With(zero) should not attach context")
	}
	if got := Parse("display_mode=standalone;a=1;b=2;c=3;d=4;e=5;f=6;g=7;viewport_class=compact"); got.DisplayMode != "standalone" || got.ViewportClass != "" {
		t.Fatalf("maxPairs truncation unexpected: %+v", got)
	}
}
