package sdk_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/pkg/sdk"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/sdk/control"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/sdk/node"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/sdk/telemetry"
)

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("read failed") }

type staticRoundTripper struct {
	status      int
	contentType string
	body        []byte
	bodyErr     bool
	err         error
}

func (s *staticRoundTripper) RoundTrip(*http.Request) (*http.Response, error) {
	if s.err != nil {
		return nil, s.err
	}
	hdr := make(http.Header)
	if s.contentType != "" {
		hdr.Set("Content-Type", s.contentType)
	}
	rc := io.NopCloser(bytes.NewReader(s.body))
	if s.bodyErr {
		rc = io.NopCloser(errReader{})
	}
	return &http.Response{
		StatusCode: s.status,
		Status:     http.StatusText(s.status),
		Header:     hdr,
		Body:       rc,
	}, nil
}

func sampleValue(t reflect.Type, depth int) reflect.Value {
	if depth > 2 {
		return reflect.Zero(t)
	}
	if t == reflect.TypeOf((*context.Context)(nil)).Elem() {
		return reflect.ValueOf(context.Background())
	}
	if t == reflect.TypeOf((*io.Reader)(nil)).Elem() {
		return reflect.ValueOf(io.Reader(strings.NewReader(`{}`)))
	}
	if t == reflect.TypeOf(time.Time{}) {
		return reflect.ValueOf(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	}
	switch t.Kind() {
	case reflect.String:
		v := reflect.New(t).Elem()
		v.SetString("sample")
		return v
	case reflect.Bool:
		v := reflect.New(t).Elem()
		v.SetBool(true)
		return v
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v := reflect.New(t).Elem()
		v.SetInt(1)
		return v
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v := reflect.New(t).Elem()
		v.SetUint(1)
		return v
	case reflect.Float32, reflect.Float64:
		v := reflect.New(t).Elem()
		v.SetFloat(1)
		return v
	case reflect.Pointer:
		elem := reflect.New(t.Elem())
		elem.Elem().Set(sampleValue(t.Elem(), depth+1))
		return elem
	case reflect.Slice:
		if t == reflect.TypeOf([]byte(nil)) {
			return reflect.ValueOf([]byte(`{}`))
		}
		s := reflect.MakeSlice(t, 1, 1)
		s.Index(0).Set(sampleValue(t.Elem(), depth+1))
		return s
	case reflect.Map:
		m := reflect.MakeMap(t)
		m.SetMapIndex(sampleValue(t.Key(), depth+1), sampleValue(t.Elem(), depth+1))
		return m
	case reflect.Struct:
		v := reflect.New(t).Elem()
		for i := range t.NumField() {
			f := t.Field(i)
			if !f.IsExported() {
				continue
			}
			v.Field(i).Set(sampleValue(f.Type, depth+1))
		}
		return v
	default:
		return reflect.Zero(t)
	}
}

func exerciseResponse(v reflect.Value) {
	if !v.IsValid() || (v.Kind() == reflect.Pointer && v.IsNil()) {
		return
	}
	for _, target := range []reflect.Value{v, reflect.New(v.Type().Elem())} {
		tt := target.Type()
		for i := range tt.NumMethod() {
			m := tt.Method(i)
			if m.Type.NumIn() == 1 {
				_ = target.Method(i).Call(nil)
			}
		}
	}
}

func exerciseClient(t *testing.T, client any, rt *staticRoundTripper) {
	t.Helper()
	cv := reflect.ValueOf(client)
	ct := cv.Type()
	scenarios := []struct {
		status  int
		ct      string
		body    []byte
		bodyErr bool
		err     error
	}{
		{http.StatusOK, "application/json", []byte(`{}`), false, nil},
		{http.StatusCreated, "application/json", []byte(`{}`), false, nil},
		{http.StatusAccepted, "application/json", []byte(`{}`), false, nil},
		{http.StatusNoContent, "", nil, false, nil},
		{http.StatusBadRequest, "application/problem+json", []byte(`{}`), false, nil},
		{http.StatusUnauthorized, "application/problem+json", []byte(`{}`), false, nil},
		{http.StatusForbidden, "application/problem+json", []byte(`{}`), false, nil},
		{http.StatusNotFound, "application/problem+json", []byte(`{}`), false, nil},
		{http.StatusConflict, "application/problem+json", []byte(`{}`), false, nil},
		{http.StatusPreconditionFailed, "application/problem+json", []byte(`{}`), false, nil},
		{http.StatusUnprocessableEntity, "application/problem+json", []byte(`{}`), false, nil},
		{http.StatusPreconditionRequired, "application/problem+json", []byte(`{}`), false, nil},
		{http.StatusTooManyRequests, "application/problem+json", []byte(`{}`), false, nil},
		{http.StatusInternalServerError, "application/problem+json", []byte(`{}`), false, nil},
		{http.StatusServiceUnavailable, "application/problem+json", []byte(`{}`), false, nil},
		{http.StatusTeapot, "application/problem+json", []byte(`{}`), false, nil},
		{http.StatusOK, "application/json", []byte(`{invalid`), false, nil},
		{http.StatusCreated, "application/json", []byte(`{invalid`), false, nil},
		{http.StatusAccepted, "application/json", []byte(`{invalid`), false, nil},
		{http.StatusBadRequest, "application/problem+json", []byte(`{invalid`), false, nil},
		{http.StatusUnauthorized, "application/problem+json", []byte(`{invalid`), false, nil},
		{http.StatusForbidden, "application/problem+json", []byte(`{invalid`), false, nil},
		{http.StatusNotFound, "application/problem+json", []byte(`{invalid`), false, nil},
		{http.StatusConflict, "application/problem+json", []byte(`{invalid`), false, nil},
		{http.StatusPreconditionFailed, "application/problem+json", []byte(`{invalid`), false, nil},
		{http.StatusUnprocessableEntity, "application/problem+json", []byte(`{invalid`), false, nil},
		{http.StatusPreconditionRequired, "application/problem+json", []byte(`{invalid`), false, nil},
		{http.StatusTooManyRequests, "application/problem+json", []byte(`{invalid`), false, nil},
		{http.StatusInternalServerError, "application/problem+json", []byte(`{invalid`), false, nil},
		{http.StatusServiceUnavailable, "application/problem+json", []byte(`{invalid`), false, nil},
		{http.StatusTeapot, "application/problem+json", []byte(`{invalid`), false, nil},
		{http.StatusOK, "application/json", nil, true, nil},
		{0, "", nil, false, errors.New("boom")},
	}

	for i := range ct.NumMethod() {
		m := ct.Method(i)
		if !strings.HasSuffix(m.Name, "WithResponse") {
			continue
		}
		mt := m.Type
		args := make([]reflect.Value, 0, mt.NumIn()-1)
		for j := 1; j < mt.NumIn(); j++ {
			if mt.IsVariadic() && j == mt.NumIn()-1 {
				continue
			}
			args = append(args, sampleValue(mt.In(j), 0))
		}
		for idx, sc := range scenarios {
			rt.status = sc.status
			rt.contentType = sc.ct
			rt.body = sc.body
			rt.bodyErr = sc.bodyErr
			rt.err = sc.err
			// Rebuild io.Reader arguments for each invocation.
			for j := 1; j < mt.NumIn(); j++ {
				if mt.IsVariadic() && j == mt.NumIn()-1 {
					continue
				}
				if mt.In(j) == reflect.TypeOf((*io.Reader)(nil)).Elem() {
					args[j-1] = reflect.ValueOf(io.Reader(strings.NewReader(`{}`)))
				}
			}
			res := cv.Method(i).Call(args)
			if idx == 0 && len(res) > 0 {
				exerciseResponse(res[0])
			}
		}
	}
}

func TestGeneratedSDKClientsCoverage(t *testing.T) {
	rt := &staticRoundTripper{status: http.StatusOK, contentType: "application/json", body: []byte(`{}`)}
	hc := &http.Client{Transport: rt}
	cfg := sdk.Config{
		ServerURL:  "https://orchestra.example.test",
		HTTPClient: hc,
		TokenProvider: func(context.Context) (string, error) {
			return "test-token", nil
		},
	}

	ctrl, err := sdk.NewControlClient(cfg)
	if err != nil {
		t.Fatalf("NewControlClient: %v", err)
	}
	exerciseClient(t, ctrl, rt)

	nd, err := sdk.NewNodeClient(cfg)
	if err != nil {
		t.Fatalf("NewNodeClient: %v", err)
	}
	exerciseClient(t, nd, rt)

	tel, err := sdk.NewTelemetryClient(cfg)
	if err != nil {
		t.Fatalf("NewTelemetryClient: %v", err)
	}
	exerciseClient(t, tel, rt)

	// Exercise NewClient options and trailing-slash/error branches.
	if _, err := control.NewClient("https://orchestra.example.test/", control.WithBaseURL("https://orchestra.example.test")); err != nil {
		t.Fatalf("control.NewClient: %v", err)
	}
	if _, err := node.NewClient("https://orchestra.example.test/", node.WithBaseURL("https://orchestra.example.test")); err != nil {
		t.Fatalf("node.NewClient: %v", err)
	}
	if _, err := telemetry.NewClient("https://orchestra.example.test/", telemetry.WithBaseURL("https://orchestra.example.test")); err != nil {
		t.Fatalf("telemetry.NewClient: %v", err)
	}
}
