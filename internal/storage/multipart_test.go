package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

type fakePart struct {
	num  int32
	size int64
}

type fakeAPI struct {
	creates      []*s3.CreateMultipartUploadInput
	createErr    error
	createNoID   bool
	createNilOut bool
	parts        []fakePart
	partErrAt    int32
	partErr      error
	etagMissing  bool
	completeErr  error
	completed    []*s3.CompleteMultipartUploadInput
	aborted      []*s3.AbortMultipartUploadInput
	abortErr     error
}

func (f *fakeAPI) CreateMultipartUpload(_ context.Context, in *s3.CreateMultipartUploadInput, _ ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error) {
	f.creates = append(f.creates, in)
	if f.createErr != nil {
		return nil, f.createErr
	}
	if f.createNilOut {
		return nil, nil
	}
	if f.createNoID {
		return &s3.CreateMultipartUploadOutput{}, nil
	}
	return &s3.CreateMultipartUploadOutput{UploadId: aws.String("upload-1")}, nil
}

func (f *fakeAPI) UploadPart(_ context.Context, in *s3.UploadPartInput, _ ...func(*s3.Options)) (*s3.UploadPartOutput, error) {
	num := int32(0)
	if in.PartNumber != nil {
		num = *in.PartNumber
	}
	if f.partErrAt == num && f.partErr != nil {
		return nil, f.partErr
	}
	size, err := io.Copy(io.Discard, in.Body)
	if err != nil {
		return nil, err
	}
	f.parts = append(f.parts, fakePart{num: num, size: size})
	if f.etagMissing {
		return &s3.UploadPartOutput{}, nil
	}
	return &s3.UploadPartOutput{ETag: aws.String(fmt.Sprintf(`"etag-%d"`, num))}, nil
}

func (f *fakeAPI) CompleteMultipartUpload(_ context.Context, in *s3.CompleteMultipartUploadInput, _ ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error) {
	f.completed = append(f.completed, in)
	if f.completeErr != nil {
		return nil, f.completeErr
	}
	return &s3.CompleteMultipartUploadOutput{}, nil
}

func (f *fakeAPI) AbortMultipartUpload(_ context.Context, in *s3.AbortMultipartUploadInput, _ ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error) {
	f.aborted = append(f.aborted, in)
	if f.abortErr != nil {
		return nil, f.abortErr
	}
	return &s3.AbortMultipartUploadOutput{}, nil
}

// patternReader generates a deterministic byte stream without allocating.
type patternReader struct {
	remaining int64
	state     uint32
}

func (p *patternReader) Read(b []byte) (int, error) {
	if p.remaining <= 0 {
		return 0, io.EOF
	}
	if int64(len(b)) > p.remaining {
		b = b[:p.remaining]
	}
	for i := range b {
		p.state = p.state*1664525 + 1013904223
		b[i] = byte(p.state >> 24)
	}
	p.remaining -= int64(len(b))
	return len(b), nil
}

// stuckReader always returns (0, nil): a reader that never makes progress.
type stuckReader struct{}

func (stuckReader) Read([]byte) (int, error) { return 0, nil }

type errReader struct{ err error }

func (r errReader) Read([]byte) (int, error) { return 0, r.err }

// partialErrReader returns a few bytes first, then fails: io.ReadFull would
// mask this failure as ErrUnexpectedEOF, the real error must survive.
type partialErrReader struct {
	n       int
	err     error
	deliver bool
}

func (r *partialErrReader) Read(b []byte) (int, error) {
	if !r.deliver {
		r.deliver = true
		n := min(r.n, len(b))
		for i := range b[:n] {
			b[i] = 'x'
		}
		return n, nil
	}
	return 0, r.err
}

// blockingAbortAPI blocks in AbortMultipartUpload until its context expires.
type blockingAbortAPI struct {
	fakeAPI
}

func (b *blockingAbortAPI) AbortMultipartUpload(ctx context.Context, in *s3.AbortMultipartUploadInput, _ ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error) {
	<-ctx.Done()
	b.aborted = append(b.aborted, in)
	return nil, ctx.Err()
}

func TestUploadReaderErrorPreservedAfterPartialRead(t *testing.T) {
	realErr := errors.New("disk exploded")
	api := &fakeAPI{}
	store := newTestStore(t, api)
	_, err := store.Upload(t.Context(), ScopeTrusted, "t1", "k.bin", ObjectAttrs{},
		&partialErrReader{n: 3, err: realErr}, -1)
	if !errors.Is(err, realErr) {
		t.Fatalf("err = %v; want the reader's own error", err)
	}
	if len(api.aborted) != 1 {
		t.Fatalf("aborts = %d; want 1", len(api.aborted))
	}
}

func TestUploadAbortContextBounded(t *testing.T) {
	api := &blockingAbortAPI{fakeAPI: fakeAPI{partErrAt: 1, partErr: errors.New("part fail")}}
	cfg := testConfig()
	cfg.AbortTimeout = 50 * time.Millisecond
	store, err := newWithAPI(api, cfg)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	_, err = store.Upload(t.Context(), ScopeTrusted, "t1", "k.bin", ObjectAttrs{},
		strings.NewReader("hello world"), -1)
	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v; want deadline exceeded joined into the failure", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("abort took %v; cleanup was not bounded", elapsed)
	}
	if len(api.aborted) != 1 {
		t.Fatalf("aborts = %d; want 1", len(api.aborted))
	}
}

func TestPartChunkerNoProgress(t *testing.T) {
	chunker := newPartChunker(stuckReader{}, 4)
	if _, _, err := chunker.next(); !errors.Is(err, io.ErrNoProgress) {
		t.Fatalf("err = %v; want io.ErrNoProgress", err)
	}
}

func newTestStore(t *testing.T, api MultipartAPI) *Store {
	t.Helper()
	store, err := newWithAPI(api, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func TestUploadKnownSize(t *testing.T) {
	api := &fakeAPI{}
	store := newTestStore(t, api)
	store.partSize = 5 << 20
	const size = int64(12 << 20)
	body := &patternReader{remaining: size, state: 7}

	res, err := store.Upload(t.Context(), ScopeTrusted, "tnt_01J", "artifact/blob.bin",
		ObjectAttrs{ContentType: "application/octet-stream", Metadata: map[string]string{"k": "v"}},
		body, size)
	if err != nil {
		t.Fatal(err)
	}
	if res.Parts != 3 || res.Bytes != size {
		t.Fatalf("result = %+v", res)
	}
	if want := "cache/trusted/tnt_01J/artifact/blob.bin"; res.Key != want {
		t.Fatalf("key = %q; want %q", res.Key, want)
	}
	if len(api.creates) != 1 {
		t.Fatalf("creates = %d", len(api.creates))
	}
	create := api.creates[0]
	if *create.Bucket != "chef-cache" || *create.Key != res.Key {
		t.Fatalf("create input = %+v", create)
	}
	if *create.ContentType != "application/octet-stream" || create.Metadata["k"] != "v" {
		t.Fatalf("create attrs = %+v", create)
	}
	wantSizes := []int64{5 << 20, 5 << 20, 2 << 20}
	if len(api.parts) != 3 {
		t.Fatalf("parts = %d", len(api.parts))
	}
	for i, p := range api.parts {
		if p.num != int32(i+1) || p.size != wantSizes[i] {
			t.Fatalf("part %d = %+v; want num %d size %d", i, p, i+1, wantSizes[i])
		}
	}
	if len(api.completed) != 1 {
		t.Fatalf("completed = %d", len(api.completed))
	}
	mpu := api.completed[0].MultipartUpload
	if mpu == nil || len(mpu.Parts) != 3 {
		t.Fatalf("completed parts = %+v", mpu)
	}
	for i, cp := range mpu.Parts {
		if *cp.PartNumber != int32(i+1) || *cp.ETag != fmt.Sprintf(`"etag-%d"`, i+1) {
			t.Fatalf("completed part %d = %+v", i, cp)
		}
	}
	if len(api.aborted) != 0 {
		t.Fatal("unexpected abort")
	}
}

func TestUploadSingleSmallPart(t *testing.T) {
	api := &fakeAPI{}
	store := newTestStore(t, api)
	const size = int64(100)
	res, err := store.Upload(t.Context(), ScopeUntrusted, "t1", "small.bin", ObjectAttrs{},
		bytes.NewReader(bytes.Repeat([]byte("x"), int(size))), size)
	if err != nil {
		t.Fatal(err)
	}
	if res.Parts != 1 || len(api.parts) != 1 || api.parts[0].size != size {
		t.Fatalf("result = %+v, parts = %+v", res, api.parts)
	}
}

func TestUploadStreamsWithoutFullBuffer(t *testing.T) {
	api := &fakeAPI{}
	store := newTestStore(t, api)
	store.partSize = 32 << 20
	const mib = int64(1 << 20)
	const size = 150 * mib

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	res, err := store.Upload(t.Context(), ScopeTrusted, "t1", "big/blob",
		ObjectAttrs{}, &patternReader{remaining: size, state: 3}, -1)
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatal(err)
	}
	if res.Parts != 5 || res.Bytes != size {
		t.Fatalf("result = %+v; want 5 parts / %d bytes", res, size)
	}
	wantSizes := []int64{32 * mib, 32 * mib, 32 * mib, 32 * mib, 22 * mib}
	for i, p := range api.parts {
		if p.size != wantSizes[i] {
			t.Fatalf("part %d size = %d; want %d", i, p.size, wantSizes[i])
		}
	}
	allocated := after.TotalAlloc - before.TotalAlloc
	if allocated > 100<<20 {
		t.Fatalf("upload allocated %d bytes; stream was %d", allocated, size)
	}
}

func TestUploadBoundaryRejections(t *testing.T) {
	api := &fakeAPI{}
	store := newTestStore(t, api)
	store.partSize = MinMultipartPartBytes
	body := &patternReader{remaining: 1, state: 1}

	if _, err := store.Upload(t.Context(), ScopeTrusted, "t1", "k", ObjectAttrs{}, nil, -1); err == nil {
		t.Fatal("expected nil body error")
	}
	if _, err := store.Upload(t.Context(), ScopeTrusted, "t1", "k", ObjectAttrs{}, body, 0); err == nil {
		t.Fatal("expected empty object error")
	}
	tooBig := int64(MaxMultipartParts)*MinMultipartPartBytes + 1
	if _, err := store.Upload(t.Context(), ScopeTrusted, "t1", "k", ObjectAttrs{}, body, tooBig); err == nil {
		t.Fatal("expected too-many-parts error")
	}
	if len(api.creates) != 0 {
		t.Fatal("rejected uploads must not reach the API")
	}

	// Exactly at the part budget the pre-check passes; lowering maxParts makes
	// the same calculation fail cheaply.
	maxSize := int64(MaxMultipartParts) * MinMultipartPartBytes
	if partsFor(maxSize, MinMultipartPartBytes) != MaxMultipartParts {
		t.Fatal("boundary part count wrong")
	}
	if partsFor(maxSize+1, MinMultipartPartBytes) != MaxMultipartParts+1 {
		t.Fatal("boundary+1 part count wrong")
	}
	store.maxParts = 2
	if _, err := store.Upload(t.Context(), ScopeTrusted, "t1", "k", ObjectAttrs{},
		&patternReader{remaining: 3 * MinMultipartPartBytes, state: 1}, -1); err == nil {
		t.Fatal("expected dynamic part-budget abort")
	}
	if len(api.aborted) != 1 {
		t.Fatalf("aborted = %d; want 1", len(api.aborted))
	}
}

func TestUploadAbortsOnPartError(t *testing.T) {
	api := &fakeAPI{partErrAt: 2, partErr: errors.New("boom")}
	store := newTestStore(t, api)
	store.partSize = 1 << 20
	_, err := store.Upload(t.Context(), ScopeTrusted, "t1", "k", ObjectAttrs{},
		&patternReader{remaining: 3 << 20, state: 1}, -1)
	if err == nil || !strings.Contains(err.Error(), "upload part 2") {
		t.Fatalf("err = %v", err)
	}
	if len(api.aborted) != 1 || *api.aborted[0].UploadId != "upload-1" {
		t.Fatalf("aborted = %+v", api.aborted)
	}
	if len(api.completed) != 0 {
		t.Fatal("completed after failure")
	}
}

func TestUploadAbortsOnCompleteError(t *testing.T) {
	api := &fakeAPI{completeErr: errors.New("complete failed")}
	store := newTestStore(t, api)
	_, err := store.Upload(t.Context(), ScopeTrusted, "t1", "k", ObjectAttrs{},
		&patternReader{remaining: 1 << 20, state: 1}, -1)
	if err == nil || !strings.Contains(err.Error(), "complete multipart upload") {
		t.Fatalf("err = %v", err)
	}
	if len(api.aborted) != 1 {
		t.Fatalf("aborted = %d", len(api.aborted))
	}
}

func TestUploadAbortsOnEmptyUnknownStream(t *testing.T) {
	api := &fakeAPI{}
	store := newTestStore(t, api)
	_, err := store.Upload(t.Context(), ScopeTrusted, "t1", "k", ObjectAttrs{},
		&patternReader{remaining: 0, state: 1}, -1)
	if err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("err = %v", err)
	}
	if len(api.aborted) != 1 {
		t.Fatalf("aborted = %d", len(api.aborted))
	}
}

func TestUploadCreateFailures(t *testing.T) {
	for _, tt := range []struct {
		name string
		api  *fakeAPI
		want string
	}{
		{"create error", &fakeAPI{createErr: errors.New("no bucket")}, "create multipart upload"},
		{"nil output", &fakeAPI{createNilOut: true}, "no upload id"},
		{"empty upload id", &fakeAPI{createNoID: true}, "no upload id"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store := newTestStore(t, tt.api)
			_, err := store.Upload(t.Context(), ScopeTrusted, "t1", "k", ObjectAttrs{},
				&patternReader{remaining: 1, state: 1}, -1)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v", err)
			}
			if len(tt.api.aborted) != 0 {
				t.Fatal("aborted without upload id")
			}
		})
	}
}

func TestUploadETagMissingAborts(t *testing.T) {
	api := &fakeAPI{etagMissing: true}
	store := newTestStore(t, api)
	_, err := store.Upload(t.Context(), ScopeTrusted, "t1", "k", ObjectAttrs{},
		&patternReader{remaining: 1, state: 1}, -1)
	if err == nil || !strings.Contains(err.Error(), "no ETag") {
		t.Fatalf("err = %v", err)
	}
	if len(api.aborted) != 1 {
		t.Fatalf("aborted = %d", len(api.aborted))
	}
}

func TestUploadSizeMismatchAborts(t *testing.T) {
	api := &fakeAPI{}
	store := newTestStore(t, api)
	_, err := store.Upload(t.Context(), ScopeTrusted, "t1", "k", ObjectAttrs{},
		&patternReader{remaining: 8, state: 1}, 10)
	if err == nil || !strings.Contains(err.Error(), "declared size") {
		t.Fatalf("err = %v", err)
	}
	if len(api.aborted) != 1 || len(api.completed) != 0 {
		t.Fatalf("aborted=%d completed=%d", len(api.aborted), len(api.completed))
	}
}

func TestUploadAbortErrorJoined(t *testing.T) {
	api := &fakeAPI{partErrAt: 1, partErr: errors.New("part failed"), abortErr: errors.New("abort failed")}
	store := newTestStore(t, api)
	_, err := store.Upload(t.Context(), ScopeTrusted, "t1", "k", ObjectAttrs{},
		&patternReader{remaining: 1, state: 1}, -1)
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "part failed") || !strings.Contains(err.Error(), "abort failed") {
		t.Fatalf("err = %v; want both failures", err)
	}
}

func TestUploadStreamReadErrorAborts(t *testing.T) {
	api := &fakeAPI{}
	store := newTestStore(t, api)
	store.partSize = 4
	broken := io.MultiReader(bytes.NewReader([]byte("ab")), errReader{err: errors.New("disk gone")})
	_, err := store.Upload(t.Context(), ScopeTrusted, "t1", "k", ObjectAttrs{}, broken, -1)
	if err == nil || !strings.Contains(err.Error(), "read upload stream") {
		t.Fatalf("err = %v", err)
	}
	if len(api.aborted) != 1 {
		t.Fatalf("aborted = %d", len(api.aborted))
	}
}

func TestUploadResolveErrorSkipsAPI(t *testing.T) {
	api := &fakeAPI{}
	store := newTestStore(t, api)
	if _, err := store.Upload(t.Context(), ScopeTrusted, "t1", "../escape", ObjectAttrs{},
		&patternReader{remaining: 1, state: 1}, -1); err == nil {
		t.Fatal("expected traversal rejection")
	}
	if len(api.creates) != 0 {
		t.Fatal("isolation violation reached the API")
	}
}

func TestStoreGuardDelegates(t *testing.T) {
	store := newTestStore(t, &fakeAPI{})
	key, err := store.ResolveKey(ScopeUntrusted, "t9", "a/b")
	if err != nil {
		t.Fatal(err)
	}
	if want := "cache/untrusted/t9/a/b"; key != want {
		t.Fatalf("ResolveKey = %q; want %q", key, want)
	}
	if err := store.AuthorizeKey(ScopeUntrusted, "t9", key); err != nil {
		t.Fatal(err)
	}
	if err := store.AuthorizeKey(ScopeTrusted, "t9", key); err == nil {
		t.Fatal("cross-scope authorization allowed")
	}
	prefix, err := store.NamespacePrefix(ScopeTrusted, "t9")
	if err != nil {
		t.Fatal(err)
	}
	if want := "cache/trusted/t9/"; prefix != want {
		t.Fatalf("NamespacePrefix = %q; want %q", prefix, want)
	}
}

func TestPartChunker(t *testing.T) {
	for _, tt := range []struct {
		name      string
		data      string
		partSize  int64
		wantSizes []int
	}{
		{"empty", "", 4, nil},
		{"single short", "abc", 4, []int{3}},
		{"exact part", "abcd", 4, []int{4}},
		{"two parts", "abcdefgh", 4, []int{4, 4}},
		{"part plus one", "abcde", 4, []int{4, 1}},
		{"three parts remainder", "abcdefghi", 4, []int{4, 4, 1}},
		{"large part size", "hello world", 64, []int{11}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			chunker := newPartChunker(strings.NewReader(tt.data), tt.partSize)
			var got []int
			var joined strings.Builder
			for {
				chunk, last, err := chunker.next()
				if err != nil {
					t.Fatal(err)
				}
				if len(chunk) == 0 {
					if !last {
						t.Fatal("empty chunk without last flag")
					}
					break
				}
				got = append(got, len(chunk))
				joined.Write(chunk)
				if last {
					// drain check: next call must signal clean end
					chunk, last, err = chunker.next()
					if err != nil {
						t.Fatal(err)
					}
					if len(chunk) != 0 || !last {
						t.Fatal("expected clean end after last chunk")
					}
					break
				}
			}
			if joined.String() != tt.data {
				t.Fatalf("reassembled %q; want %q", joined.String(), tt.data)
			}
			if len(got) != len(tt.wantSizes) {
				t.Fatalf("sizes = %v; want %v", got, tt.wantSizes)
			}
			for i := range got {
				if got[i] != tt.wantSizes[i] {
					t.Fatalf("sizes = %v; want %v", got, tt.wantSizes)
				}
			}
		})
	}
}

func TestPartChunkerReadError(t *testing.T) {
	chunker := newPartChunker(errReader{err: errors.New("nope")}, 4)
	if _, _, err := chunker.next(); err == nil || !strings.Contains(err.Error(), "nope") {
		t.Fatalf("err = %v", err)
	}
}

func TestUploadUserAgentEndToEnd(t *testing.T) {
	var mu sync.Mutex
	var agents, requests []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		agents = append(agents, r.Header.Get("User-Agent"))
		requests = append(requests, r.Method+" "+r.URL.RequestURI())
		mu.Unlock()
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodPost && q.Has("uploads"):
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Bucket>chef-cache</Bucket><Key>k</Key><UploadId>e2e-upload</UploadId></InitiateMultipartUploadResult>`))
		case r.Method == http.MethodPut && q.Has("partNumber"):
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("ETag", `"e2e-etag"`)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && q.Has("uploadId"):
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Location>l</Location><Bucket>b</Bucket><Key>k</Key><ETag>"e"</ETag></CompleteMultipartUploadResult>`))
		case r.Method == http.MethodDelete && q.Has("uploadId"):
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()

	cfg := testConfig()
	cfg.Endpoint = server.URL
	cfg.Version = "9.9.9"
	store, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	const mib = int64(1 << 20)
	res, err := store.Upload(t.Context(), ScopeTrusted, "t1", "artifact.bin",
		ObjectAttrs{ContentType: "application/octet-stream"},
		&patternReader{remaining: 6 * mib, state: 5}, 6*mib)
	if err != nil {
		t.Fatal(err)
	}
	if res.Parts != 2 || res.Bytes != 6*mib {
		t.Fatalf("result = %+v", res)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(agents) == 0 {
		t.Fatal("no requests recorded")
	}
	for i, ua := range agents {
		if ua != "chefgroep-exec-storage/9.9.9" {
			t.Fatalf("request %d User-Agent = %q", i, ua)
		}
	}
	joined := strings.Join(requests, "\n")
	for _, want := range []string{"?uploads", "partNumber=1", "partNumber=2", "uploadId=e2e-upload"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("requests missing %q:\n%s", want, joined)
		}
	}
	if !strings.Contains(requests[0], "/chef-cache/cache/trusted/t1/artifact.bin") {
		t.Fatalf("first request = %q", requests[0])
	}
}
