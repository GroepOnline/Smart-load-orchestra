//go:build linux

package runtime

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"context"

	"github.com/GroepOnline/Smart-load-orchestra/internal/sigstoreverify"
	"github.com/digitorus/timestamp"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/image"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/api/types/system"
	"github.com/moby/moby/client"
	"github.com/sigstore/sigstore-go/pkg/root"
)

type mobyTestClock struct{ now time.Time }

func (c mobyTestClock) Now() time.Time { return c.now }

type fakeMobyAPI struct {
	mu               sync.Mutex
	info             system.Info
	infoErr          error
	images           map[string]image.InspectResponse
	imageList        []image.Summary
	createdOpts      []client.ContainerCreateOptions
	startedIDs       []string
	killedIDs        []string
	removedIDs       []string
	createdNetworks  []createdMobyNetwork
	removedNetworks  []string
	networks         []network.Summary
	networkListErr   error
	networkRemoveErr map[string]error
	inspectHook      func(containerID string, call int) (container.InspectResponse, error)
	inspectCalls     map[string]int
	containerLogs    map[string]string
	stdoutData       string
	stderrData       string
	exitCode         int64
	waitBlockCh      chan struct{}
	waitErr          error
	containerSeq     int
	networkSeq       int
}

type createdMobyNetwork struct {
	id   string
	name string
	opts client.NetworkCreateOptions
}

func newHealthyRootlessFakeMoby() *fakeMobyAPI {
	return &fakeMobyAPI{
		info: system.Info{
			OSType:          "linux",
			CgroupVersion:   "2",
			SecurityOptions: []string{"name=seccomp,profile=builtin", "name=rootless"},
		},
		images:           make(map[string]image.InspectResponse),
		inspectCalls:     make(map[string]int),
		containerLogs:    make(map[string]string),
		networkRemoveErr: make(map[string]error),
	}
}

func (f *fakeMobyAPI) Info(_ context.Context, _ client.InfoOptions) (client.SystemInfoResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.infoErr != nil {
		return client.SystemInfoResult{}, f.infoErr
	}
	return client.SystemInfoResult{Info: f.info}, nil
}

func (f *fakeMobyAPI) ImageInspect(_ context.Context, imageID string, _ ...client.ImageInspectOption) (client.ImageInspectResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	resp, ok := f.images[imageID]
	if !ok {
		return client.ImageInspectResult{}, errors.New("image not found")
	}
	return client.ImageInspectResult{InspectResponse: resp}, nil
}

func (f *fakeMobyAPI) ImageList(_ context.Context, _ client.ImageListOptions) (client.ImageListResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return client.ImageListResult{Items: append([]image.Summary(nil), f.imageList...)}, nil
}

func (f *fakeMobyAPI) ImagePull(_ context.Context, _ string, _ client.ImagePullOptions) (client.ImagePullResponse, error) {
	return nil, errors.New("unexpected image pull in offline test")
}

func (f *fakeMobyAPI) ContainerCreate(_ context.Context, opts client.ContainerCreateOptions) (client.ContainerCreateResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.containerSeq++
	f.createdOpts = append(f.createdOpts, opts)
	return client.ContainerCreateResult{ID: "ctr_" + string(rune('a'+f.containerSeq-1))}, nil
}

func (f *fakeMobyAPI) ContainerList(_ context.Context, _ client.ContainerListOptions) (client.ContainerListResult, error) {
	return client.ContainerListResult{}, nil
}

func (f *fakeMobyAPI) ContainerStart(_ context.Context, containerID string, _ client.ContainerStartOptions) (client.ContainerStartResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.startedIDs = append(f.startedIDs, containerID)
	return client.ContainerStartResult{}, nil
}

func (f *fakeMobyAPI) ContainerWait(ctx context.Context, _ string, _ client.ContainerWaitOptions) client.ContainerWaitResult {
	resCh := make(chan container.WaitResponse, 1)
	errCh := make(chan error, 1)
	f.mu.Lock()
	blockCh := f.waitBlockCh
	code := f.exitCode
	waitErr := f.waitErr
	f.mu.Unlock()
	go func() {
		if blockCh != nil {
			select {
			case <-blockCh:
			case <-ctx.Done():
				errCh <- ctx.Err()
				return
			}
		}
		if waitErr != nil {
			errCh <- waitErr
			return
		}
		resCh <- container.WaitResponse{StatusCode: code}
	}()
	return client.ContainerWaitResult{Result: resCh, Error: errCh}
}

func writeDockerLogFrame(buf *bytes.Buffer, streamType byte, data string) {
	if data == "" {
		return
	}
	var hdr [8]byte
	hdr[0] = streamType
	binary.BigEndian.PutUint32(hdr[4:], uint32(len(data)))
	buf.Write(hdr[:])
	buf.WriteString(data)
}

func (f *fakeMobyAPI) ContainerLogs(_ context.Context, containerID string, _ client.ContainerLogsOptions) (client.ContainerLogsResult, error) {
	f.mu.Lock()
	customLog, hasCustom := f.containerLogs[containerID]
	outText := f.stdoutData
	errText := f.stderrData
	f.mu.Unlock()
	var buf bytes.Buffer
	if hasCustom {
		writeDockerLogFrame(&buf, 2, customLog)
	} else {
		writeDockerLogFrame(&buf, 1, outText)
		writeDockerLogFrame(&buf, 2, errText)
	}
	return io.NopCloser(&buf), nil
}

func (f *fakeMobyAPI) ContainerInspect(_ context.Context, containerID string, _ client.ContainerInspectOptions) (client.ContainerInspectResult, error) {
	f.mu.Lock()
	f.inspectCalls[containerID]++
	call := f.inspectCalls[containerID]
	hook := f.inspectHook
	f.mu.Unlock()
	if hook != nil {
		resp, err := hook(containerID, call)
		return client.ContainerInspectResult{Container: resp}, err
	}
	return client.ContainerInspectResult{
		Container: container.InspectResponse{
			ID:    containerID,
			State: &container.State{Running: true, Status: container.StateRunning},
		},
	}, nil
}

func (f *fakeMobyAPI) NetworkCreate(_ context.Context, name string, opts client.NetworkCreateOptions) (client.NetworkCreateResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.networkSeq++
	id := fmt.Sprintf("net_%d", f.networkSeq)
	f.createdNetworks = append(f.createdNetworks, createdMobyNetwork{id: id, name: name, opts: opts})
	return client.NetworkCreateResult{ID: id}, nil
}

func (f *fakeMobyAPI) NetworkRemove(_ context.Context, networkID string, _ client.NetworkRemoveOptions) (client.NetworkRemoveResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err, ok := f.networkRemoveErr[networkID]; ok {
		return client.NetworkRemoveResult{}, err
	}
	f.removedNetworks = append(f.removedNetworks, networkID)
	return client.NetworkRemoveResult{}, nil
}

func (f *fakeMobyAPI) NetworkList(_ context.Context, _ client.NetworkListOptions) (client.NetworkListResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.networkListErr != nil {
		return client.NetworkListResult{}, f.networkListErr
	}
	return client.NetworkListResult{Items: append([]network.Summary(nil), f.networks...)}, nil
}

func (f *fakeMobyAPI) ContainerKill(_ context.Context, containerID string, _ client.ContainerKillOptions) (client.ContainerKillResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.killedIDs = append(f.killedIDs, containerID)
	return client.ContainerKillResult{}, nil
}

func (f *fakeMobyAPI) ContainerRemove(_ context.Context, containerID string, _ client.ContainerRemoveOptions) (client.ContainerRemoveResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.removedIDs = append(f.removedIDs, containerID)
	return client.ContainerRemoveResult{}, nil
}

func (f *fakeMobyAPI) Close() error { return nil }

type mobyTestSigstoreCA struct {
	rootCert    *x509.Certificate
	rootDER     []byte
	rootKey     *ecdsa.PrivateKey
	tsaRootDER  []byte
	tsaLeafCert *x509.Certificate
	tsaLeafDER  []byte
	tsaLeafKey  *ecdsa.PrivateKey
	trusted     root.TrustedMaterial
}

func newMobyTestSigstoreCA(t *testing.T, baseTime time.Time) *mobyTestSigstoreCA {
	t.Helper()
	rootKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate root key: %v", err)
	}
	rootTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Test Fulcio Root", Organization: []string{"sigstore.dev"}},
		NotBefore:             baseTime.Add(-24 * time.Hour),
		NotAfter:              baseTime.Add(48 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	rootDER, err := x509.CreateCertificate(rand.Reader, rootTmpl, rootTmpl, &rootKey.PublicKey, rootKey)
	if err != nil {
		t.Fatalf("create root cert: %v", err)
	}
	rootCert, err := x509.ParseCertificate(rootDER)
	if err != nil {
		t.Fatalf("parse root cert: %v", err)
	}

	tsaRootKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate tsa root key: %v", err)
	}
	tsaRootTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(10),
		Subject:               pkix.Name{CommonName: "Test TSA Root", Organization: []string{"sigstore.dev"}},
		NotBefore:             baseTime.Add(-24 * time.Hour),
		NotAfter:              baseTime.Add(48 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	tsaRootDER, err := x509.CreateCertificate(rand.Reader, tsaRootTmpl, tsaRootTmpl, &tsaRootKey.PublicKey, tsaRootKey)
	if err != nil {
		t.Fatalf("create tsa root cert: %v", err)
	}
	tsaRootCert, err := x509.ParseCertificate(tsaRootDER)
	if err != nil {
		t.Fatalf("parse tsa root cert: %v", err)
	}

	tsaLeafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate tsa leaf key: %v", err)
	}
	ekuTS, err := asn1.Marshal([]asn1.ObjectIdentifier{{1, 3, 6, 1, 5, 5, 7, 3, 8}})
	if err != nil {
		t.Fatalf("marshal tsa eku: %v", err)
	}
	tsaLeafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(11),
		Subject:      pkix.Name{CommonName: "Test TSA Leaf", Organization: []string{"sigstore.dev"}},
		NotBefore:    baseTime.Add(-24 * time.Hour),
		NotAfter:     baseTime.Add(48 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageTimeStamping},
		ExtraExtensions: []pkix.Extension{
			{Id: asn1.ObjectIdentifier{2, 5, 29, 37}, Critical: true, Value: ekuTS},
		},
	}
	tsaLeafDER, err := x509.CreateCertificate(rand.Reader, tsaLeafTmpl, tsaRootCert, &tsaLeafKey.PublicKey, tsaRootKey)
	if err != nil {
		t.Fatalf("create tsa leaf cert: %v", err)
	}
	tsaLeafCert, err := x509.ParseCertificate(tsaLeafDER)
	if err != nil {
		t.Fatalf("parse tsa leaf cert: %v", err)
	}

	ca := &mobyTestSigstoreCA{
		rootCert:    rootCert,
		rootDER:     rootDER,
		rootKey:     rootKey,
		tsaRootDER:  tsaRootDER,
		tsaLeafCert: tsaLeafCert,
		tsaLeafDER:  tsaLeafDER,
		tsaLeafKey:  tsaLeafKey,
	}
	validStart := baseTime.Add(-24 * time.Hour).Format(time.RFC3339)
	doc := map[string]any{
		"mediaType": "application/vnd.dev.sigstore.trustedroot+json;version=0.1",
		"tlogs":     []map[string]any{},
		"certificateAuthorities": []map[string]any{{
			"subject": map[string]any{"organization": "sigstore.dev", "commonName": "sigstore"},
			"uri":     "https://fulcio.sigstore.dev",
			"certChain": map[string]any{
				"certificates": []map[string]any{{"rawBytes": base64.StdEncoding.EncodeToString(rootDER)}},
			},
			"validFor": map[string]any{"start": validStart},
		}},
		"ctlogs": []map[string]any{},
		"timestampAuthorities": []map[string]any{{
			"subject": map[string]any{"organization": "sigstore.dev", "commonName": "sigstore-tsa"},
			"uri":     "https://timestamp.example.test",
			"certChain": map[string]any{
				"certificates": []map[string]any{
					{"rawBytes": base64.StdEncoding.EncodeToString(tsaLeafDER)},
					{"rawBytes": base64.StdEncoding.EncodeToString(tsaRootDER)},
				},
			},
			"validFor": map[string]any{"start": validStart},
		}},
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal trusted root: %v", err)
	}
	tm, err := sigstoreverify.ParseTrustedRootJSON(raw)
	if err != nil {
		t.Fatalf("ParseTrustedRootJSON: %v", err)
	}
	ca.trusted = tm
	return ca
}

func (ca *mobyTestSigstoreCA) signBundle(t *testing.T, digest, issuer, repo, workflow string, signTime time.Time) []byte {
	t.Helper()
	return ca.signBundleWithSource(t, digest, issuer, repo, workflow, "", "refs/heads/main", signTime)
}

func (ca *mobyTestSigstoreCA) signBundleWithSource(t *testing.T, digest, issuer, repo, workflow, sourceSHA, sourceRef string, signTime time.Time) []byte {
	t.Helper()
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate leaf key: %v", err)
	}
	if sourceRef == "" {
		sourceRef = "refs/heads/main"
	}
	signerURI, err := url.Parse("https://github.com/" + workflow + "@" + sourceRef)
	if err != nil {
		t.Fatalf("parse signer uri: %v", err)
	}
	utf8ASN1 := func(s string) []byte {
		b, err := asn1.MarshalWithParams(s, "utf8")
		if err != nil {
			t.Fatalf("asn1 marshal: %v", err)
		}
		return b
	}
	exts := []pkix.Extension{
		{Id: sigstoreverify.OIDFulcioIssuerV2, Value: utf8ASN1(issuer)},
		{Id: sigstoreverify.OIDFulcioSourceRepoURIV2, Value: utf8ASN1("https://github.com/" + repo)},
		{Id: sigstoreverify.OIDFulcioBuildSignerURIV2, Value: utf8ASN1(signerURI.String())},
		{Id: sigstoreverify.OIDFulcioSourceRepoRefV2, Value: utf8ASN1(sourceRef)},
	}
	if sourceSHA != "" {
		exts = append(exts,
			pkix.Extension{Id: sigstoreverify.OIDFulcioSourceRepoDigestV2, Value: utf8ASN1(sourceSHA)},
			pkix.Extension{Id: sigstoreverify.OIDFulcioBuildSignerDigestV2, Value: utf8ASN1(sourceSHA)},
		)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber:    big.NewInt(100),
		NotBefore:       signTime.Add(-5 * time.Minute),
		NotAfter:        signTime.Add(5 * time.Minute),
		KeyUsage:        x509.KeyUsageDigitalSignature,
		ExtKeyUsage:     []x509.ExtKeyUsage{x509.ExtKeyUsageCodeSigning},
		URIs:            []*url.URL{signerURI},
		ExtraExtensions: exts,
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, ca.rootCert, &leafKey.PublicKey, ca.rootKey)
	if err != nil {
		t.Fatalf("create leaf cert: %v", err)
	}

	stmt, err := json.Marshal(map[string]any{
		"_type":         "https://in-toto.io/Statement/v1",
		"predicateType": "https://slsa.dev/provenance/v1",
		"subject": []map[string]any{{
			"name":   "ghcr.io/groeponline/runner",
			"digest": map[string]string{"sha256": strings.TrimPrefix(digest, "sha256:")},
		}},
		"predicate": map[string]any{},
	})
	if err != nil {
		t.Fatalf("marshal statement: %v", err)
	}
	const payloadType = "application/vnd.in-toto+json"
	pae := fmt.Sprintf("DSSEv1 %d %s %d %s", len(payloadType), payloadType, len(stmt), string(stmt))
	paeHash := sha256.Sum256([]byte(pae))
	sigBytes, err := ecdsa.SignASN1(rand.Reader, leafKey, paeHash[:])
	if err != nil {
		t.Fatalf("sign pae: %v", err)
	}

	tsq, err := timestamp.CreateRequest(bytes.NewReader(sigBytes), &timestamp.RequestOptions{Hash: crypto.SHA256})
	if err != nil {
		t.Fatalf("create tsq: %v", err)
	}
	tsReq, err := timestamp.ParseRequest(tsq)
	if err != nil {
		t.Fatalf("parse tsq: %v", err)
	}
	tsTmpl := timestamp.Timestamp{
		HashAlgorithm:   tsReq.HashAlgorithm,
		HashedMessage:   tsReq.HashedMessage,
		Time:            signTime,
		Policy:          asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 57264, 2},
		ExtraExtensions: tsReq.Extensions,
	}
	tsr, err := tsTmpl.CreateResponseWithOpts(ca.tsaLeafCert, ca.tsaLeafKey, crypto.SHA256)
	if err != nil {
		t.Fatalf("create tsr: %v", err)
	}

	bundle, err := json.Marshal(map[string]any{
		"mediaType": "application/vnd.dev.sigstore.bundle.v0.3+json",
		"verificationMaterial": map[string]any{
			"certificate": map[string]any{
				"rawBytes": base64.StdEncoding.EncodeToString(leafDER),
			},
			"timestampVerificationData": map[string]any{
				"rfc3161Timestamps": []map[string]any{
					{"signedTimestamp": base64.StdEncoding.EncodeToString(tsr)},
				},
			},
		},
		"dsseEnvelope": map[string]any{
			"payloadType": payloadType,
			"payload":     base64.StdEncoding.EncodeToString(stmt),
			"signatures":  []map[string]any{{"sig": base64.StdEncoding.EncodeToString(sigBytes)}},
		},
	})
	if err != nil {
		t.Fatalf("marshal bundle: %v", err)
	}
	return bundle
}
