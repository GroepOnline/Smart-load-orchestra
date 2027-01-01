package serverapp

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetryapi"
	"github.com/aws/aws-sdk-go-v2/aws"
)

type githubBrokerAdapter struct {
	broker *auth.GitHubAppBroker
}

func (a githubBrokerAdapter) IssueAttemptToken(ctx context.Context, req nodeapi.CredentialRequest) (nodeapi.IssuedCredential, error) {
	minted, err := a.broker.IssueAttemptToken(ctx, auth.AttemptCredentialRequest{
		AttemptID:   req.AttemptID,
		Repository:  req.Repository,
		SecretRefID: req.SecretRef.ID,
		SecretRef: auth.SecretRef{
			Provider:        string(req.SecretRef.Provider),
			ExternalURI:     req.SecretRef.ExternalURI,
			AllowedBindings: req.SecretRef.AllowedBindings,
		},
		LeaseTTL: req.LeaseTTL,
	})
	if err != nil {
		return nodeapi.IssuedCredential{}, err
	}
	return nodeapi.IssuedCredential{
		SecretRef: minted.SecretRef,
		Token:     minted.Token,
		ExpiresAt: minted.ExpiresAt,
		HandleID:  minted.HandleID,
	}, nil
}

func (a githubBrokerAdapter) LoadAttemptToken(ctx context.Context, attemptID, handleID string) (string, error) {
	return a.broker.LoadAttemptToken(ctx, attemptID, handleID)
}

func (a githubBrokerAdapter) RevokeAttemptToken(ctx context.Context, attemptID string) error {
	return a.broker.RevokeAttemptToken(ctx, attemptID)
}

func (a githubBrokerAdapter) RevokeAttemptHandle(ctx context.Context, attemptID, handleID string) error {
	return a.broker.RevokeAttemptHandle(ctx, attemptID, handleID)
}

func (a githubBrokerAdapter) RevokeAttemptTokenWithOutcome(ctx context.Context, attemptID string) (nodeapi.RevocationOutcome, error) {
	outcome, err := a.broker.RevokeAttemptTokenWithOutcome(ctx, attemptID)
	switch outcome {
	case auth.RevocationOutcomeRevoked:
		return nodeapi.RevocationRevoked, err
	case auth.RevocationOutcomeNoneIssued:
		return nodeapi.RevocationNoneIssued, err
	default:
		return nodeapi.RevocationFailed, err
	}
}

type storagePresignerAdapter struct {
	presigner *storage.Presigner
}

func (a storagePresignerAdapter) PresignArtifact(ctx context.Context, req nodeapi.ArtifactPresignRequest) (nodeapi.PresignedArtifact, error) {
	scope, err := storage.ScopeForTrustTier(req.TrustTier)
	if err != nil {
		return nodeapi.PresignedArtifact{}, err
	}
	res, err := a.presigner.PresignWithConditions(ctx, scope, req.TenantID, req.AttemptID, req.ArtifactPath, req.Method, storage.PutConditions{
		SHA256Hex:        req.SHA256,
		ContentLength:    req.SizeBytes,
		HasContentLength: req.HasSizeBytes,
	})
	if err != nil {
		return nodeapi.PresignedArtifact{}, err
	}
	return nodeapi.PresignedArtifact{
		URL:        res.URL,
		ExpiresAt:  res.ExpiresAt,
		Headers:    res.Headers,
		StorageKey: res.Key,
	}, nil
}

func (a storagePresignerAdapter) VerifyArtifact(ctx context.Context, req nodeapi.ArtifactVerifyRequest) (nodeapi.VerifiedArtifact, error) {
	scope, err := storage.ScopeForTrustTier(req.TrustTier)
	if err != nil {
		return nodeapi.VerifiedArtifact{}, err
	}
	meta, err := a.presigner.HeadObject(ctx, scope, req.TenantID, req.ArtifactPath)
	if err != nil {
		return nodeapi.VerifiedArtifact{}, err
	}
	return nodeapi.VerifiedArtifact{
		ContentLength:    meta.ContentLength,
		HasContentLength: meta.HasContentLength,
		SHA256Hex:        meta.SHA256Hex,
	}, nil
}

type telemetryPresignerAdapter struct {
	presigner *storage.Presigner
}

func (a telemetryPresignerAdapter) PresignArtifactDownload(ctx context.Context, req telemetryapi.ArtifactDownloadRequest) (telemetryapi.PresignedArtifactDownload, error) {
	scope, err := storage.ScopeForTrustTier(req.TrustTier)
	if err != nil {
		return telemetryapi.PresignedArtifactDownload{}, err
	}
	res, err := a.presigner.Presign(ctx, scope, req.TenantID, req.AttemptID, req.ArtifactPath, http.MethodGet)
	if err != nil {
		return telemetryapi.PresignedArtifactDownload{}, err
	}
	return telemetryapi.PresignedArtifactDownload{
		URL:       res.URL,
		ExpiresAt: res.ExpiresAt,
	}, nil
}

type staticAWSCreds struct {
	accessKeyID     string
	secretAccessKey string
}

func (c staticAWSCreds) Retrieve(_ context.Context) (aws.Credentials, error) {
	return aws.Credentials{
		AccessKeyID:     c.accessKeyID,
		SecretAccessKey: c.secretAccessKey,
		Source:          "env",
	}, nil
}

func buildNodeBrokerAndPresigner(cfg controlPlaneFile, contract offlineContract, pin redisstore.SlotClientProvider, writePin redisstore.Pin, outRuntimeSecrets ...*nodeapi.RuntimeSecretBroker) (nodeapi.DynamicCredentialBroker, nodeapi.ArtifactPresigner, io.Closer, error) {
	broker, resolver, err := buildNodeCredentialBroker(cfg, contract, pin, writePin, outRuntimeSecrets...)
	if err != nil {
		return nil, nil, nil, err
	}
	presigner, err := buildNodeArtifactPresigner(cfg, contract)
	if err != nil {
		if resolver != nil {
			_ = resolver.Close()
		}
		return nil, nil, nil, err
	}
	var closer io.Closer
	if resolver != nil {
		closer = resolver
	}
	return broker, presigner, closer, nil
}

var readVaultTokenFromEnv = nodeapi.ReadVaultTokenFromEnv

type ledgerFileBackend struct {
	provider string
	inner    auth.Backend
}

func (b ledgerFileBackend) Provider() string { return b.provider }

func (b ledgerFileBackend) Resolve(ctx context.Context, uri string) ([]byte, error) {
	return b.inner.Resolve(ctx, uri)
}

func (b ledgerFileBackend) Close() error {
	if closer, ok := b.inner.(io.Closer); ok {
		return closer.Close()
	}
	return nil
}

func resolveHandleLedgerKeyConfig(cfg controlPlaneFile) (auth.SecretRef, auth.Backend, error) {
	binding := strings.TrimSpace(cfg.Node.CredentialSecretBinding)
	if rawRef := strings.TrimSpace(os.Getenv("CHEF_CREDENTIAL_LEDGER_KEY_REF")); rawRef != "" {
		provider, uri, ok := strings.Cut(rawRef, ":")
		provider = strings.TrimSpace(provider)
		uri = strings.TrimSpace(uri)
		if !ok || provider == "" || uri == "" {
			return auth.SecretRef{}, nil, fmt.Errorf("node plane: CHEF_CREDENTIAL_LEDGER_KEY_REF must use <provider>:<uri> format")
		}
		return auth.SecretRef{
			Provider:        provider,
			ExternalURI:     uri,
			AllowedBindings: []string{binding},
		}, nil, nil
	}
	if strings.TrimSpace(os.Getenv("CHEF_CREDENTIAL_LEDGER_KEY")) != "" {
		return auth.SecretRef{
			Provider:        "env",
			ExternalURI:     "CHEF_CREDENTIAL_LEDGER_KEY",
			AllowedBindings: []string{binding},
		}, nil, nil
	}
	if keyFile := strings.TrimSpace(os.Getenv("CHEF_CREDENTIAL_LEDGER_KEY_FILE")); keyFile != "" {
		if !filepath.IsAbs(keyFile) && strings.TrimSpace(os.Getenv("CHEF_SECRET_FILE_ROOT")) != "" {
			return auth.SecretRef{
				Provider:        "file",
				ExternalURI:     keyFile,
				AllowedBindings: []string{binding},
			}, nil, nil
		}
		absPath, err := filepath.Abs(keyFile)
		if err != nil {
			return auth.SecretRef{}, nil, fmt.Errorf("node plane: resolve CHEF_CREDENTIAL_LEDGER_KEY_FILE: %w", err)
		}
		fb, err := auth.NewFileBackend(filepath.Dir(absPath), cfg.SecretMaxBytes)
		if err != nil {
			return auth.SecretRef{}, nil, fmt.Errorf("node plane: open CHEF_CREDENTIAL_LEDGER_KEY_FILE root: %w", err)
		}
		return auth.SecretRef{
			Provider:        "ledger-file",
			ExternalURI:     filepath.Base(absPath),
			AllowedBindings: []string{binding},
		}, ledgerFileBackend{provider: "ledger-file", inner: fb}, nil
	}
	return auth.SecretRef{}, nil, fmt.Errorf("node plane: credential brokering requires CHEF_CREDENTIAL_LEDGER_KEY, CHEF_CREDENTIAL_LEDGER_KEY_FILE, or CHEF_CREDENTIAL_LEDGER_KEY_REF")
}

func hasRuntimeSecretBrokerConfig() bool {
	return strings.TrimSpace(os.Getenv("CHEF_SECRET_FILE_ROOT")) != "" ||
		strings.TrimSpace(os.Getenv("CHEF_VAULT_ADDR")) != "" ||
		strings.TrimSpace(os.Getenv("CHEF_KMS_ENVELOPE_MASTER_KEY")) != "" ||
		strings.TrimSpace(os.Getenv("CHEF_CREDENTIAL_LEDGER_KEY")) != "" ||
		strings.TrimSpace(os.Getenv("CHEF_CREDENTIAL_LEDGER_KEY_FILE")) != "" ||
		strings.TrimSpace(os.Getenv("CHEF_CREDENTIAL_LEDGER_KEY_REF")) != ""
}

func closeAuthBackends(backends []auth.Backend) {
	for _, b := range backends {
		if closer, ok := b.(io.Closer); ok {
			_ = closer.Close()
		}
	}
}

func buildCredentialResolver(cfg controlPlaneFile, timeout time.Duration) (*auth.Resolver, auth.SecretRef, error) {
	custom, err := nodeapi.NewOptionalResolverBackendsFromEnv(version, timeout, cfg.SecretMaxBytes)
	if err != nil {
		return nil, auth.SecretRef{}, err
	}
	handleKeyRef, extraBackend, err := resolveHandleLedgerKeyConfig(cfg)
	if err != nil {
		closeAuthBackends(custom)
		return nil, auth.SecretRef{}, err
	}
	if extraBackend != nil {
		custom = append(custom, extraBackend)
	}
	resolver, err := auth.NewResolver(auth.ResolverConfig{
		FileRoot:       os.Getenv("CHEF_SECRET_FILE_ROOT"),
		MaxSecretBytes: cfg.SecretMaxBytes,
		Custom:         custom,
	})
	if err != nil {
		closeAuthBackends(custom)
		return nil, auth.SecretRef{}, fmt.Errorf("node plane: secret resolver: %w", err)
	}
	return resolver, handleKeyRef, nil
}

func buildNodeCredentialBroker(cfg controlPlaneFile, contract offlineContract, pin redisstore.SlotClientProvider, writePin redisstore.Pin, outRuntimeSecrets ...*nodeapi.RuntimeSecretBroker) (nodeapi.DynamicCredentialBroker, *auth.Resolver, error) {
	apiBaseURL := strings.TrimSpace(os.Getenv("CHEF_GITHUB_API_BASE_URL"))
	if apiBaseURL == "" && !hasRuntimeSecretBrokerConfig() {
		return nil, nil, nil
	}
	if cfg.Node.CredentialMintTimeoutMS <= 0 || cfg.Node.CredentialMintTimeoutMS >= contract.RunningLeaseTTLMS {
		return nil, nil, fmt.Errorf("node plane: credential_mint_timeout_ms must be positive and shorter than running_lease_ttl_ms")
	}
	if pin == nil {
		return nil, nil, fmt.Errorf("node plane: credential broker requires a Valkey handle store")
	}
	handleStore, err := redisstore.NewCredentialHandleStore(pin, writePin)
	if err != nil {
		return nil, nil, fmt.Errorf("node plane: credential handle store: %w", err)
	}
	timeout := time.Duration(cfg.Node.CredentialMintTimeoutMS) * time.Millisecond
	resolver, handleKeyRef, err := buildCredentialResolver(cfg, timeout)
	if err != nil {
		return nil, nil, err
	}
	rtBroker, err := auth.NewRuntimeSecretBroker(auth.RuntimeSecretBrokerConfig{
		Resolver:     resolver,
		Binding:      cfg.Node.CredentialSecretBinding,
		HandleStore:  handleStore,
		HandleKeyRef: handleKeyRef,
	})
	if err != nil {
		_ = resolver.Close()
		return nil, nil, fmt.Errorf("node plane: runtime secret broker: %w", err)
	}
	validateCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := rtBroker.ValidateHandleKey(validateCtx); err != nil {
		_ = resolver.Close()
		return nil, nil, fmt.Errorf("node plane: validate handle ledger encryption key: %w", err)
	}
	var dynBroker nodeapi.DynamicCredentialBroker
	if apiBaseURL != "" {
		broker, err := auth.NewGitHubAppBroker(auth.GitHubAppBrokerConfig{
			Resolver:         resolver,
			APIBaseURL:       apiBaseURL,
			Binding:          cfg.Node.CredentialSecretBinding,
			Version:          version,
			Timeout:          timeout,
			MaxResponseBytes: cfg.SecretMaxBytes,
			HandleStore:      handleStore,
			HandleKeyRef:     handleKeyRef,
		})
		if err != nil {
			_ = resolver.Close()
			return nil, nil, fmt.Errorf("node plane: github app broker: %w", err)
		}
		dynBroker = githubBrokerAdapter{broker: broker}
	}
	if len(outRuntimeSecrets) > 0 && outRuntimeSecrets[0] != nil {
		*outRuntimeSecrets[0] = nodeapi.NewAuthRuntimeSecretBrokerAdapter(rtBroker)
	}
	return dynBroker, resolver, nil
}

func buildStoragePresigner(cfg controlPlaneFile, maxSTSTimeoutMS int64, planeLabel string) (*storage.Presigner, error) {
	endpoint := strings.TrimSpace(os.Getenv("CHEF_STORAGE_ENDPOINT"))
	if endpoint == "" {
		return nil, nil
	}
	if cfg.Node.StorageSTSTimeoutMS <= 0 || (maxSTSTimeoutMS > 0 && cfg.Node.StorageSTSTimeoutMS >= maxSTSTimeoutMS) {
		if maxSTSTimeoutMS > 0 {
			return nil, fmt.Errorf("%s: storage_sts_timeout_ms must be positive and shorter than running_lease_ttl_ms", planeLabel)
		}
		return nil, fmt.Errorf("%s: storage_sts_timeout_ms must be positive", planeLabel)
	}
	if cfg.Node.StoragePresignTTLSec <= 0 {
		return nil, fmt.Errorf("%s: storage_presign_ttl_sec must be positive", planeLabel)
	}
	usePathStyle, _ := strconv.ParseBool(strings.TrimSpace(os.Getenv("CHEF_STORAGE_USE_PATH_STYLE")))
	presigner, err := storage.NewPresigner(storage.PresignerConfig{
		Endpoint:    endpoint,
		Bucket:      strings.TrimSpace(os.Getenv("CHEF_STORAGE_BUCKET")),
		Region:      strings.TrimSpace(os.Getenv("CHEF_STORAGE_REGION")),
		STSEndpoint: strings.TrimSpace(os.Getenv("CHEF_STORAGE_STS_ENDPOINT")),
		STSRoleARN:  strings.TrimSpace(os.Getenv("CHEF_STORAGE_STS_ROLE_ARN")),
		BaseCredentials: staticAWSCreds{
			accessKeyID:     strings.TrimSpace(os.Getenv("CHEF_STORAGE_ACCESS_KEY_ID")),
			secretAccessKey: strings.TrimSpace(os.Getenv("CHEF_STORAGE_SECRET_ACCESS_KEY")),
		},
		Namespaces: storage.NamespacePolicy{
			Trusted:   cfg.Node.StorageTrustedPrefix,
			Untrusted: cfg.Node.StorageUntrustedPrefix,
		},
		PresignTTL:       time.Duration(cfg.Node.StoragePresignTTLSec) * time.Second,
		STSTimeout:       time.Duration(cfg.Node.StorageSTSTimeoutMS) * time.Millisecond,
		MaxResponseBytes: cfg.SecretMaxBytes,
		UsePathStyle:     usePathStyle,
		Version:          version,
	})
	if err != nil {
		return nil, fmt.Errorf("%s: artifact presigner: %w", planeLabel, err)
	}
	return presigner, nil
}

func buildNodeArtifactPresigner(cfg controlPlaneFile, contract offlineContract) (nodeapi.ArtifactPresigner, error) {
	presigner, err := buildStoragePresigner(cfg, contract.RunningLeaseTTLMS, "node plane")
	if err != nil || presigner == nil {
		return nil, err
	}
	return storagePresignerAdapter{presigner: presigner}, nil
}

func buildTelemetryArtifactPresigner(cfg controlPlaneFile) (telemetryapi.ArtifactDownloadPresigner, error) {
	presigner, err := buildStoragePresigner(cfg, 0, "telemetry plane")
	if err != nil || presigner == nil {
		return nil, err
	}
	return telemetryPresignerAdapter{presigner: presigner}, nil
}
