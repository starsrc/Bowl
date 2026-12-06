package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/api/httpauth"
	"github.com/starsrc/bowl/internal/api/preview"
	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/egress"
	"github.com/starsrc/bowl/internal/sandbox"
)

const bowldCanaryHandleTimeout = 30 * time.Second

func defaultEgressChildConfig(stderr io.Writer) egress.ChildConfig {
	if stderr == nil {
		stderr = io.Discard
	}
	cfg := egress.DefaultChildConfig()
	cfg.EventFD = egress.ChildFDEvent
	cfg.Logger = slog.New(slog.NewTextHandler(stderr, nil))
	return cfg
}

type egressVaultAdapter struct {
	vault *egress.SecretVault
}

var _ sandbox.SecretVault = (*egressVaultAdapter)(nil)

func newEgressVaultAdapter(v *egress.SecretVault) *egressVaultAdapter {
	if v == nil {
		return nil
	}
	return &egressVaultAdapter{vault: v}
}

func openBowldSecretVault(cfg config.ComputeConfig, dataDir string) (*egress.SecretVault, error) {
	if cfg.VaultMasterKey() == "" && cfg.VaultMasterKeyFile() == "" && cfg.VaultPath() == "" {
		return nil, nil
	}
	vaultPath := cfg.ResolvedVaultPath(dataDir)
	return egress.NewSecretVault(egress.SecretVaultOptions{
		Path:          vaultPath,
		MasterKey:     cfg.VaultMasterKey(),
		MasterKeyFile: cfg.VaultMasterKeyFile(),
	})
}

func mapEgressVaultError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, egress.ErrSecretNotFound):
		return fmt.Errorf("%w: %w", sandbox.ErrSecretNotFound, err)
	case errors.Is(err, egress.ErrInvalidConfig):
		return fmt.Errorf("%w: %w", sandbox.ErrInvalidRequest, err)
	default:
		return err
	}
}

func (a *egressVaultAdapter) PutSecret(ctx context.Context, req sandbox.PutSecretRequest) (sandbox.SecretInfo, error) {
	if err := ctx.Err(); err != nil {
		return sandbox.SecretInfo{}, err
	}
	format := egress.GhostFormat(strings.ToLower(strings.TrimSpace(req.Format)))
	realVal := req.RealValue
	if req.IsCanary || format == egress.GhostFormatCanary {
		format = egress.GhostFormatCanary
		realVal = ""
	}
	rec, err := a.vault.Put(req.Name, realVal, req.AllowedHosts, format)
	if err != nil {
		return sandbox.SecretInfo{}, mapEgressVaultError(err)
	}
	return sandbox.SecretInfo{
		Name:         rec.Name,
		Placeholder:  rec.Placeholder,
		AllowedHosts: append([]string(nil), rec.AllowedHosts...),
		Format:       string(rec.Format),
		IsCanary:     rec.IsCanary,
		CreatedAt:    rec.CreatedAt,
		UpdatedAt:    rec.UpdatedAt,
	}, nil
}

func (a *egressVaultAdapter) ListSecrets(ctx context.Context) ([]sandbox.SecretInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	items := a.vault.List()
	out := make([]sandbox.SecretInfo, 0, len(items))
	for i := range items {
		out = append(out, sandbox.SecretInfo{
			Name:         items[i].Name,
			Placeholder:  items[i].Placeholder,
			AllowedHosts: append([]string(nil), items[i].AllowedHosts...),
			Format:       string(items[i].Format),
			IsCanary:     items[i].IsCanary,
			CreatedAt:    items[i].CreatedAt,
			UpdatedAt:    items[i].UpdatedAt,
		})
	}
	return out, nil
}

func (a *egressVaultAdapter) DeleteSecret(ctx context.Context, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return mapEgressVaultError(a.vault.Delete(name))
}

func (a *egressVaultAdapter) ResolveSecrets(ctx context.Context, names []string) ([]sandbox.BoundSecret, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	bindings, err := a.vault.SlotBindingsFor(names)
	if err != nil {
		return nil, mapEgressVaultError(err)
	}
	out := make([]sandbox.BoundSecret, 0, len(bindings))
	for i := range bindings {
		out = append(out, sandbox.BoundSecret{
			Name:         bindings[i].Name,
			Placeholder:  bindings[i].Placeholder,
			RealValue:    bindings[i].RealValue,
			AllowedHosts: append([]string(nil), bindings[i].AllowedHosts...),
			IsCanary:     bindings[i].IsCanary,
		})
	}
	return out, nil
}

type bowldSecurityManager interface {
	HandleCanaryLeak(ctx context.Context, evt sandbox.CanaryLeakEvent) (sandbox.CanaryIncident, error)
	EvaluateHITL(ctx context.Context, req sandbox.HITLRequest) (sandbox.HITLDecision, error)
}

type bowldSecurityCallbacks struct {
	mgr    atomic.Pointer[bowldSecurityManager]
	logger *slog.Logger
}

func newBowldSecurityCallbacks(logger *slog.Logger) *bowldSecurityCallbacks {
	if logger == nil {
		logger = slog.Default()
	}
	return &bowldSecurityCallbacks{logger: logger}
}

func (c *bowldSecurityCallbacks) bind(mgr bowldSecurityManager) {
	if c == nil {
		return
	}
	if mgr == nil {
		c.mgr.Store(nil)
		return
	}
	v := mgr
	c.mgr.Store(&v)
}

func (c *bowldSecurityCallbacks) handleCanaryLeak(ev egress.CanaryLeakEvent) {
	if c == nil {
		return
	}
	ptr := c.mgr.Load()
	if ptr == nil || *ptr == nil {
		c.logger.Warn("canary leak event dropped before sandbox manager bound",
			"sandbox_instance_uid", ev.SandboxInstanceUID,
			"secret_name", ev.SecretName,
			"target_host", ev.TargetHost,
		)
		return
	}
	uid, err := uuid.Parse(strings.TrimSpace(ev.SandboxInstanceUID))
	if err != nil || uid == uuid.Nil {
		c.logger.Warn("canary leak event has invalid sandbox_instance_uid",
			"sandbox_instance_uid", ev.SandboxInstanceUID,
			"secret_name", ev.SecretName,
		)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), bowldCanaryHandleTimeout)
	defer cancel()
	if _, hErr := (*ptr).HandleCanaryLeak(ctx, sandbox.CanaryLeakEvent{
		SandboxInstanceUID: uid,
		Generation:         ev.Generation,
		SecretName:         ev.SecretName,
		TargetHost:         ev.TargetHost,
		Timestamp:          ev.Timestamp,
	}); hErr != nil {
		c.logger.Warn("handle canary leak failed",
			"sandbox_instance_uid", uid.String(),
			"secret_name", ev.SecretName,
			"target_host", ev.TargetHost,
			"error", hErr,
		)
	}
}

func (c *bowldSecurityCallbacks) evaluateHITL(ctx context.Context, req egress.HITLRequest) (egress.HITLDecision, error) {
	if c == nil {
		return egress.HITLDecision{Approved: false, Reason: "hitl callbacks unavailable"}, nil
	}
	ptr := c.mgr.Load()
	if ptr == nil || *ptr == nil {
		return egress.HITLDecision{Approved: false, Reason: "sandbox manager not ready"}, nil
	}
	uid, _ := uuid.Parse(strings.TrimSpace(req.SandboxInstanceUID))
	dec, err := (*ptr).EvaluateHITL(ctx, sandbox.HITLRequest{
		SandboxInstanceUID: uid,
		Generation:         req.Generation,
		TargetHost:         req.TargetHost,
		Port:               req.Port,
		Method:             req.Method,
		Path:               req.Path,
		Timeout:            req.Timeout,
		Timestamp:          req.Timestamp,
	})
	return egress.HITLDecision{
		Approved: dec.Approved,
		Reason:   dec.Reason,
	}, err
}

type previewBackendAdapter struct {
	mgr *sandbox.Manager
}

var _ preview.Backend = (*previewBackendAdapter)(nil)

func newPreviewBackendAdapter(mgr *sandbox.Manager) *previewBackendAdapter {
	return &previewBackendAdapter{mgr: mgr}
}

func mapPreviewBackendError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, sandbox.ErrPreviewNotFound):
		return fmt.Errorf("%w: %w", preview.ErrPreviewNotFound, err)
	case errors.Is(err, sandbox.ErrInstanceUIDMismatch):
		return fmt.Errorf("%w: %w", preview.ErrInstanceUIDMismatch, err)
	case errors.Is(err, sandbox.ErrSandboxNotRunning), errors.Is(err, sandbox.ErrNotRunning):
		return fmt.Errorf("%w: %w", preview.ErrSandboxNotRunning, err)
	default:
		return err
	}
}

func (a *previewBackendAdapter) ResolvePreview(ctx context.Context, sandboxID string, port uint16) (preview.Route, error) {
	route, err := a.mgr.ResolvePreview(ctx, sandboxID, port)
	if err != nil {
		return preview.Route{}, mapPreviewBackendError(err)
	}
	return preview.Route{
		PreviewID:          route.PreviewID,
		SandboxID:          route.SandboxID,
		SandboxInstanceUID: route.SandboxInstanceUID,
		Port:               route.Port,
		Visibility:         preview.Visibility(route.Visibility),
		Token:              route.Token,
		URL:                route.URL,
	}, nil
}

func (a *previewBackendAdapter) DialPreviewByInstanceUID(ctx context.Context, instanceUID uuid.UUID, port uint16) (net.Conn, error) {
	conn, err := a.mgr.DialPreviewByInstanceUID(ctx, instanceUID, port)
	if err != nil {
		return nil, mapPreviewBackendError(err)
	}
	return conn, nil
}

func newPreviewHTTPServer(rpcBaseCtx context.Context, cfg *config.Config, sandboxMgr *sandbox.Manager, logger *slog.Logger) (*http.Server, error) {
	auth := httpauth.NewAuthenticator(cfg.Auth)
	var previewAuth *httpauth.Authenticator
	if auth.Enabled() {
		previewAuth = &auth
	}
	handler, err := preview.NewHandler(preview.HandlerOptions{
		PreviewDomain:      cfg.Compute.PreviewDomain(),
		ControlPlaneDomain: cfg.ServerHost,
		Backend:            newPreviewBackendAdapter(sandboxMgr),
		Authenticator:      previewAuth,
		Logger:             logger,
	})
	if err != nil {
		return nil, err
	}
	return &http.Server{
		Addr:              cfg.Compute.PreviewListenAddr(),
		Handler:           httpauth.WrapMTLSContext(handler),
		ReadHeaderTimeout: cfg.ReadHeaderTimeout(),
		BaseContext:       func(net.Listener) context.Context { return rpcBaseCtx },
	}, nil
}
