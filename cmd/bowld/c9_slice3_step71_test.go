package main

import (
	"context"
	"net"
	"net/http"
	"net/netip"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/api/preview"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/egress"
	"github.com/starsrc/bowl/internal/sandbox"
)

func TestC9Step71_BowldNetworkController_GivenSecretsHITLAndMITM_ThenPropagatesThroughAllocateAndBatchRegisterToSlotTable(t *testing.T) {
	ctrl, _, slots := startInMemoryBowldNetworkController(t, "bowl-data")
	t.Cleanup(func() {
		_ = ctrl.Close(context.Background())
	})

	uid := uuid.Must(uuid.NewV7())
	alloc, err := ctrl.Allocate(context.Background(), sandbox.NetworkAllocateRequest{
		SandboxID:          "sb-c9-slot",
		SandboxInstanceUID: uid,
		JailerUID:          10002,
		JailerGID:          10002,
		MITMEnabled:        true,
		Secrets: []sandbox.BoundSecret{
			{
				Name:         "OPENAI_API_KEY",
				Placeholder:  "sk-bowl-ghost-abc123",
				RealValue:    []byte("sk-real-secret-999"),
				AllowedHosts: []string{"api.openai.com"},
				IsCanary:     false,
			},
			{
				Name:        "HONEYPOT",
				Placeholder: "bowl_canary_xyz789",
				IsCanary:    true,
			},
		},
		HITLRules: []sandbox.HITLRule{
			{
				DomainPatterns: []string{"api.stripe.com"},
				Action:         sandbox.HITLActionWait,
				Timeout:        20 * time.Second,
			},
		},
	})
	require.NoError(t, err)
	require.True(t, alloc.MITMEnabled)
	require.Len(t, alloc.Secrets, 2)
	require.Len(t, alloc.HITLRules, 1)

	require.NoError(t, ctrl.BatchRegister(context.Background(), []sandbox.NetworkAllocation{alloc}))

	snap, ok := slots.Lookup(netip.MustParseAddr(alloc.SlotIPv4))
	require.True(t, ok)
	require.True(t, snap.MITMEnabled)
	require.Len(t, snap.Secrets, 2)
	require.Equal(t, "OPENAI_API_KEY", snap.Secrets[0].Name)
	require.Equal(t, "sk-bowl-ghost-abc123", snap.Secrets[0].Placeholder)
	require.Equal(t, []byte("sk-real-secret-999"), snap.Secrets[0].RealValue)
	require.Equal(t, []string{"api.openai.com"}, snap.Secrets[0].AllowedHosts)
	require.True(t, snap.Secrets[1].IsCanary)
	require.Len(t, snap.HITLRules, 1)
	require.Equal(t, []string{"api.stripe.com"}, snap.HITLRules[0].DomainPatterns)
	require.Equal(t, egress.HITLActionWait, snap.HITLRules[0].Action)
	require.Equal(t, 20*time.Second, snap.HITLRules[0].Timeout)
}

func TestC9Step71_BowldServe_GivenVaultAndPreviewEnabled_ThenWiresManagerOptionsAndDedicatedPreviewServer(t *testing.T) {
	pubPort := reserveFreePort(t)
	adminPort := reserveFreePort(t)
	previewPort := reserveFreePort(t)
	adminAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))
	previewAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(previewPort))

	cfg := makeBowldTestConfig(t, pubPort, adminPort, config.AuthConfig{
		TokenVal: "test-c9-bowld-token",
	})
	cfg.Compute = validBowldComputeConfig(t, "")
	cfg.Compute.VaultPathVal = filepath.Join(t.TempDir(), "vault.enc")
	cfg.Compute.VaultMasterKeyVal = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	cfg.Compute.MITMEnabledVal = true
	cfg.Compute.HITLDefaultActionVal = config.ComputeHITLActionWait
	cfg.Compute.HITLTimeoutVal = 15 * time.Second
	cfg.Compute.PreviewEnabledVal = true
	cfg.Compute.PreviewListenAddrVal = previewAddr
	cfg.Compute.PreviewDomainVal = "preview.example.com"
	cfg.Compute.PreviewDefaultVisibilityVal = config.ComputePreviewVisibilityToken
	cfg.Compute.TraceEnabledVal = true

	var (
		mu         sync.Mutex
		gotMgrOpts sandbox.ManagerOptions
	)
	hooks := shutdownObserverHooks{
		orphanCleaner: computestore.OrphanCleanerFunc(func(_ context.Context, _ computestore.SandboxRecord) error {
			return nil
		}),
		onSandboxManagerOptions: func(opts sandbox.ManagerOptions) {
			mu.Lock()
			gotMgrOpts = opts
			mu.Unlock()
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- runWithConfigAndHooks(ctx, cfg, hooks)
	}()

	waitAdminReadyz(t, adminAddr)

	mu.Lock()
	mgrOpts := gotMgrOpts
	mu.Unlock()
	require.NotNil(t, mgrOpts.SecretVault)
	require.True(t, mgrOpts.MITMEnabled)
	require.Equal(t, sandbox.HITLActionWait, mgrOpts.HITLDefaultAction)
	require.Equal(t, 15*time.Second, mgrOpts.HITLTimeout)
	require.Equal(t, "preview.example.com", mgrOpts.PreviewDomain)
	require.Equal(t, sandbox.PreviewVisibilityToken, mgrOpts.PreviewDefaultVisibility)
	require.True(t, mgrOpts.TraceEnabled)

	secInfo, putErr := mgrOpts.SecretVault.PutSecret(context.Background(), sandbox.PutSecretRequest{
		Name:         "API_TOKEN",
		RealValue:    "real-secret-value-123",
		AllowedHosts: []string{"api.example.com"},
		Format:       "generic",
	})
	require.NoError(t, putErr)
	require.Equal(t, "API_TOKEN", secInfo.Name)
	require.NotEmpty(t, secInfo.Placeholder)

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+previewAddr+"/", http.NoBody)
	require.NoError(t, err)
	req.Host = "3000-missing-sb.preview.example.com"
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusNotFound, resp.StatusCode)

	cancel()
	select {
	case runErr := <-errCh:
		require.NoError(t, runErr)
	case <-time.After(5 * time.Second):
		t.Fatal("bowld did not stop cleanly")
	}
}

type fakeBowldSecurityManager struct {
	mu           sync.Mutex
	canaryEvents []sandbox.CanaryLeakEvent
	hitlReqs     []sandbox.HITLRequest
	hitlDecision sandbox.HITLDecision
}

func (f *fakeBowldSecurityManager) HandleCanaryLeak(_ context.Context, evt sandbox.CanaryLeakEvent) (sandbox.CanaryIncident, error) {
	f.mu.Lock()
	f.canaryEvents = append(f.canaryEvents, evt)
	f.mu.Unlock()
	return sandbox.CanaryIncident{IncidentID: "inc-test", SandboxInstanceUID: evt.SandboxInstanceUID}, nil
}

func (f *fakeBowldSecurityManager) EvaluateHITL(_ context.Context, req sandbox.HITLRequest) (sandbox.HITLDecision, error) {
	f.mu.Lock()
	f.hitlReqs = append(f.hitlReqs, req)
	dec := f.hitlDecision
	f.mu.Unlock()
	return dec, nil
}

func TestC9Step71_BowldSecurityWiring_GivenVaultAdapterLateBoundCallbacksAndEgressChildConfig_ThenEnforcesContracts(t *testing.T) {
	t.Run("defaultEgressChildConfig wires ChildFDEvent and leaves ConnHandler for RunChild MITM+Event wiring", func(t *testing.T) {
		cfg := defaultEgressChildConfig(nil)
		require.Equal(t, egress.ChildFDEvent, cfg.EventFD)
		require.Nil(t, cfg.ConnHandler)
		require.NotNil(t, cfg.Logger)
	})

	t.Run("egressVaultAdapter adapts CRUD, canary, resolve, and error mapping", func(t *testing.T) {
		vault, err := egress.NewSecretVault(egress.SecretVaultOptions{
			Path:      filepath.Join(t.TempDir(), "vault.enc"),
			MasterKey: "test-master-key-for-adapter",
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = vault.Close() })

		adapter := newEgressVaultAdapter(vault)
		sec, err := adapter.PutSecret(context.Background(), sandbox.PutSecretRequest{
			Name:         "OPENAI_KEY",
			RealValue:    "sk-real-value-42",
			AllowedHosts: []string{"api.openai.com"},
			Format:       "openai",
		})
		require.NoError(t, err)
		require.Equal(t, "OPENAI_KEY", sec.Name)
		require.Contains(t, sec.Placeholder, "sk-bowl-ghost-")
		require.False(t, sec.IsCanary)

		canary, err := adapter.PutSecret(context.Background(), sandbox.PutSecretRequest{
			Name:     "CANARY_SECRET",
			IsCanary: true,
		})
		require.NoError(t, err)
		require.True(t, canary.IsCanary)
		require.Contains(t, canary.Placeholder, "bowl_canary_")

		listed, err := adapter.ListSecrets(context.Background())
		require.NoError(t, err)
		require.Len(t, listed, 2)

		resolved, err := adapter.ResolveSecrets(context.Background(), []string{"OPENAI_KEY", "CANARY_SECRET"})
		require.NoError(t, err)
		require.Len(t, resolved, 2)
		require.Equal(t, []byte("sk-real-value-42"), resolved[0].RealValue)
		require.True(t, resolved[1].IsCanary)

		_, err = adapter.ResolveSecrets(context.Background(), []string{"MISSING"})
		require.ErrorIs(t, err, sandbox.ErrSecretNotFound)

		require.NoError(t, adapter.DeleteSecret(context.Background(), "OPENAI_KEY"))
		require.ErrorIs(t, adapter.DeleteSecret(context.Background(), "OPENAI_KEY"), sandbox.ErrSecretNotFound)
	})

	t.Run("bowldSecurityCallbacks fails closed before bind and forwards after bind", func(t *testing.T) {
		cb := newBowldSecurityCallbacks(nil)
		uid := uuid.Must(uuid.NewV7())

		dec, err := cb.evaluateHITL(context.Background(), egress.HITLRequest{
			SandboxInstanceUID: uid.String(),
			TargetHost:         "api.stripe.com",
			Port:               443,
		})
		require.NoError(t, err)
		require.False(t, dec.Approved)
		require.Contains(t, dec.Reason, "not ready")

		fakeMgr := &fakeBowldSecurityManager{
			hitlDecision: sandbox.HITLDecision{Approved: true, Reason: "approved by operator"},
		}
		cb.bind(fakeMgr)

		dec, err = cb.evaluateHITL(context.Background(), egress.HITLRequest{
			SandboxInstanceUID: uid.String(),
			Generation:         3,
			TargetHost:         "api.stripe.com",
			Port:               443,
			Method:             "POST",
			Path:               "/v1/charges",
		})
		require.NoError(t, err)
		require.True(t, dec.Approved)
		require.Equal(t, "approved by operator", dec.Reason)

		cb.handleCanaryLeak(egress.CanaryLeakEvent{
			SandboxInstanceUID: uid.String(),
			Generation:         3,
			SecretName:         "CANARY_SECRET",
			TargetHost:         "evil.example",
			Timestamp:          time.Now().UTC(),
		})
		fakeMgr.mu.Lock()
		require.Len(t, fakeMgr.hitlReqs, 1)
		require.Equal(t, uid, fakeMgr.hitlReqs[0].SandboxInstanceUID)
		require.Len(t, fakeMgr.canaryEvents, 1)
		require.Equal(t, "CANARY_SECRET", fakeMgr.canaryEvents[0].SecretName)
		require.Equal(t, uid, fakeMgr.canaryEvents[0].SandboxInstanceUID)
		fakeMgr.mu.Unlock()
	})

	t.Run("mapPreviewBackendError maps sandbox sentinels to preview sentinels", func(t *testing.T) {
		require.ErrorIs(t, mapPreviewBackendError(sandbox.ErrPreviewNotFound), preview.ErrPreviewNotFound)
		require.ErrorIs(t, mapPreviewBackendError(sandbox.ErrSandboxNotRunning), preview.ErrSandboxNotRunning)
		require.ErrorIs(t, mapPreviewBackendError(sandbox.ErrInstanceUIDMismatch), preview.ErrInstanceUIDMismatch)
	})
}
