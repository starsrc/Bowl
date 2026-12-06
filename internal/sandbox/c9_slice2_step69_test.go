package sandbox

import (
	"context"
	"encoding/json"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/guestproto"
)

type fakeSecretVault struct {
	mu      sync.Mutex
	secrets map[string]BoundSecret
	infos   map[string]SecretInfo
}

func newFakeSecretVault() *fakeSecretVault {
	return &fakeSecretVault{
		secrets: make(map[string]BoundSecret),
		infos:   make(map[string]SecretInfo),
	}
}

func (v *fakeSecretVault) seed(name, placeholder, realValue string, allowedHosts []string, isCanary bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	now := time.Now().UTC()
	v.secrets[name] = BoundSecret{
		Name:         name,
		Placeholder:  placeholder,
		RealValue:    []byte(realValue),
		AllowedHosts: append([]string(nil), allowedHosts...),
		IsCanary:     isCanary,
	}
	v.infos[name] = SecretInfo{
		Name:         name,
		Placeholder:  placeholder,
		AllowedHosts: append([]string(nil), allowedHosts...),
		IsCanary:     isCanary,
		CreatedAt:    now,
		UpdatedAt:    now,
	}
}

func (v *fakeSecretVault) PutSecret(_ context.Context, req PutSecretRequest) (SecretInfo, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	placeholder := "bowl_ghost_" + strings.ToLower(req.Name)
	now := time.Now().UTC()
	v.secrets[req.Name] = BoundSecret{
		Name:         req.Name,
		Placeholder:  placeholder,
		RealValue:    []byte(req.RealValue),
		AllowedHosts: append([]string(nil), req.AllowedHosts...),
		IsCanary:     req.IsCanary,
	}
	info := SecretInfo{
		Name:         req.Name,
		Placeholder:  placeholder,
		AllowedHosts: append([]string(nil), req.AllowedHosts...),
		Format:       req.Format,
		IsCanary:     req.IsCanary,
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	v.infos[req.Name] = info
	return info, nil
}

func (v *fakeSecretVault) ListSecrets(_ context.Context) ([]SecretInfo, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	out := make([]SecretInfo, 0, len(v.infos))
	for name := range v.infos {
		out = append(out, v.infos[name])
	}
	return out, nil
}

func (v *fakeSecretVault) DeleteSecret(_ context.Context, name string) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if _, ok := v.secrets[name]; !ok {
		return ErrSecretNotFound
	}
	delete(v.secrets, name)
	delete(v.infos, name)
	return nil
}

func (v *fakeSecretVault) ResolveSecrets(_ context.Context, names []string) ([]BoundSecret, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	out := make([]BoundSecret, 0, len(names))
	for _, name := range names {
		sec, ok := v.secrets[name]
		if !ok {
			return nil, ErrSecretNotFound
		}
		cp := sec
		cp.RealValue = append([]byte(nil), sec.RealValue...)
		cp.AllowedHosts = append([]string(nil), sec.AllowedHosts...)
		out = append(out, cp)
	}
	return out, nil
}

type recordingNetworkController struct {
	*fakeNetworkController
	reqMu        sync.Mutex
	allocateReqs []NetworkAllocateRequest
}

func newRecordingNetworkController(netnsPath string) *recordingNetworkController {
	return &recordingNetworkController{
		fakeNetworkController: newFakeNetworkController(netnsPath),
	}
}

func (r *recordingNetworkController) Allocate(ctx context.Context, req NetworkAllocateRequest) (NetworkAllocation, error) {
	r.reqMu.Lock()
	r.allocateReqs = append(r.allocateReqs, req)
	r.reqMu.Unlock()
	alloc, err := r.fakeNetworkController.Allocate(ctx, req)
	if err != nil {
		return NetworkAllocation{}, err
	}
	alloc.Secrets = req.Secrets
	alloc.HITLRules = req.HITLRules
	alloc.MITMEnabled = req.MITMEnabled
	return alloc, nil
}

func TestC9Step69_GhostCredentialsPlaceholderInjectionAndFailClosed(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)
	_, rt := newC7RuntimeHarness(t, h)

	var (
		envMu        sync.Mutex
		capturedEnvs [][]string
	)
	origDialer := rt.dialer
	rt.dialer = guestDialerFunc(func(_ context.Context, _ vmHandle, _ guestproto.ClientOptions) (*guestproto.Client, error) {
		cli, _ := startTestGuest(t, nil, func(_ context.Context, method string, params json.RawMessage) (any, error) {
			if method == guestproto.MethodExecStart {
				var req guestproto.ExecStartRequest
				require.NoError(t, json.Unmarshal(params, &req))
				envMu.Lock()
				capturedEnvs = append(capturedEnvs, append([]string(nil), req.Env...))
				envMu.Unlock()
				return guestproto.ExecStartResponse{ProcID: "proc-1", PID: 101}, nil
			}
			return nil, nil
		})
		return cli, nil
	})
	_ = origDialer

	netCtrl := newRecordingNetworkController("/var/run/netns/bowl-data")
	optsNoVault := c8ManagerOpts(h, netCtrl)
	mgrNoVault, err := newManagerWithRuntime(optsNoVault, rt)
	require.NoError(t, err)
	defer func() { _ = mgrNoVault.StopAll(context.Background()) }()

	_, err = mgrNoVault.CreateSandbox(ctx, CreateSandboxRequest{
		SandboxID:   "sb-no-vault",
		NetworkMode: NetworkModeEgress,
		SecretNames: []string{"OPENAI_API_KEY"},
	})
	require.ErrorIs(t, err, ErrSecretVaultUnavailable)
	require.Zero(t, netCtrl.activeCount())

	vault := newFakeSecretVault()
	vault.seed("OPENAI_API_KEY", "sk-bowl-ghost-11112222333344445555666677778888", "sk-real-super-secret-value", []string{"api.openai.com"}, false)

	h2 := newSandboxHarness(t)
	_, rt2 := newC7RuntimeHarness(t, h2)
	rt2.dialer = rt.dialer
	netCtrl2 := newRecordingNetworkController("/var/run/netns/bowl-data")
	opts := c8ManagerOpts(h2, netCtrl2)
	opts.SecretVault = vault
	mgr, err := newManagerWithRuntime(opts, rt2)
	require.NoError(t, err)
	defer func() { _ = mgr.StopAll(context.Background()) }()

	_, err = mgr.CreateSandbox(ctx, CreateSandboxRequest{
		SandboxID:   "sb-missing-secret",
		NetworkMode: NetworkModeEgress,
		SecretNames: []string{"NON_EXISTENT_SECRET"},
	})
	require.ErrorIs(t, err, ErrSecretNotFound)
	require.Zero(t, netCtrl2.activeCount())

	created, err := mgr.CreateSandbox(ctx, CreateSandboxRequest{
		SandboxID:   "sb-ghost-ok",
		NetworkMode: NetworkModeEgress,
		SecretNames: []string{"OPENAI_API_KEY"},
		HITLRules: []HITLRule{
			{
				DomainPatterns: []string{"api.stripe.com"},
				Action:         HITLActionWait,
				Timeout:        15 * time.Second,
			},
		},
	})
	require.NoError(t, err)
	require.True(t, created.MITMEnabled)
	require.Equal(t, []string{"OPENAI_API_KEY"}, created.SecretNames)

	netCtrl2.reqMu.Lock()
	require.Len(t, netCtrl2.allocateReqs, 1)
	allocReq := netCtrl2.allocateReqs[0]
	netCtrl2.reqMu.Unlock()
	require.True(t, allocReq.MITMEnabled)
	require.Len(t, allocReq.Secrets, 1)
	require.Equal(t, "OPENAI_API_KEY", allocReq.Secrets[0].Name)
	require.Equal(t, "sk-bowl-ghost-11112222333344445555666677778888", allocReq.Secrets[0].Placeholder)
	require.Equal(t, []byte("sk-real-super-secret-value"), allocReq.Secrets[0].RealValue)
	require.Len(t, allocReq.HITLRules, 1)

	_, err = mgr.ExecStart(ctx, "sb-ghost-ok", ExecRequest{
		Command: []string{"env"},
		Env:     []string{"APP_ENV=prod"},
	})
	require.NoError(t, err)

	envMu.Lock()
	require.Len(t, capturedEnvs, 1)
	gotEnv := capturedEnvs[0]
	envMu.Unlock()
	require.Contains(t, gotEnv, "APP_ENV=prod")
	require.Contains(t, gotEnv, "OPENAI_API_KEY=sk-bowl-ghost-11112222333344445555666677778888")
	for _, entry := range gotEnv {
		require.NotContains(t, entry, "sk-real-super-secret-value")
	}
}

func TestC9Step69_CanaryLeakPersistsAndDebouncesForensicCheckpoint(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)
	c7h, rt := newC7RuntimeHarness(t, h)

	quiesceEntered := make(chan struct{}, 4)
	releaseQuiesce := make(chan struct{})
	var checkpointCalls atomic.Int32

	origDialer := rt.dialer
	rt.dialer = guestDialerFunc(func(dCtx context.Context, vm vmHandle, opts guestproto.ClientOptions) (*guestproto.Client, error) {
		_ = origDialer
		_ = dCtx
		_ = vm
		_ = opts
		st := &c7GuestState{}
		baseHandler := newC7GuestHandler(st)
		cli, _ := startTestGuest(t, nil, func(hCtx context.Context, method string, params json.RawMessage) (any, error) {
			if method == guestproto.MethodQuiesce {
				checkpointCalls.Add(1)
				quiesceEntered <- struct{}{}
				<-releaseQuiesce
			}
			return baseHandler(hCtx, method, params)
		})
		return cli, nil
	})
	_ = c7h

	opts := h.baseOptions()
	opts.SnapshotDir = filepath.Join(h.dir, "snaps")
	mgr, err := newManagerWithRuntime(opts, rt)
	require.NoError(t, err)
	defer func() { _ = mgr.StopAll(context.Background()) }()

	sb, err := mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: "sb-canary-debounce"})
	require.NoError(t, err)

	evt := CanaryLeakEvent{
		SandboxInstanceUID: sb.SandboxInstanceUID,
		Generation:         1,
		SecretName:         "CANARY_AWS_KEY",
		TargetHost:         "exfil.attacker.example",
	}

	inc1, err := mgr.HandleCanaryLeak(ctx, evt)
	require.NoError(t, err)
	require.NotEmpty(t, inc1.IncidentID)
	require.Equal(t, "sb-canary-debounce", inc1.SandboxID)
	require.Equal(t, "CANARY_AWS_KEY", inc1.SecretName)

	select {
	case <-quiesceEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for forensic checkpoint to enter quiesce")
	}

	inc2, err := mgr.HandleCanaryLeak(ctx, CanaryLeakEvent{
		SandboxInstanceUID: sb.SandboxInstanceUID,
		Generation:         1,
		SecretName:         "CANARY_AWS_KEY",
		TargetHost:         "exfil2.attacker.example",
	})
	require.NoError(t, err)
	inc3, err := mgr.HandleCanaryLeak(ctx, CanaryLeakEvent{
		SandboxInstanceUID: sb.SandboxInstanceUID,
		Generation:         1,
		SecretName:         "CANARY_STRIPE_KEY",
		TargetHost:         "exfil3.attacker.example",
	})
	require.NoError(t, err)
	require.NotEqual(t, inc1.IncidentID, inc2.IncidentID)
	require.NotEqual(t, inc2.IncidentID, inc3.IncidentID)

	close(releaseQuiesce)

	require.Eventually(t, func() bool {
		list, lErr := mgr.ListCanaryIncidents(ctx, "sb-canary-debounce")
		if lErr != nil || len(list) != 3 {
			return false
		}
		return list[0].ForensicSnapshotID != ""
	}, 5*time.Second, 20*time.Millisecond)

	require.Equal(t, int32(1), checkpointCalls.Load())

	incidents, err := mgr.ListCanaryIncidents(ctx, "sb-canary-debounce")
	require.NoError(t, err)
	require.Len(t, incidents, 3)
	snapID := incidents[0].ForensicSnapshotID
	require.NotEmpty(t, snapID)
	for _, inc := range incidents {
		require.Equal(t, snapID, inc.ForensicSnapshotID)
	}
}

func TestC9Step69_HITLApprovalRegistryDenyWaitResolveAndTimeout(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)
	_, rt := newC7RuntimeHarness(t, h)

	optsDeny := h.baseOptions()
	optsDeny.HITLDefaultAction = HITLActionDeny
	mgrDeny, err := newManagerWithRuntime(optsDeny, rt)
	require.NoError(t, err)
	defer func() { _ = mgrDeny.StopAll(context.Background()) }()

	uid, err := uuid.NewV7()
	require.NoError(t, err)

	decDeny, err := mgrDeny.EvaluateHITL(ctx, HITLRequest{
		SandboxID:          "sb-hitl-1",
		SandboxInstanceUID: uid,
		TargetHost:         "api.stripe.com",
		Port:               443,
		Method:             "POST",
		Path:               "/v1/charges",
	})
	require.NoError(t, err)
	require.False(t, decDeny.Approved)
	require.False(t, decDeny.TimedOut)

	pending, err := mgrDeny.ListApprovals(ctx, "")
	require.NoError(t, err)
	require.Empty(t, pending)

	hWait := newSandboxHarness(t)
	_, rtWait := newC7RuntimeHarness(t, hWait)
	optsWait := hWait.baseOptions()
	optsWait.HITLDefaultAction = HITLActionWait
	optsWait.HITLTimeout = 2 * time.Second
	mgrWait, err := newManagerWithRuntime(optsWait, rtWait)
	require.NoError(t, err)
	defer func() { _ = mgrWait.StopAll(context.Background()) }()

	type evalResult struct {
		dec HITLDecision
		err error
	}
	approveCh := make(chan evalResult, 1)
	go func() {
		d, e := mgrWait.EvaluateHITL(ctx, HITLRequest{
			SandboxID:          "sb-hitl-wait",
			SandboxInstanceUID: uid,
			TargetHost:         "api.github.com",
			Port:               443,
			Method:             "POST",
			Path:               "/repos/org/repo/issues",
		})
		approveCh <- evalResult{dec: d, err: e}
	}()

	var approvalID string
	require.Eventually(t, func() bool {
		list, lErr := mgrWait.ListApprovals(ctx, "sb-hitl-wait")
		if lErr != nil || len(list) != 1 {
			return false
		}
		approvalID = list[0].ApprovalID
		return approvalID != "" && list[0].Status == ApprovalStatusPending
	}, 2*time.Second, 10*time.Millisecond)

	resolved, err := mgrWait.ResolveApproval(ctx, approvalID, true, "approved by operator")
	require.NoError(t, err)
	require.Equal(t, ApprovalStatusApproved, resolved.Status)
	require.Equal(t, "approved by operator", resolved.Reason)

	res := <-approveCh
	require.NoError(t, res.err)
	require.True(t, res.dec.Approved)
	require.Equal(t, approvalID, res.dec.ApprovalID)
	require.Equal(t, "approved by operator", res.dec.Reason)

	denyCh := make(chan evalResult, 1)
	go func() {
		d, e := mgrWait.EvaluateHITL(ctx, HITLRequest{
			SandboxID:          "sb-hitl-wait",
			SandboxInstanceUID: uid,
			TargetHost:         "danger.example",
			Port:               443,
		})
		denyCh <- evalResult{dec: d, err: e}
	}()

	var denyApprovalID string
	require.Eventually(t, func() bool {
		list, lErr := mgrWait.ListApprovals(ctx, "sb-hitl-wait")
		if lErr != nil || len(list) != 1 {
			return false
		}
		denyApprovalID = list[0].ApprovalID
		return denyApprovalID != ""
	}, 2*time.Second, 10*time.Millisecond)

	resolvedDeny, err := mgrWait.ResolveApproval(ctx, denyApprovalID, false, "rejected by operator")
	require.NoError(t, err)
	require.Equal(t, ApprovalStatusDenied, resolvedDeny.Status)

	resDeny := <-denyCh
	require.NoError(t, resDeny.err)
	require.False(t, resDeny.dec.Approved)
	require.Equal(t, "rejected by operator", resDeny.dec.Reason)

	decTimeout, err := mgrWait.EvaluateHITL(ctx, HITLRequest{
		SandboxID:          "sb-hitl-timeout",
		SandboxInstanceUID: uid,
		TargetHost:         "slow.example",
		Port:               443,
		Timeout:            40 * time.Millisecond,
	})
	require.NoError(t, err)
	require.False(t, decTimeout.Approved)
	require.True(t, decTimeout.TimedOut)

	afterTimeout, err := mgrWait.ListApprovals(ctx, "sb-hitl-timeout")
	require.NoError(t, err)
	require.Empty(t, afterTimeout)

	_, err = mgrWait.ResolveApproval(ctx, "unknown-id", true, "")
	require.ErrorIs(t, err, ErrApprovalNotFound)
}

func TestC9Step69_PreviewCRUDDeleteCleanupAndRunningOnlyDialFailClosed(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)
	_, rt := newC7RuntimeHarness(t, h)

	opts := h.baseOptions()
	opts.SnapshotDir = filepath.Join(h.dir, "snaps")
	opts.PreviewDomain = "preview.example.com"
	opts.PreviewDefaultVisibility = PreviewVisibilityPrivate
	mgr, err := newManagerWithRuntime(opts, rt)
	require.NoError(t, err)
	defer func() { _ = mgr.StopAll(context.Background()) }()

	sb, err := mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: "sb-prev"})
	require.NoError(t, err)

	_, err = mgr.CreatePreview(ctx, CreatePreviewRequest{SandboxID: "sb-prev", Port: 0})
	require.ErrorIs(t, err, ErrInvalidRequest)

	pPrivate, err := mgr.CreatePreview(ctx, CreatePreviewRequest{
		SandboxID: "sb-prev",
		Port:      3000,
	})
	require.NoError(t, err)
	require.Equal(t, PreviewVisibilityPrivate, pPrivate.Visibility)
	require.Empty(t, pPrivate.Token)
	require.Equal(t, sb.SandboxInstanceUID, pPrivate.SandboxInstanceUID)
	require.Equal(t, "https://3000-sb-prev.preview.example.com", pPrivate.URL)

	pToken, err := mgr.CreatePreview(ctx, CreatePreviewRequest{
		SandboxID:  "sb-prev",
		Port:       8080,
		Visibility: PreviewVisibilityToken,
	})
	require.NoError(t, err)
	require.Equal(t, PreviewVisibilityToken, pToken.Visibility)
	require.GreaterOrEqual(t, len(pToken.Token), 32)
	require.Equal(t, "https://8080-sb-prev.preview.example.com", pToken.URL)

	resolved, err := mgr.ResolvePreview(ctx, "sb-prev", 8080)
	require.NoError(t, err)
	require.Equal(t, pToken.PreviewID, resolved.PreviewID)
	require.Equal(t, pToken.Token, resolved.Token)

	listed, err := mgr.ListPreviews(ctx, "sb-prev")
	require.NoError(t, err)
	require.Len(t, listed, 2)
	ports := []uint16{listed[0].Port, listed[1].Port}
	require.True(t, slices.Contains(ports, 3000))
	require.True(t, slices.Contains(ports, 8080))

	require.NoError(t, mgr.DeletePreview(ctx, pPrivate.PreviewID))
	_, err = mgr.ResolvePreview(ctx, "sb-prev", 3000)
	require.ErrorIs(t, err, ErrPreviewNotFound)

	hibInfo, err := mgr.HibernateSandbox(ctx, "sb-prev")
	require.NoError(t, err)
	require.Equal(t, computestore.StateHibernated, hibInfo.State)

	_, err = mgr.DialPreviewByInstanceUID(ctx, sb.SandboxInstanceUID, 8080)
	require.ErrorIs(t, err, ErrSandboxNotRunning)
	afterDial, err := mgr.GetSandbox(ctx, "sb-prev")
	require.NoError(t, err)
	require.Equal(t, computestore.StateHibernated, afterDial.State)

	woken, err := mgr.WakeSandbox(ctx, "sb-prev")
	require.NoError(t, err)
	require.NotEqual(t, sb.SandboxInstanceUID, woken.SandboxInstanceUID)

	_, err = mgr.DialPreviewByInstanceUID(ctx, sb.SandboxInstanceUID, 8080)
	require.ErrorIs(t, err, ErrInstanceUIDMismatch)

	require.NoError(t, mgr.DeleteSandbox(ctx, DeleteSandboxRequest{SandboxID: "sb-prev"}))
	afterDelete, err := mgr.ListPreviews(ctx, "sb-prev")
	require.NoError(t, err)
	require.Empty(t, afterDelete)

	_, err = mgr.DialPreviewByInstanceUID(ctx, woken.SandboxInstanceUID, 8080)
	require.ErrorIs(t, err, ErrSandboxNotRunning)
}

func TestC9Step69_DialPreviewByInstanceUIDWiresThroughGuestProtoPreviewDial(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)
	_, rt := newC7RuntimeHarness(t, h)

	var (
		mu       sync.Mutex
		dialedPt uint16
	)
	rt.dialer = guestDialerFunc(func(_ context.Context, _ vmHandle, _ guestproto.ClientOptions) (*guestproto.Client, error) {
		var gs *testGuestServer
		cli, srv := startTestGuest(t, nil, func(_ context.Context, method string, params json.RawMessage) (any, error) {
			if method != guestproto.MethodPreviewDial {
				return nil, nil
			}
			var req guestproto.PreviewDialRequest
			if err := json.Unmarshal(params, &req); err != nil {
				return nil, err
			}
			mu.Lock()
			dialedPt = req.Port
			mu.Unlock()
			const streamID uint64 = 77
			st := gs.dataMux.OpenStream(streamID)
			go func() {
				defer func() { _ = st.CloseWrite() }()
				buf := make([]byte, 64)
				n, rErr := st.Read(buf)
				if rErr != nil && n == 0 {
					return
				}
				_, _ = st.Write(append([]byte("echo:"), buf[:n]...))
			}()
			return guestproto.PreviewDialResponse{StreamID: streamID}, nil
		})
		gs = srv
		return cli, nil
	})

	opts := h.baseOptions()
	opts.PreviewDomain = "preview.example.com"
	mgr, err := newManagerWithRuntime(opts, rt)
	require.NoError(t, err)
	defer func() { _ = mgr.StopAll(context.Background()) }()

	sb, err := mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: "sb-prev-dial"})
	require.NoError(t, err)

	route, err := mgr.CreatePreview(ctx, CreatePreviewRequest{
		SandboxID: "sb-prev-dial",
		Port:      8080,
	})
	require.NoError(t, err)
	require.Equal(t, sb.SandboxInstanceUID, route.SandboxInstanceUID)

	conn, err := mgr.DialPreviewByInstanceUID(ctx, route.SandboxInstanceUID, route.Port)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	_, err = conn.Write([]byte("hello-preview"))
	require.NoError(t, err)

	reply, err := io.ReadAll(conn)
	require.NoError(t, err)
	require.Equal(t, "echo:hello-preview", string(reply))

	mu.Lock()
	gotPort := dialedPt
	mu.Unlock()
	require.Equal(t, uint16(8080), gotPort)
}
