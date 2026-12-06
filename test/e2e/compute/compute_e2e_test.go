package compute_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	computeapi "github.com/starsrc/bowl/internal/api/compute"
	"github.com/starsrc/bowl/internal/api/storage"
	"github.com/starsrc/bowl/internal/blk"
	"github.com/starsrc/bowl/internal/cli"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/guestproto"
	"github.com/starsrc/bowl/internal/rpc"
	"github.com/starsrc/bowl/internal/sandbox"
)

type e2eBlkHandle struct {
	devID   uint32
	devPath string
	done    chan struct{}
	once    sync.Once
	onStop  func(context.Context) error
}

func (h *e2eBlkHandle) DeviceID() uint32      { return h.devID }
func (h *e2eBlkHandle) DevicePath() string    { return h.devPath }
func (h *e2eBlkHandle) Wait() <-chan struct{} { return h.done }

func (h *e2eBlkHandle) Stop(ctx context.Context) error {
	var err error
	h.once.Do(func() {
		if h.onStop != nil {
			err = h.onStop(ctx)
		}
		close(h.done)
	})
	return err
}

type e2eBlkDriver struct {
	mu       sync.Mutex
	nextID   uint32
	attached map[uint32]bool
}

func newE2EBlkDriver() *e2eBlkDriver {
	return &e2eBlkDriver{
		attached: make(map[uint32]bool),
	}
}

func (d *e2eBlkDriver) Attach(_ context.Context, _ blk.DeviceConfig, _ blk.IOHandler) (blk.DeviceHandle, error) {
	d.mu.Lock()
	devID := d.nextID
	d.nextID++
	d.attached[devID] = true
	d.mu.Unlock()

	return &e2eBlkHandle{
		devID:   devID,
		devPath: fmt.Sprintf("/dev/ublkb%d", devID),
		done:    make(chan struct{}),
		onStop: func(_ context.Context) error {
			d.mu.Lock()
			delete(d.attached, devID)
			d.mu.Unlock()
			return nil
		},
	}, nil
}

func (d *e2eBlkDriver) activeCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.attached)
}

type fakeGuestProc struct {
	info        guestproto.ProcessInfo
	stdout      []byte
	stderr      []byte
	exitCode    int
	signal      int
	exited      bool
	ptyInStream *guestproto.Stream
	ptyOutMux   *guestproto.DataMux
	ptyReceived []byte
	ptyDetached bool
	mu          sync.Mutex
}

type fakeGuestRuntime struct {
	ctrlSrv      *guestproto.ControlServer
	dataMux      *guestproto.DataMux
	client       *guestproto.Client
	cancel       context.CancelFunc
	mu           sync.Mutex
	nextProcSeq  int
	nextStreamID uint64
	procs        map[string]*fakeGuestProc
}

func startFakeGuestRuntime() *fakeGuestRuntime {
	ctrlCli, ctrlSrvConn := net.Pipe()
	dataCli, dataSrvConn := net.Pipe()
	ctx, cancel := context.WithCancel(context.Background())

	rt := &fakeGuestRuntime{
		cancel:       cancel,
		nextStreamID: 10,
		procs:        make(map[string]*fakeGuestProc),
	}
	rt.dataMux = guestproto.NewDataMux(dataSrvConn, guestproto.DataMuxOptions{
		MaxFrameBytes:   16 << 10,
		InitialWindow:   64 << 10,
		MaxStreamBuffer: 256 << 10,
	})

	rt.ctrlSrv = guestproto.NewControlServer(func(hctx context.Context, method string, params json.RawMessage) (any, error) {
		switch method {
		case guestproto.MethodPing:
			return guestproto.PingResponse{PID: 1, Ready: true}, nil
		case guestproto.MethodShutdown:
			return guestproto.ShutdownResponse{Accepted: true}, nil
		case guestproto.MethodExecStart:
			var req guestproto.ExecStartRequest
			if err := json.Unmarshal(params, &req); err != nil {
				return nil, err
			}
			rt.mu.Lock()
			rt.nextProcSeq++
			procID := fmt.Sprintf("proc-%d", rt.nextProcSeq)
			pid := 1000 + rt.nextProcSeq
			outID := rt.nextStreamID
			rt.nextStreamID++
			errID := rt.nextStreamID
			rt.nextStreamID++

			stdout, stderr, exitCode, sig := evalFakeCommand(req.Command)
			fp := &fakeGuestProc{
				info: guestproto.ProcessInfo{
					ProcID:     procID,
					PID:        pid,
					Command:    append([]string(nil), req.Command...),
					State:      "exited",
					ExitCode:   exitCode,
					Signal:     sig,
					Background: req.Background,
				},
				stdout:   stdout,
				stderr:   stderr,
				exitCode: exitCode,
				signal:   sig,
				exited:   true,
			}
			if req.Background {
				fp.info.State = "running"
			}
			rt.procs[procID] = fp
			rt.mu.Unlock()

			if !req.Background {
				outStream := rt.dataMux.OpenStream(outID)
				errStream := rt.dataMux.OpenStream(errID)
				go func() {
					if len(stdout) > 0 {
						_, _ = outStream.WriteContext(hctx, stdout)
					}
					_ = outStream.CloseWrite()
					if len(stderr) > 0 {
						_, _ = errStream.WriteContext(hctx, stderr)
					}
					_ = errStream.CloseWrite()
				}()
			}

			return guestproto.ExecStartResponse{
				ProcID:         procID,
				PID:            pid,
				StdoutStreamID: outID,
				StderrStreamID: errID,
			}, nil

		case guestproto.MethodProcList:
			rt.mu.Lock()
			list := make([]guestproto.ProcessInfo, 0, len(rt.procs))
			for _, fp := range rt.procs {
				list = append(list, fp.info)
			}
			rt.mu.Unlock()
			return guestproto.ProcListResponse{Processes: list}, nil

		case guestproto.MethodProcWait:
			var req guestproto.ProcWaitRequest
			if err := json.Unmarshal(params, &req); err != nil {
				return nil, err
			}
			rt.mu.Lock()
			fp, ok := rt.procs[req.ProcID]
			rt.mu.Unlock()
			if !ok {
				return nil, errors.New("process not found")
			}
			return guestproto.ProcWaitResponse{
				ProcID:   fp.info.ProcID,
				PID:      fp.info.PID,
				ExitCode: fp.exitCode,
				Signal:   fp.signal,
				Exited:   fp.exited,
			}, nil

		case guestproto.MethodProcConnect:
			var req guestproto.ProcConnectRequest
			if err := json.Unmarshal(params, &req); err != nil {
				return nil, err
			}
			rt.mu.Lock()
			fp, ok := rt.procs[req.ProcID]
			if !ok {
				rt.mu.Unlock()
				return nil, errors.New("process not found")
			}
			if fp.info.IsPTY || !fp.info.Background {
				rt.mu.Unlock()
				return nil, errors.New("invalid argument: process is not a background exec process")
			}
			outID := rt.nextStreamID
			rt.nextStreamID++
			errID := rt.nextStreamID
			rt.nextStreamID++
			rt.mu.Unlock()

			outStream := rt.dataMux.OpenStream(outID)
			errStream := rt.dataMux.OpenStream(errID)
			go func() {
				if len(fp.stdout) > 0 {
					_, _ = outStream.WriteContext(context.Background(), fp.stdout)
				}
				_ = outStream.CloseWrite()
				if len(fp.stderr) > 0 {
					_, _ = errStream.WriteContext(context.Background(), fp.stderr)
				}
				_ = errStream.CloseWrite()
			}()
			return guestproto.ProcConnectResponse{
				StdoutStreamID: outID,
				StderrStreamID: errID,
			}, nil

		case guestproto.MethodPTYSpawn:
			var req guestproto.PTYSpawnRequest
			if err := json.Unmarshal(params, &req); err != nil {
				return nil, err
			}
			rt.mu.Lock()
			rt.nextProcSeq++
			ptyID := fmt.Sprintf("pty-%d", rt.nextProcSeq)
			pid := 2000 + rt.nextProcSeq
			fp := &fakeGuestProc{
				info: guestproto.ProcessInfo{
					ProcID:  ptyID,
					PID:     pid,
					Command: append([]string(nil), req.Command...),
					State:   "running",
					IsPTY:   true,
				},
			}
			rt.procs[ptyID] = fp
			rt.mu.Unlock()
			return guestproto.PTYSpawnResponse{PTYID: ptyID, PID: pid}, nil

		case guestproto.MethodPTYAttach:
			var req guestproto.PTYAttachRequest
			if err := json.Unmarshal(params, &req); err != nil {
				return nil, err
			}
			rt.mu.Lock()
			fp, ok := rt.procs[req.PTYID]
			if !ok {
				rt.mu.Unlock()
				return nil, errors.New("pty not found")
			}
			inID := rt.nextStreamID
			rt.nextStreamID++
			outID := rt.nextStreamID
			rt.nextStreamID++
			sessID := fmt.Sprintf("sess-%d", inID)
			rt.mu.Unlock()

			inStream := rt.dataMux.OpenStream(inID)
			outStream := rt.dataMux.OpenStream(outID)
			fp.mu.Lock()
			fp.ptyInStream = inStream
			fp.ptyOutMux = rt.dataMux
			fp.mu.Unlock()

			go func() {
				buf := make([]byte, 4096)
				for {
					n, rErr := inStream.ReadContext(ctx, buf)
					if n > 0 {
						chunk := append([]byte(nil), buf[:n]...)
						fp.mu.Lock()
						fp.ptyReceived = append(fp.ptyReceived, chunk...)
						fp.mu.Unlock()
						_, _ = outStream.WriteContext(ctx, chunk)
					}
					if rErr != nil {
						_ = outStream.CloseWrite()
						return
					}
				}
			}()

			return guestproto.PTYAttachResponse{
				SessionID:      sessID,
				InputStreamID:  inID,
				OutputStreamID: outID,
			}, nil

		case guestproto.MethodPTYDetach:
			var req guestproto.PTYDetachRequest
			if err := json.Unmarshal(params, &req); err != nil {
				return nil, err
			}
			rt.mu.Lock()
			fp, ok := rt.procs[req.PTYID]
			rt.mu.Unlock()
			if ok {
				fp.mu.Lock()
				fp.ptyDetached = true
				if fp.ptyInStream != nil {
					_ = fp.ptyInStream.CloseWrite()
				}
				fp.mu.Unlock()
			}
			return guestproto.PTYDetachResponse{Detached: true}, nil

		case guestproto.MethodPTYResize:
			return guestproto.PTYResizeResponse{Resized: true}, nil

		default:
			return nil, guestproto.ErrMethodNotFound
		}
	}, guestproto.ControlServerOptions{})

	go func() {
		_ = rt.ctrlSrv.ServeConn(ctx, ctrlSrvConn)
	}()

	rt.client = guestproto.NewClient(ctrlCli, dataCli, guestproto.ClientOptions{
		Data: guestproto.DataMuxOptions{
			MaxFrameBytes:   16 << 10,
			InitialWindow:   64 << 10,
			MaxStreamBuffer: 256 << 10,
		},
	})
	return rt
}

func (rt *fakeGuestRuntime) close() {
	rt.cancel()
	_ = rt.client.Close()
	_ = rt.dataMux.Close()
}

func evalFakeCommand(cmd []string) (stdout, stderr []byte, exitCode, signal int) {
	joined := strings.Join(cmd, " ")
	switch {
	case strings.Contains(joined, "exit 42"):
		return []byte("before-exit\n"), []byte("err-42\n"), 42, 0
	case strings.Contains(joined, "sigkill"):
		return nil, nil, 0, 9
	case strings.Contains(joined, "bg-job"):
		return []byte("bg-log-line-1\nbg-log-line-2\n"), []byte("bg-warn\n"), 0, 0
	default:
		return []byte("exec-ok:" + joined + "\n"), nil, 0, 0
	}
}

type activeE2ESandbox struct {
	info   sandbox.Info
	blkDev *blk.Device
	guest  *fakeGuestRuntime
}

type e2eSandboxBackend struct {
	node   *disk.NodeStore
	store  *computestore.Store
	blkMgr *blk.Manager

	mu      sync.Mutex
	active  map[string]*activeE2ESandbox
	nextPID atomic.Int32
}

func newE2ESandboxBackend(node *disk.NodeStore, store *computestore.Store, blkMgr *blk.Manager) *e2eSandboxBackend {
	b := &e2eSandboxBackend{
		node:   node,
		store:  store,
		blkMgr: blkMgr,
		active: make(map[string]*activeE2ESandbox),
	}
	b.nextPID.Store(5000)
	return b
}

func (b *e2eSandboxBackend) CreateSandbox(ctx context.Context, req sandbox.CreateSandboxRequest) (sandbox.Info, error) {
	b.mu.Lock()
	if _, exists := b.active[req.SandboxID]; exists {
		b.mu.Unlock()
		return sandbox.Info{}, sandbox.ErrAlreadyExists
	}
	b.mu.Unlock()

	rootfsBranch := req.RootFSBranch
	if rootfsBranch == "" {
		rootfsBranch = disk.DefaultBranchName
	}
	rootfsDiskID := req.RootFSDiskID
	ownsRootFS := false
	if rootfsDiskID == uuid.Nil {
		virtSize := req.RootFSBytes
		if virtSize == 0 {
			virtSize = 4 << 20
		}
		maxBytes := req.RootFSMaxBytes
		if maxBytes == 0 {
			maxBytes = virtSize
		}
		dInfo, err := b.node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
			Name:             "sandbox-rootfs-" + req.SandboxID,
			MaxBytes:         maxBytes,
			Kind:             disk.KindRootFS,
			VirtualSizeBytes: virtSize,
		})
		if err != nil {
			return sandbox.Info{}, err
		}
		rootfsDiskID = uuid.MustParse(dInfo.DiskID)
		ownsRootFS = true
	}

	wsBranch := req.WorkspaceBranch
	if wsBranch == "" {
		wsBranch = disk.DefaultBranchName
	}
	wsDiskID := req.WorkspaceDiskID
	ownsWS := false
	if wsDiskID == uuid.Nil {
		dInfo, err := b.node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
			Name:     "sandbox-ws-" + req.SandboxID,
			MaxBytes: 16 << 20,
			Kind:     disk.KindWorkspace,
		})
		if err != nil {
			return sandbox.Info{}, err
		}
		wsDiskID = uuid.MustParse(dInfo.DiskID)
		ownsWS = true
	}

	rec, err := b.store.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID:         req.SandboxID,
		RootFSDiskID:      rootfsDiskID,
		RootFSBranch:      rootfsBranch,
		WorkspaceDiskID:   wsDiskID,
		WorkspaceBranch:   wsBranch,
		OwnsRootFSDisk:    ownsRootFS,
		OwnsWorkspaceDisk: ownsWS,
	})
	if err != nil {
		return sandbox.Info{}, err
	}

	blkDev, err := b.blkMgr.Attach(ctx, blk.AttachRequest{
		DiskID: rootfsDiskID,
		Branch: rootfsBranch,
	})
	if err != nil {
		return sandbox.Info{}, err
	}
	ublkDevID := int32(blkDev.Info().DeviceID)
	vmPID := int(b.nextPID.Add(1))

	runningRec, err := b.store.MarkRunning(ctx, rec.SandboxInstanceUID, computestore.RunningUpdate{
		VMPID:     vmPID,
		UblkDevID: &ublkDevID,
	})
	if err != nil {
		_ = blkDev.Detach(ctx, true)
		return sandbox.Info{}, err
	}

	guest := startFakeGuestRuntime()
	info := infoFromRecord(runningRec)

	b.mu.Lock()
	b.active[req.SandboxID] = &activeE2ESandbox{
		info:   info,
		blkDev: blkDev,
		guest:  guest,
	}
	b.mu.Unlock()
	return info, nil
}

func infoFromRecord(rec computestore.SandboxRecord) sandbox.Info {
	var ublkCopy *int32
	if rec.UblkDevID != nil {
		v := *rec.UblkDevID
		ublkCopy = &v
	}
	return sandbox.Info{
		SandboxID:          rec.SandboxID,
		SandboxInstanceUID: rec.SandboxInstanceUID,
		State:              rec.State,
		RootFSDiskID:       rec.RootFSDiskID,
		RootFSBranch:       rec.RootFSBranch,
		OwnsRootFSDisk:     rec.OwnsRootFSDisk,
		WorkspaceDiskID:    rec.WorkspaceDiskID,
		WorkspaceBranch:    rec.WorkspaceBranch,
		OwnsWorkspaceDisk:  rec.OwnsWorkspaceDisk,
		JailerUID:          rec.JailerUID,
		JailerGID:          rec.JailerGID,
		UblkDevID:          ublkCopy,
		VMPID:              rec.VMPID,
		CreatedAt:          rec.CreatedAt,
		UpdatedAt:          rec.UpdatedAt,
		LastError:          rec.LastError,
	}
}

func (b *e2eSandboxBackend) GetSandbox(ctx context.Context, sandboxID string) (sandbox.Info, error) {
	rec, err := b.store.GetBySandboxID(ctx, sandboxID)
	if err != nil {
		if errors.Is(err, computestore.ErrNotFound) {
			return sandbox.Info{}, sandbox.ErrNotFound
		}
		return sandbox.Info{}, err
	}
	return infoFromRecord(rec), nil
}

func (b *e2eSandboxBackend) ListSandboxes(ctx context.Context) ([]sandbox.Info, error) {
	recs, err := b.store.List(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]sandbox.Info, 0, len(recs))
	for i := range recs {
		out = append(out, infoFromRecord(recs[i]))
	}
	return out, nil
}

func (b *e2eSandboxBackend) StopSandbox(ctx context.Context, sandboxID string) (sandbox.Info, error) {
	b.mu.Lock()
	inst := b.active[sandboxID]
	delete(b.active, sandboxID)
	b.mu.Unlock()

	if inst != nil {
		inst.guest.close()
		if err := inst.blkDev.Detach(ctx, true); err != nil {
			return sandbox.Info{}, err
		}
		stoppedRec, err := b.store.MarkStopped(ctx, inst.info.SandboxInstanceUID)
		if err != nil {
			return sandbox.Info{}, err
		}
		return infoFromRecord(stoppedRec), nil
	}
	return b.GetSandbox(ctx, sandboxID)
}

func (b *e2eSandboxBackend) StopAll(ctx context.Context) error {
	b.mu.Lock()
	ids := make([]string, 0, len(b.active))
	for id := range b.active {
		ids = append(ids, id)
	}
	b.mu.Unlock()

	var errs error
	for _, id := range ids {
		if _, err := b.StopSandbox(ctx, id); err != nil {
			errs = errors.Join(errs, err)
		}
	}
	return errs
}

func (b *e2eSandboxBackend) DeleteSandbox(ctx context.Context, req sandbox.DeleteSandboxRequest) error {
	rec, err := b.store.GetBySandboxID(ctx, req.SandboxID)
	if err != nil {
		if errors.Is(err, computestore.ErrNotFound) {
			return sandbox.ErrNotFound
		}
		return err
	}
	if rec.State.IsActive() {
		if _, stopErr := b.StopSandbox(ctx, req.SandboxID); stopErr != nil {
			return stopErr
		}
	}

	if rec.RootFSDiskID != uuid.Nil && (rec.OwnsRootFSDisk || req.ForceDeleteDisks) {
		if delErr := b.node.DeleteDisk(ctx, rec.RootFSDiskID); delErr != nil && !errors.Is(delErr, disk.ErrNotFound) {
			return delErr
		}
	}
	if rec.WorkspaceDiskID != uuid.Nil && (rec.OwnsWorkspaceDisk || req.ForceDeleteDisks) {
		if delErr := b.node.DeleteDisk(ctx, rec.WorkspaceDiskID); delErr != nil && !errors.Is(delErr, disk.ErrNotFound) {
			return delErr
		}
	}
	return b.store.Release(ctx, rec.SandboxInstanceUID)
}

func (b *e2eSandboxBackend) activeGuest(sandboxID string) (*fakeGuestRuntime, error) {
	b.mu.Lock()
	inst := b.active[sandboxID]
	b.mu.Unlock()
	if inst == nil {
		return nil, sandbox.ErrNotRunning
	}
	return inst.guest, nil
}

func (b *e2eSandboxBackend) ExecStart(ctx context.Context, sandboxID string, req sandbox.ExecRequest) (guestproto.ExecStartResponse, error) {
	g, err := b.activeGuest(sandboxID)
	if err != nil {
		return guestproto.ExecStartResponse{}, err
	}
	return g.client.ExecStart(ctx, guestproto.ExecStartRequest{
		Command:    req.Command,
		Env:        req.Env,
		WorkDir:    req.WorkDir,
		Stdin:      req.Stdin,
		Background: req.Background,
	})
}

func (b *e2eSandboxBackend) ExecStream(ctx context.Context, sandboxID string, req sandbox.ExecRequest) (*sandbox.ExecSession, error) {
	g, err := b.activeGuest(sandboxID)
	if err != nil {
		return nil, err
	}
	resp, err := g.client.ExecStart(ctx, guestproto.ExecStartRequest{
		Command:    req.Command,
		Env:        req.Env,
		WorkDir:    req.WorkDir,
		Stdin:      req.Stdin,
		Background: false,
	})
	if err != nil {
		return nil, err
	}
	return &sandbox.ExecSession{
		ProcID: resp.ProcID,
		PID:    resp.PID,
		Stdout: sandbox.NewStreamReader(ctx, g.client.OpenDataStream(resp.StdoutStreamID)),
		Stderr: sandbox.NewStreamReader(ctx, g.client.OpenDataStream(resp.StderrStreamID)),
	}, nil
}

func (b *e2eSandboxBackend) ProcList(ctx context.Context, sandboxID string) (guestproto.ProcListResponse, error) {
	g, err := b.activeGuest(sandboxID)
	if err != nil {
		return guestproto.ProcListResponse{}, err
	}
	return g.client.ProcList(ctx)
}

func (b *e2eSandboxBackend) ProcKill(ctx context.Context, sandboxID string, req guestproto.ProcKillRequest) error {
	g, err := b.activeGuest(sandboxID)
	if err != nil {
		return err
	}
	return g.client.ProcKill(ctx, req)
}

func (b *e2eSandboxBackend) ProcStdin(ctx context.Context, sandboxID string, req sandbox.ProcStdinRequest) error {
	g, err := b.activeGuest(sandboxID)
	if err != nil {
		return err
	}
	return g.client.ProcStdin(ctx, guestproto.ProcStdinRequest{
		ProcID:   req.ProcID,
		Data:     req.Data,
		CloseEOF: req.CloseEOF,
	})
}

func (b *e2eSandboxBackend) ProcConnect(ctx context.Context, sandboxID, procID string) (*sandbox.ProcStreamSession, error) {
	g, err := b.activeGuest(sandboxID)
	if err != nil {
		return nil, err
	}
	_, stdoutStream, stderrStream, err := g.client.ProcConnect(ctx, guestproto.ProcConnectRequest{ProcID: procID})
	if err != nil {
		return nil, err
	}
	return &sandbox.ProcStreamSession{
		ProcID: procID,
		Stdout: sandbox.NewStreamReader(ctx, stdoutStream),
		Stderr: sandbox.NewStreamReader(ctx, stderrStream),
	}, nil
}

func (b *e2eSandboxBackend) ProcWait(ctx context.Context, sandboxID, procID string) (guestproto.ProcWaitResponse, error) {
	g, err := b.activeGuest(sandboxID)
	if err != nil {
		return guestproto.ProcWaitResponse{}, err
	}
	return g.client.ProcWait(ctx, guestproto.ProcWaitRequest{ProcID: procID})
}

func (b *e2eSandboxBackend) PTYSpawn(ctx context.Context, sandboxID string, req sandbox.PTYSpawnRequest) (guestproto.PTYSpawnResponse, error) {
	g, err := b.activeGuest(sandboxID)
	if err != nil {
		return guestproto.PTYSpawnResponse{}, err
	}
	return g.client.PTYSpawn(ctx, guestproto.PTYSpawnRequest{
		Command:         req.Command,
		Env:             req.Env,
		WorkDir:         req.WorkDir,
		Cols:            req.Cols,
		Rows:            req.Rows,
		ScrollbackBytes: req.ScrollbackBytes,
	})
}

func (b *e2eSandboxBackend) PTYAttach(ctx context.Context, sandboxID string, req guestproto.PTYAttachRequest) (*sandbox.PTYSession, error) {
	g, err := b.activeGuest(sandboxID)
	if err != nil {
		return nil, err
	}
	att, err := g.client.PTYAttach(ctx, req)
	if err != nil {
		return nil, err
	}
	return sandbox.NewPTYSession(ctx, req.PTYID, att), nil
}

func (b *e2eSandboxBackend) PTYDetach(ctx context.Context, sandboxID string, req guestproto.PTYDetachRequest) error {
	g, err := b.activeGuest(sandboxID)
	if err != nil {
		return err
	}
	return g.client.PTYDetach(ctx, req)
}

func (b *e2eSandboxBackend) PTYResize(ctx context.Context, sandboxID string, req guestproto.PTYResizeRequest) error {
	g, err := b.activeGuest(sandboxID)
	if err != nil {
		return err
	}
	return g.client.PTYResize(ctx, req)
}

func (b *e2eSandboxBackend) WatchSubscribe(_ context.Context, _ string, _ guestproto.WatchSubscribeRequest) (*sandbox.WatchSession, error) {
	return nil, errors.New("watch not used")
}

func (b *e2eSandboxBackend) WatchUnsubscribe(_ context.Context, _, _ string) error {
	return nil
}

func TestStep37_38_ComputeFullStackE2E_GivenRealH2CServerWithAuth_WhenRunningFullLifecycle_ThenAllContractsPassAndShutdownIsLIFO(t *testing.T) {
	const bearerToken = "e2e-compute-bearer-secret-token"
	tmpDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir: filepath.Join(tmpDir, "node"),
		Logger:  logger,
	})
	require.NoError(t, err)

	blkDrv := newE2EBlkDriver()
	blkMgr := blk.NewManagerWithDeps(
		node,
		func(diskID uuid.UUID, branch string, virtualSizeBytes uint64, readOnly bool, epoch uint64) blk.BlockBackend {
			return blk.NewNodeBackend(node, diskID, branch, virtualSizeBytes, readOnly, epoch)
		},
		blkDrv,
		logger,
	)

	computeStore, err := computestore.Open(computestore.Options{
		Dir:          filepath.Join(tmpDir, "compute"),
		UIDPoolStart: 100000,
		UIDPoolEnd:   100020,
	})
	require.NoError(t, err)

	backend := newE2ESandboxBackend(node, computeStore, blkMgr)
	authCfg := config.AuthConfig{TokenVal: bearerToken}

	computeSrv, err := computeapi.New(computeapi.Params{
		Backend:      backend,
		Auth:         authCfg,
		ReadMaxBytes: 128 << 10,
		Logger:       logger,
	})
	require.NoError(t, err)
	computePattern, computeHandler := computeSrv.HTTPHandler()

	resolver := storage.SandboxWorkspaceResolverFunc(func(ctx context.Context, sandboxID string) (storage.SandboxWorkspace, error) {
		info, gErr := backend.GetSandbox(ctx, sandboxID)
		if gErr != nil {
			if errors.Is(gErr, sandbox.ErrNotFound) {
				return storage.SandboxWorkspace{}, storage.ErrSandboxNotFound
			}
			return storage.SandboxWorkspace{}, gErr
		}
		return storage.SandboxWorkspace{
			DiskID: info.WorkspaceDiskID,
			Branch: info.WorkspaceBranch,
		}, nil
	})

	storageSrv, err := storage.New(storage.Params{
		Config: config.ServerConfig{
			ServerHost: "127.0.0.1",
			ServerPort: 0,
		},
		Auth:            authCfg,
		Node:            node,
		Logger:          logger,
		SandboxResolver: resolver,
		ExtraRoutes: []storage.ExtraRoute{
			{
				Pattern:        computePattern,
				Handler:        computeHandler,
				ExemptMaxBytes: true,
			},
		},
	})
	require.NoError(t, err)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	endpoint := "http://" + ln.Addr().String()

	httpSrv := storageSrv.HTTPServer()
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = httpSrv.Serve(ln)
	}()

	var shutdownOrder []string
	var shutdownOnce sync.Once
	runLIFOShutdown := func() {
		shutdownOnce.Do(func() {
			stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			require.NoError(t, httpSrv.Shutdown(stopCtx))
			<-serveDone
			shutdownOrder = append(shutdownOrder, "http")

			require.NoError(t, backend.StopAll(stopCtx))
			shutdownOrder = append(shutdownOrder, "sandbox_stop_all")

			require.NoError(t, blkMgr.DetachAll(stopCtx))
			shutdownOrder = append(shutdownOrder, "blk_detach_all")

			require.NoError(t, computeStore.Close())
			shutdownOrder = append(shutdownOrder, "compute_store")

			require.NoError(t, node.Close(stopCtx))
			shutdownOrder = append(shutdownOrder, "node_store")
		})
	}
	t.Cleanup(runLIFOShutdown)

	storageClient, err := rpc.NewClientFromConfig(rpc.ClientConfig{
		Endpoint: endpoint,
		Token:    bearerToken,
	})
	require.NoError(t, err)
	defer rpc.CloseIdleConnections(storageClient)

	wsResp, err := storageClient.CreateDisk(context.Background(), connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:     "user-attached-ws",
		MaxBytes: 16 << 20,
		Kind:     storagev1.DiskKind_DISK_KIND_WORKSPACE,
	}))
	require.NoError(t, err)
	userWSDiskID := wsResp.Msg.GetDisk().GetDiskId()
	userWSUUID := uuid.MustParse(userWSDiskID)

	require.NoError(t, node.WithDisk(context.Background(), userWSUUID, func(ds *disk.DiskStore) error {
		f, cErr := ds.Create(context.Background(), disk.DefaultBranchName, disk.RootIno, "report.txt", disk.ModeRegular|0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		_, wErr := ds.Write(context.Background(), disk.DefaultBranchName, f.Ino, 0, []byte("hello-zero-vm-world"))
		return wErr
	}))

	var stdout, stderr bytes.Buffer
	code := cli.Execute([]string{
		"--endpoint", endpoint,
		"--token", bearerToken,
		"--json",
		"sandbox", "create", "sb-e2e-1",
		"--workspace-disk", userWSDiskID,
	}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())

	var created struct {
		SandboxID         string `json:"sandbox_id"`
		State             string `json:"state"`
		RootFSDiskID      string `json:"rootfs_disk_id"`
		OwnsRootFSDisk    bool   `json:"owns_rootfs_disk"`
		WorkspaceDiskID   string `json:"workspace_disk_id"`
		OwnsWorkspaceDisk bool   `json:"owns_workspace_disk"`
	}
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &created))
	require.Equal(t, "sb-e2e-1", created.SandboxID)
	require.Equal(t, "running", created.State)
	require.True(t, created.OwnsRootFSDisk)
	require.False(t, created.OwnsWorkspaceDisk)
	require.Equal(t, userWSDiskID, created.WorkspaceDiskID)
	require.Equal(t, 1, blkDrv.activeCount())

	stdout.Reset()
	stderr.Reset()
	code = cli.Execute([]string{"--endpoint", endpoint, "--token", bearerToken, "sandbox", "get", "sb-e2e-1"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.Contains(t, stdout.String(), "sb-e2e-1")
	require.Contains(t, stdout.String(), "running")

	stdout.Reset()
	stderr.Reset()
	code = cli.Execute([]string{"--endpoint", endpoint, "--token", bearerToken, "sandbox", "ls"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.Contains(t, stdout.String(), "sb-e2e-1")

	stdout.Reset()
	stderr.Reset()
	code = cli.Execute([]string{"--endpoint", endpoint, "--token", bearerToken, "sandbox", "exec", "sb-e2e-1", "--", "sh", "-c", "exit 42"}, &stdout, &stderr)
	require.Equal(t, 42, code)
	require.Equal(t, "before-exit\n", stdout.String())
	require.Equal(t, "err-42\n", stderr.String())

	stdout.Reset()
	stderr.Reset()
	code = cli.Execute([]string{"--endpoint", endpoint, "--token", bearerToken, "sandbox", "exec", "sb-e2e-1", "--", "sigkill"}, &stdout, &stderr)
	require.Equal(t, 137, code)
	require.Empty(t, stderr.String())

	stdout.Reset()
	stderr.Reset()
	code = cli.Execute([]string{"--endpoint", endpoint, "--token", bearerToken, "--json", "sandbox", "exec", "sb-e2e-1", "--bg", "--", "bg-job"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	var bgRes struct {
		ProcID string `json:"proc_id"`
		PID    int32  `json:"pid"`
	}
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &bgRes))
	require.NotEmpty(t, bgRes.ProcID)
	require.Positive(t, bgRes.PID)

	stdout.Reset()
	stderr.Reset()
	code = cli.Execute([]string{"--endpoint", endpoint, "--token", bearerToken, "--json", "sandbox", "ps", "sb-e2e-1"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	var psRes struct {
		Processes []struct {
			ProcID     string `json:"proc_id"`
			IsPTY      bool   `json:"is_pty"`
			Background bool   `json:"background"`
		} `json:"processes"`
	}
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &psRes))
	var fgProcID string
	for _, p := range psRes.Processes {
		if !p.IsPTY && !p.Background {
			fgProcID = p.ProcID
			break
		}
	}
	require.NotEmpty(t, fgProcID)

	stdout.Reset()
	stderr.Reset()
	code = cli.Execute([]string{"--endpoint", endpoint, "--token", bearerToken, "sandbox", "logs", "sb-e2e-1", fgProcID}, &stdout, &stderr)
	require.Equal(t, 1, code)
	require.Contains(t, stderr.String(), "bowl sandbox pty sb-e2e-1 --attach "+fgProcID)
	require.Contains(t, stderr.String(), "--bg")

	stdout.Reset()
	stderr.Reset()
	code = cli.Execute([]string{"--endpoint", endpoint, "--token", bearerToken, "sandbox", "logs", "sb-e2e-1", bgRes.ProcID}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.Equal(t, "bg-log-line-1\nbg-log-line-2\n", stdout.String())
	require.Equal(t, "bg-warn\n", stderr.String())

	computeClient, err := rpc.NewComputeClientFromConfig(rpc.ClientConfig{
		Endpoint: endpoint,
		Token:    bearerToken,
	})
	require.NoError(t, err)
	defer rpc.CloseComputeIdleConnections(computeClient)

	ptyStream1 := computeClient.PTYSandbox(context.Background())
	require.NoError(t, ptyStream1.Send(&computev1.PTYSandboxRequest{
		Event: &computev1.PTYSandboxRequest_Spawn{
			Spawn: &computev1.PTYSpawnInit{
				SandboxId: "sb-e2e-1",
				Command:   []string{"/bin/sh"},
				Cols:      80,
				Rows:      24,
			},
		},
	}))
	readyResp, err := ptyStream1.Receive()
	require.NoError(t, err)
	ptyID := readyResp.GetReady().GetPtyId()
	require.NotEmpty(t, ptyID)

	stdout.Reset()
	stderr.Reset()
	code = cli.Execute([]string{"--endpoint", endpoint, "--token", bearerToken, "sandbox", "logs", "sb-e2e-1", ptyID}, &stdout, &stderr)
	require.Equal(t, 1, code)
	require.Contains(t, stderr.String(), "bowl sandbox pty sb-e2e-1 --attach "+ptyID)

	bigPayload := bytes.Repeat([]byte("A"), 160<<10)
	bigPayload[0] = 0x03
	var gotEcho bytes.Buffer
	echoDone := make(chan error, 1)
	go func() {
		for gotEcho.Len() < len(bigPayload) {
			msg, rErr := ptyStream1.Receive()
			if rErr != nil {
				echoDone <- rErr
				return
			}
			if out := msg.GetOutput(); len(out) > 0 {
				gotEcho.Write(out)
			}
		}
		echoDone <- nil
	}()
	for off := 0; off < len(bigPayload); off += 16 << 10 {
		end := min(off+(16<<10), len(bigPayload))
		require.NoError(t, ptyStream1.Send(&computev1.PTYSandboxRequest{
			Event: &computev1.PTYSandboxRequest_Stdin{Stdin: bigPayload[off:end]},
		}))
	}
	require.NoError(t, <-echoDone)
	require.Equal(t, bigPayload, gotEcho.Bytes(), "bidi PTY stream must support >128 KiB and Ctrl-C passthrough")

	takeoverCh := make(chan *computev1.PTYTakeoverNotice, 1)
	go func() {
		for {
			msg, rErr := ptyStream1.Receive()
			if rErr != nil {
				takeoverCh <- nil
				return
			}
			if notice := msg.GetTakeover(); notice != nil {
				takeoverCh <- notice
				return
			}
		}
	}()

	ptyStream2 := computeClient.PTYSandbox(context.Background())
	require.NoError(t, ptyStream2.Send(&computev1.PTYSandboxRequest{
		Event: &computev1.PTYSandboxRequest_Attach{
			Attach: &computev1.PTYAttachInit{
				SandboxId:        "sb-e2e-1",
				PtyId:            ptyID,
				ReplayScrollback: true,
			},
		},
	}))
	ready2, err := ptyStream2.Receive()
	require.NoError(t, err)
	require.Equal(t, ptyID, ready2.GetReady().GetPtyId())

	select {
	case notice := <-takeoverCh:
		require.NotNil(t, notice)
		require.Equal(t, ptyID, notice.GetPtyId())
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for PTYTakeoverNotice")
	}
	_ = ptyStream1.CloseRequest()
	_ = ptyStream1.CloseResponse()

	require.NoError(t, ptyStream2.Send(&computev1.PTYSandboxRequest{
		Event: &computev1.PTYSandboxRequest_Detach{Detach: &computev1.PTYDetach{}},
	}))
	_ = ptyStream2.CloseRequest()
	_ = ptyStream2.CloseResponse()

	stdout.Reset()
	stderr.Reset()
	code = cli.Execute([]string{"--endpoint", endpoint, "--token", bearerToken, "sandbox", "stop", "sb-e2e-1"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.Contains(t, stdout.String(), "stopped")
	require.Equal(t, 0, blkDrv.activeCount(), "stopping sandbox must detach ublk device")

	unauthVC, err := rpc.NewVolumeContentClient(rpc.ClientConfig{Endpoint: endpoint})
	require.NoError(t, err)
	defer unauthVC.CloseIdleConnections()
	t.Setenv(rpc.EnvToken, "")
	_, unauthErr := unauthVC.ReadSandboxFile(context.Background(), "sb-e2e-1", "report.txt", rpc.VolumeContentReadOptions{})
	var vcErr *rpc.VolumeContentError
	require.ErrorAs(t, unauthErr, &vcErr)
	require.Equal(t, http.StatusUnauthorized, vcErr.StatusCode)

	authVC, err := rpc.NewVolumeContentClient(rpc.ClientConfig{
		Endpoint: endpoint,
		Token:    bearerToken,
	})
	require.NoError(t, err)
	defer authVC.CloseIdleConnections()

	diskFile, err := authVC.ReadDiskFile(context.Background(), userWSDiskID, disk.DefaultBranchName, "report.txt", rpc.VolumeContentReadOptions{
		Range: "bytes=0-4",
	})
	require.NoError(t, err)
	diskSlice, err := io.ReadAll(diskFile.Body)
	require.NoError(t, err)
	require.NoError(t, diskFile.Body.Close())
	require.Equal(t, http.StatusPartialContent, diskFile.StatusCode)
	require.Equal(t, "hello", string(diskSlice))
	require.Equal(t, "nosniff", diskFile.Header.Get("X-Content-Type-Options"))
	require.Equal(t, "sandbox", diskFile.Header.Get("Content-Security-Policy"))
	require.Contains(t, diskFile.Header.Get("Content-Disposition"), "attachment")

	sbFile, err := authVC.ReadSandboxFile(context.Background(), "sb-e2e-1", "report.txt", rpc.VolumeContentReadOptions{})
	require.NoError(t, err)
	sbData, err := io.ReadAll(sbFile.Body)
	require.NoError(t, err)
	require.NoError(t, sbFile.Body.Close())
	require.Equal(t, "hello-zero-vm-world", string(sbData))
	require.Equal(t, "nosniff", sbFile.Header.Get("X-Content-Type-Options"))
	require.Equal(t, "sandbox", sbFile.Header.Get("Content-Security-Policy"))

	sbDir, _, err := authVC.ListSandboxDir(context.Background(), "sb-e2e-1", "", rpc.VolumeContentListOptions{})
	require.NoError(t, err)
	require.Len(t, sbDir.Entries, 1)
	require.Equal(t, "report.txt", sbDir.Entries[0].Name)

	stdout.Reset()
	stderr.Reset()
	code = cli.Execute([]string{"--endpoint", endpoint, "--token", bearerToken, "sandbox", "rm", "sb-e2e-1"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())

	_, err = storageClient.GetDisk(context.Background(), connect.NewRequest(&storagev1.GetDiskRequest{DiskId: userWSDiskID}))
	require.NoError(t, err, "bowl sandbox rm without --delete-disks must preserve user-attached workspace disk")

	_, err = storageClient.GetDisk(context.Background(), connect.NewRequest(&storagev1.GetDiskRequest{DiskId: created.RootFSDiskID}))
	require.Error(t, err, "bowl sandbox rm must delete sandbox-owned managed rootfs disk")
	require.Equal(t, connect.CodeNotFound, connect.CodeOf(err))

	runLIFOShutdown()
	require.Equal(t, []string{"http", "sandbox_stop_all", "blk_detach_all", "compute_store", "node_store"}, shutdownOrder)
}

func TestStep38_ComputeFullStackE2E_GivenStorageOnlyServer_WhenCallingCLISandbox_ThenShowsActionableRecoveryHint(t *testing.T) {
	const bearerToken = "storage-only-token"
	tmpDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir: filepath.Join(tmpDir, "node"),
		Logger:  logger,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close(context.Background())) })

	authCfg := config.AuthConfig{TokenVal: bearerToken}
	computeSrv, err := computeapi.New(computeapi.Params{
		Backend:      nil,
		Auth:         authCfg,
		ReadMaxBytes: 128 << 10,
		Logger:       logger,
	})
	require.NoError(t, err)
	computePattern, computeHandler := computeSrv.HTTPHandler()

	storageSrv, err := storage.New(storage.Params{
		Config: config.ServerConfig{ServerHost: "127.0.0.1", ServerPort: 0},
		Auth:   authCfg,
		Node:   node,
		Logger: logger,
		ExtraRoutes: []storage.ExtraRoute{
			{
				Pattern:        computePattern,
				Handler:        computeHandler,
				ExemptMaxBytes: true,
			},
		},
	})
	require.NoError(t, err)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	httpSrv := storageSrv.HTTPServer()
	go func() { _ = httpSrv.Serve(ln) }()
	t.Cleanup(func() { _ = httpSrv.Shutdown(context.Background()) })

	var stdout, stderr bytes.Buffer
	code := cli.Execute([]string{
		"--endpoint", "http://" + ln.Addr().String(),
		"--token", bearerToken,
		"sandbox", "ls",
	}, &stdout, &stderr)
	require.Equal(t, 1, code)
	require.Contains(t, stderr.String(), "BOWL_COMPUTE_ENABLED=true")
	require.Contains(t, stderr.String(), "--storage-only")
}
