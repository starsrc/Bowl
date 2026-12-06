package compute

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/internal/guestproto"
	"github.com/starsrc/bowl/internal/sandbox"
)

const (
	streamReadChunkBytes   = 32 << 10
	maxWatchLineBytes      = 64 << 10
	watchUnsubscribeBudget = 2 * time.Second
	ptyTakeoverNoticeWait  = 2 * time.Second
)

type ptyKey struct {
	sandboxID string
	ptyID     string
}

type activePTYClient struct {
	sessionID  string
	takeoverCh chan *computev1.PTYTakeoverNotice
	noticedCh  chan struct{}
	noticeOnce sync.Once
	cancelIO   context.CancelFunc
}

func (c *activePTYClient) markNoticed() {
	c.noticeOnce.Do(func() {
		close(c.noticedCh)
	})
}

type ptySessionTracker struct {
	mu      sync.Mutex
	active  map[ptyKey]*activePTYClient
	keyLock map[ptyKey]*sync.Mutex
}

func newPTYSessionTracker() *ptySessionTracker {
	return &ptySessionTracker{
		active:  make(map[ptyKey]*activePTYClient),
		keyLock: make(map[ptyKey]*sync.Mutex),
	}
}

func (t *ptySessionTracker) lockKey(k ptyKey) *sync.Mutex {
	t.mu.Lock()
	m, ok := t.keyLock[k]
	if !ok {
		m = &sync.Mutex{}
		t.keyLock[k] = m
	}
	t.mu.Unlock()
	m.Lock()
	return m
}

func (t *ptySessionTracker) takeCurrent(k ptyKey) *activePTYClient {
	t.mu.Lock()
	prev := t.active[k]
	if prev != nil {
		delete(t.active, k)
	}
	t.mu.Unlock()
	return prev
}

func (t *ptySessionTracker) register(k ptyKey, entry *activePTYClient) {
	t.mu.Lock()
	t.active[k] = entry
	t.mu.Unlock()
}

func (t *ptySessionTracker) unregisterIfMatch(k ptyKey, entry *activePTYClient) {
	t.mu.Lock()
	if cur, ok := t.active[k]; ok && cur == entry {
		delete(t.active, k)
	}
	t.mu.Unlock()
}

func pumpStreamChunks(
	ctx context.Context,
	reader *sandbox.StreamReader,
	send func(chunk []byte) error,
) error {
	if reader == nil {
		return nil
	}
	buf := make([]byte, streamReadChunkBytes)
	for {
		n, err := reader.ReadContext(ctx, buf)
		if n > 0 {
			chunk := make([]byte, n)
			copy(chunk, buf[:n])
			if sendErr := send(chunk); sendErr != nil {
				return sendErr
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func (s *Server) ExecSandbox(
	ctx context.Context,
	req *connect.Request[computev1.ExecSandboxRequest],
	stream *connect.ServerStream[computev1.ExecSandboxResponse],
) error {
	backend, err := s.requireBackend()
	if err != nil {
		return err
	}
	env := req.Msg.GetEnv()
	stdin := req.Msg.GetStdin()
	if valErr := s.validateMessage(req.Msg, env, stdin); valErr != nil {
		return valErr
	}

	s.logger.Debug("exec sandbox", "request", redactedExecLog{
		sandboxID:          req.Msg.GetSandboxId(),
		commandLen:         len(req.Msg.GetCommand()),
		env:                env,
		workDir:            req.Msg.GetWorkDir(),
		stdinBytes:         len(stdin),
		background:         req.Msg.GetBackground(),
		autoCheckpoint:     req.Msg.GetAutoCheckpoint(),
		autoCheckpointMode: req.Msg.GetAutoCheckpointMode(),
	})

	execReq := sandbox.ExecRequest{
		Command:            req.Msg.GetCommand(),
		Env:                env,
		WorkDir:            req.Msg.GetWorkDir(),
		Stdin:              stdin,
		Background:         req.Msg.GetBackground(),
		AutoCheckpoint:     req.Msg.GetAutoCheckpoint(),
		AutoCheckpointMode: req.Msg.GetAutoCheckpointMode(),
	}

	if req.Msg.GetBackground() {
		var (
			procID     string
			pid        int
			snapshotID string
		)
		if sb, ok := backend.(SnapshotBackend); ok {
			started, startErr := sb.ExecStartWithResult(ctx, req.Msg.GetSandboxId(), execReq)
			if startErr != nil {
				return toConnectError(startErr, env, stdin)
			}
			procID = started.ProcID
			pid = started.PID
			snapshotID = started.SnapshotID
		} else {
			started, startErr := backend.ExecStart(ctx, req.Msg.GetSandboxId(), execReq)
			if startErr != nil {
				return toConnectError(startErr, env, stdin)
			}
			procID = started.ProcID
			pid = started.PID
		}
		return stream.Send(&computev1.ExecSandboxResponse{
			Event: &computev1.ExecSandboxResponse_Started{
				Started: &computev1.ExecStarted{
					ProcId:     procID,
					Pid:        int32(pid),
					SnapshotId: snapshotID,
				},
			},
		})
	}

	sess, err := backend.ExecStream(ctx, req.Msg.GetSandboxId(), execReq)
	if err != nil {
		return toConnectError(err, env, stdin)
	}
	defer func() { _ = sess.Close() }()

	if sendErr := stream.Send(&computev1.ExecSandboxResponse{
		Event: &computev1.ExecSandboxResponse_Started{
			Started: &computev1.ExecStarted{
				ProcId:     sess.ProcID,
				Pid:        int32(sess.PID),
				SnapshotId: sess.SnapshotID,
			},
		},
	}); sendErr != nil {
		return sendErr
	}

	var (
		sendMu   sync.Mutex
		pumpErr  error
		pumpMu   sync.Mutex
		pumpWG   sync.WaitGroup
		pumpCtx  context.Context
		pumpStop context.CancelFunc
	)
	pumpCtx, pumpStop = context.WithCancel(ctx)
	defer pumpStop()

	recordErr := func(e error) {
		if e == nil {
			return
		}
		pumpMu.Lock()
		if pumpErr == nil {
			pumpErr = e
			pumpStop()
		}
		pumpMu.Unlock()
	}

	pumpWG.Go(func() {
		recordErr(pumpStreamChunks(pumpCtx, sess.Stdout, func(chunk []byte) error {
			sendMu.Lock()
			defer sendMu.Unlock()
			return stream.Send(&computev1.ExecSandboxResponse{
				Event: &computev1.ExecSandboxResponse_Stdout{Stdout: chunk},
			})
		}))
	})
	pumpWG.Go(func() {
		recordErr(pumpStreamChunks(pumpCtx, sess.Stderr, func(chunk []byte) error {
			sendMu.Lock()
			defer sendMu.Unlock()
			return stream.Send(&computev1.ExecSandboxResponse{
				Event: &computev1.ExecSandboxResponse_Stderr{Stderr: chunk},
			})
		}))
	})
	pumpWG.Wait()

	if pumpErr != nil {
		return toConnectError(pumpErr, env, stdin)
	}

	waitResp, err := backend.ProcWait(ctx, req.Msg.GetSandboxId(), sess.ProcID)
	if err != nil {
		return toConnectError(err, env, stdin)
	}
	return stream.Send(&computev1.ExecSandboxResponse{
		Event: &computev1.ExecSandboxResponse_Exit{
			Exit: toProtoProcessExit(waitResp),
		},
	})
}

func (s *Server) ConnectSandboxProcess(
	ctx context.Context,
	req *connect.Request[computev1.ConnectSandboxProcessRequest],
	stream *connect.ServerStream[computev1.ConnectSandboxProcessResponse],
) error {
	backend, err := s.requireBackend()
	if err != nil {
		return err
	}
	if valErr := s.validateMessage(req.Msg, nil, nil); valErr != nil {
		return valErr
	}

	sandboxID := req.Msg.GetSandboxId()
	procID := req.Msg.GetProcId()

	if listResp, listErr := backend.ProcList(ctx, sandboxID); listErr == nil {
		for _, p := range listResp.Processes {
			if p.ProcID != procID {
				continue
			}
			if p.IsPTY {
				return connect.NewError(
					connect.CodeInvalidArgument,
					fmt.Errorf("process %q is a PTY session; use PTYSandbox instead", procID),
				)
			}
			if !p.Background {
				return connect.NewError(
					connect.CodeInvalidArgument,
					fmt.Errorf("process %q is not a background exec process; use PTYSandbox for PTY sessions or start with background=true", procID),
				)
			}
			break
		}
	}

	sess, err := backend.ProcConnect(ctx, sandboxID, procID)
	if err != nil {
		lower := strings.ToLower(err.Error())
		if strings.Contains(lower, "not a background") || strings.Contains(lower, "invalid argument") || strings.Contains(lower, "pty") {
			return connect.NewError(
				connect.CodeInvalidArgument,
				fmt.Errorf("process %q cannot be attached via ConnectSandboxProcess; use PTYSandbox for PTY sessions", procID),
			)
		}
		return toConnectError(err, nil, nil)
	}
	defer func() { _ = sess.Close() }()

	var (
		sendMu   sync.Mutex
		pumpErr  error
		pumpMu   sync.Mutex
		pumpWG   sync.WaitGroup
		pumpCtx  context.Context
		pumpStop context.CancelFunc
	)
	pumpCtx, pumpStop = context.WithCancel(ctx)
	defer pumpStop()

	recordErr := func(e error) {
		if e == nil {
			return
		}
		pumpMu.Lock()
		if pumpErr == nil {
			pumpErr = e
			pumpStop()
		}
		pumpMu.Unlock()
	}

	pumpWG.Go(func() {
		recordErr(pumpStreamChunks(pumpCtx, sess.Stdout, func(chunk []byte) error {
			sendMu.Lock()
			defer sendMu.Unlock()
			return stream.Send(&computev1.ConnectSandboxProcessResponse{
				Event: &computev1.ConnectSandboxProcessResponse_Stdout{Stdout: chunk},
			})
		}))
	})
	pumpWG.Go(func() {
		recordErr(pumpStreamChunks(pumpCtx, sess.Stderr, func(chunk []byte) error {
			sendMu.Lock()
			defer sendMu.Unlock()
			return stream.Send(&computev1.ConnectSandboxProcessResponse{
				Event: &computev1.ConnectSandboxProcessResponse_Stderr{Stderr: chunk},
			})
		}))
	})
	pumpWG.Wait()

	if pumpErr != nil {
		return toConnectError(pumpErr, nil, nil)
	}

	if waitResp, waitErr := backend.ProcWait(ctx, sandboxID, procID); waitErr == nil && waitResp.Exited {
		return stream.Send(&computev1.ConnectSandboxProcessResponse{
			Event: &computev1.ConnectSandboxProcessResponse_Exit{
				Exit: toProtoProcessExit(waitResp),
			},
		})
	}
	return nil
}

type ctxStreamReader struct {
	ctx context.Context
	sr  *sandbox.StreamReader
}

func (r ctxStreamReader) Read(p []byte) (int, error) {
	return r.sr.ReadContext(r.ctx, p)
}

func (s *Server) WatchSandboxFiles(
	ctx context.Context,
	req *connect.Request[computev1.WatchSandboxFilesRequest],
	stream *connect.ServerStream[computev1.WatchSandboxFilesResponse],
) error {
	backend, err := s.requireBackend()
	if err != nil {
		return err
	}
	if valErr := s.validateMessage(req.Msg, nil, nil); valErr != nil {
		return valErr
	}

	sandboxID := req.Msg.GetSandboxId()
	sess, err := backend.WatchSubscribe(ctx, sandboxID, guestproto.WatchSubscribeRequest{
		Path:     req.Msg.GetPath(),
		MaxQueue: int(req.Msg.GetMaxQueue()),
	})
	if err != nil {
		return toConnectError(err, nil, nil)
	}
	defer func() {
		_ = sess.Close()
		unsubCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), watchUnsubscribeBudget)
		defer cancel()
		_ = backend.WatchUnsubscribe(unsubCtx, sandboxID, sess.WatchID)
	}()

	if sess.Stream == nil {
		return nil
	}
	scanner := bufio.NewScanner(ctxStreamReader{ctx: ctx, sr: sess.Stream})
	scanner.Buffer(make([]byte, 4096), maxWatchLineBytes)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var ev guestproto.WatchEvent
		if unmarshalErr := json.Unmarshal([]byte(line), &ev); unmarshalErr != nil {
			continue
		}
		if sendErr := stream.Send(&computev1.WatchSandboxFilesResponse{
			WatchId:  sess.WatchID,
			Path:     ev.Path,
			Op:       ev.Op,
			Overflow: ev.Overflow,
		}); sendErr != nil {
			return sendErr
		}
	}
	if scanErr := scanner.Err(); scanErr != nil && !errors.Is(scanErr, io.EOF) {
		return toConnectError(scanErr, nil, nil)
	}
	return nil
}

func (s *Server) PTYSandbox(
	ctx context.Context,
	stream *connect.BidiStream[computev1.PTYSandboxRequest, computev1.PTYSandboxResponse],
) error {
	backend, err := s.requireBackend()
	if err != nil {
		return err
	}

	first, err := stream.Receive()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return connect.NewError(connect.CodeInvalidArgument, errors.New("PTYSandbox requires an initial spawn or attach message"))
		}
		return toConnectError(err, nil, nil)
	}

	var (
		sandboxID string
		ptyID     string
		pid       int
		sess      *sandbox.PTYSession
		env       []string
	)

	ioCtx, ioCancel := context.WithCancel(ctx)
	defer ioCancel()

	entry := &activePTYClient{
		takeoverCh: make(chan *computev1.PTYTakeoverNotice, 1),
		noticedCh:  make(chan struct{}),
		cancelIO:   ioCancel,
	}

	switch initEv := first.GetEvent().(type) {
	case *computev1.PTYSandboxRequest_Spawn:
		sp := initEv.Spawn
		env = sp.GetEnv()
		if valErr := s.validateMessage(sp, env, nil); valErr != nil {
			return valErr
		}
		sandboxID = sp.GetSandboxId()
		s.logger.Debug("pty sandbox spawn", "request", redactedPTYSpawnLog{
			sandboxID:       sandboxID,
			commandLen:      len(sp.GetCommand()),
			env:             env,
			workDir:         sp.GetWorkDir(),
			cols:            sp.GetCols(),
			rows:            sp.GetRows(),
			scrollbackBytes: sp.GetScrollbackBytes(),
		})
		spawnResp, spawnErr := backend.PTYSpawn(ctx, sandboxID, sandbox.PTYSpawnRequest{
			Command:         sp.GetCommand(),
			Env:             env,
			WorkDir:         sp.GetWorkDir(),
			Cols:            uint16(min(sp.GetCols(), 65535)),
			Rows:            uint16(min(sp.GetRows(), 65535)),
			ScrollbackBytes: int(sp.GetScrollbackBytes()),
		})
		if spawnErr != nil {
			return toConnectError(spawnErr, env, nil)
		}
		ptyID = spawnResp.PTYID
		pid = spawnResp.PID

		key := ptyKey{sandboxID: sandboxID, ptyID: ptyID}
		keyMu := s.ptyTracker.lockKey(key)
		attSess, attErr := backend.PTYAttach(ioCtx, sandboxID, guestproto.PTYAttachRequest{
			PTYID:            ptyID,
			ReplayScrollback: true,
		})
		if attErr != nil {
			keyMu.Unlock()
			return toConnectError(attErr, env, nil)
		}
		sess = attSess
		entry.sessionID = sess.SessionID
		s.ptyTracker.register(key, entry)
		keyMu.Unlock()

	case *computev1.PTYSandboxRequest_Attach:
		att := initEv.Attach
		if valErr := s.validateMessage(att, nil, nil); valErr != nil {
			return valErr
		}
		sandboxID = att.GetSandboxId()
		ptyID = att.GetPtyId()
		key := ptyKey{sandboxID: sandboxID, ptyID: ptyID}

		keyMu := s.ptyTracker.lockKey(key)
		prev := s.ptyTracker.takeCurrent(key)
		if prev != nil {
			notice := &computev1.PTYTakeoverNotice{
				PtyId:             ptyID,
				PreviousSessionId: prev.sessionID,
				Reason:            "session taken over by another client",
			}
			select {
			case prev.takeoverCh <- notice:
			default:
			}
			prev.cancelIO()

			timer := time.NewTimer(ptyTakeoverNoticeWait)
			select {
			case <-prev.noticedCh:
			case <-ctx.Done():
				timer.Stop()
				keyMu.Unlock()
				return toConnectError(ctx.Err(), nil, nil)
			case <-timer.C:
			}
			timer.Stop()
		}

		attSess, attErr := backend.PTYAttach(ioCtx, sandboxID, guestproto.PTYAttachRequest{
			PTYID:            ptyID,
			ReplayScrollback: att.GetReplayScrollback(),
		})
		if attErr != nil {
			keyMu.Unlock()
			return toConnectError(attErr, nil, nil)
		}
		sess = attSess
		entry.sessionID = sess.SessionID
		s.ptyTracker.register(key, entry)
		keyMu.Unlock()

	default:
		return connect.NewError(connect.CodeInvalidArgument, errors.New("first PTYSandbox message must be spawn or attach"))
	}

	key := ptyKey{sandboxID: sandboxID, ptyID: ptyID}
	defer func() {
		s.ptyTracker.unregisterIfMatch(key, entry)
		entry.markNoticed()
		_ = sess.Close()
	}()

	var sendMu sync.Mutex
	sendResp := func(resp *computev1.PTYSandboxResponse) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		return stream.Send(resp)
	}

	if sendErr := sendResp(&computev1.PTYSandboxResponse{
		Event: &computev1.PTYSandboxResponse_Ready{
			Ready: &computev1.PTYReady{
				PtyId:     ptyID,
				SessionId: sess.SessionID,
				Pid:       int32(pid),
			},
		},
	}); sendErr != nil {
		return sendErr
	}

	outDone := make(chan error, 1)
	outClosed := make(chan struct{})
	go func() {
		defer close(outClosed)
		outDone <- pumpStreamChunks(ioCtx, sess.Output, func(chunk []byte) error {
			return sendResp(&computev1.PTYSandboxResponse{
				Event: &computev1.PTYSandboxResponse_Output{Output: chunk},
			})
		})
	}()

	stopOutput := func() {
		ioCancel()
		_ = sess.Close()
		<-outClosed
	}
	defer stopOutput()

	inErrCh := make(chan error, 1)
	detachCh := make(chan struct{}, 1)
	go func() {
		for {
			msg, rErr := stream.Receive()
			if rErr != nil {
				if errors.Is(rErr, io.EOF) {
					return
				}
				inErrCh <- rErr
				return
			}
			switch ev := msg.GetEvent().(type) {
			case *computev1.PTYSandboxRequest_Stdin:
				if len(ev.Stdin) == 0 {
					continue
				}
				if _, wErr := sess.Write(ioCtx, ev.Stdin); wErr != nil {
					inErrCh <- toConnectError(wErr, env, ev.Stdin)
					return
				}
			case *computev1.PTYSandboxRequest_Resize:
				if valErr := s.validateMessage(ev.Resize, nil, nil); valErr != nil {
					inErrCh <- valErr
					return
				}
				if resErr := backend.PTYResize(ioCtx, sandboxID, guestproto.PTYResizeRequest{
					PTYID: ptyID,
					Cols:  uint16(ev.Resize.GetCols()),
					Rows:  uint16(ev.Resize.GetRows()),
				}); resErr != nil {
					inErrCh <- toConnectError(resErr, env, nil)
					return
				}
			case *computev1.PTYSandboxRequest_Detach:
				detCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), watchUnsubscribeBudget)
				_ = backend.PTYDetach(detCtx, sandboxID, guestproto.PTYDetachRequest{
					PTYID:     ptyID,
					SessionID: sess.SessionID,
				})
				cancel()
				select {
				case detachCh <- struct{}{}:
				default:
				}
				return
			default:
				inErrCh <- connect.NewError(connect.CodeInvalidArgument, errors.New("unexpected PTYSandbox message after session start"))
				return
			}
		}
	}()

	handleTakeover := func(notice *computev1.PTYTakeoverNotice) error {
		stopOutput()
		_ = sendResp(&computev1.PTYSandboxResponse{
			Event: &computev1.PTYSandboxResponse_Takeover{Takeover: notice},
		})
		entry.markNoticed()
		return nil
	}

	select {
	case notice := <-entry.takeoverCh:
		return handleTakeover(notice)
	case <-detachCh:
		stopOutput()
		return nil
	case outErr := <-outDone:
		select {
		case notice := <-entry.takeoverCh:
			return handleTakeover(notice)
		default:
		}
		if outErr == nil {
			if waitResp, waitErr := backend.ProcWait(ctx, sandboxID, ptyID); waitErr == nil && waitResp.Exited {
				_ = sendResp(&computev1.PTYSandboxResponse{
					Event: &computev1.PTYSandboxResponse_Exit{
						Exit: toProtoProcessExit(waitResp),
					},
				})
			}
			return nil
		}
		if ctx.Err() != nil {
			return toConnectError(ctx.Err(), env, nil)
		}
		return toConnectError(outErr, env, nil)
	case inErr := <-inErrCh:
		select {
		case notice := <-entry.takeoverCh:
			return handleTakeover(notice)
		default:
		}
		stopOutput()
		return inErr
	case <-ctx.Done():
		stopOutput()
		return toConnectError(ctx.Err(), env, nil)
	}
}
