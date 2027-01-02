package sshgw

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"golang.org/x/crypto/ssh"
)

const (
	extSandboxID     = "sandbox_id"
	extGuestUser     = "guest_user"
	handshakeTimeout = 15 * time.Second
	dialTimeout      = 10 * time.Second
)

var ErrServerClosed = errors.New("sshgw: server closed")

type Backend interface {
	AuthorizeSSHPublicKey(sandboxID string, key ssh.PublicKey) bool
	AuthorizeSSHToken(sandboxID, token string) bool
	AgentClient(sandboxID string) (*agentproto.Client, error)
}

type Options struct {
	Backend     Backend
	HostKeyPath string
	Logger      *slog.Logger
}

type Server struct {
	backend Backend
	sshCfg  *ssh.ServerConfig
	logger  *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc

	mu     sync.Mutex
	closed bool
	ln     net.Listener
	conns  map[net.Conn]struct{}
	wg     sync.WaitGroup
}

func New(opts Options) (*Server, error) {
	if opts.Backend == nil || opts.HostKeyPath == "" || opts.Logger == nil {
		return nil, errors.New("sshgw: Backend, HostKeyPath, and Logger are required")
	}
	signer, err := loadOrCreateHostSigner(opts.HostKeyPath)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		backend: opts.Backend,
		logger:  opts.Logger,
		ctx:     ctx,
		cancel:  cancel,
		conns:   make(map[net.Conn]struct{}),
	}
	cfg := &ssh.ServerConfig{
		ServerVersion: "SSH-2.0-bowl",
		PublicKeyCallback: func(conn ssh.ConnMetadata, key ssh.PublicKey) (*ssh.Permissions, error) {
			guestUser, sandboxID, err := parseUsername(conn.User())
			if err != nil || !s.backend.AuthorizeSSHPublicKey(sandboxID, key) {
				return nil, errors.New("unauthorized")
			}
			return &ssh.Permissions{
				Extensions: map[string]string{
					extSandboxID: sandboxID,
					extGuestUser: guestUser,
				},
			}, nil
		},
		PasswordCallback: func(conn ssh.ConnMetadata, password []byte) (*ssh.Permissions, error) {
			guestUser, sandboxID, err := parseUsername(conn.User())
			if err != nil || !s.backend.AuthorizeSSHToken(sandboxID, string(password)) {
				return nil, errors.New("unauthorized")
			}
			return &ssh.Permissions{
				Extensions: map[string]string{
					extSandboxID: sandboxID,
					extGuestUser: guestUser,
				},
			}, nil
		},
	}
	cfg.AddHostKey(signer)
	s.sshCfg = cfg
	return s, nil
}

func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrServerClosed
	}
	s.ln = ln
	s.mu.Unlock()

	for {
		rawConn, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed || errors.Is(err, net.ErrClosed) {
				return ErrServerClosed
			}
			return err
		}
		s.wg.Go(func() {
			s.handleConn(rawConn)
		})
	}
}

func (s *Server) Shutdown(ctx context.Context) error {
	s.cancel()

	s.mu.Lock()
	s.closed = true
	ln := s.ln
	for c := range s.conns {
		_ = c.Close()
	}
	s.mu.Unlock()

	var retErr error
	if ln != nil {
		if err := ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			retErr = err
		}
	}

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return retErr
	case <-ctx.Done():
		return errors.Join(retErr, ctx.Err())
	}
}

func (s *Server) handleConn(rawConn net.Conn) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = rawConn.Close()
		return
	}
	s.conns[rawConn] = struct{}{}
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		delete(s.conns, rawConn)
		s.mu.Unlock()
		_ = rawConn.Close()
	}()

	_ = rawConn.SetDeadline(time.Now().Add(handshakeTimeout))
	sc, chans, reqs, err := ssh.NewServerConn(rawConn, s.sshCfg)
	if err != nil {
		return
	}
	_ = rawConn.SetDeadline(time.Time{})
	defer sc.Close()

	sandboxID := sc.Permissions.Extensions[extSandboxID]
	guestUser := sc.Permissions.Extensions[extGuestUser]

	go ssh.DiscardRequests(reqs)

	var chWG sync.WaitGroup
	for newCh := range chans {
		switch newCh.ChannelType() {
		case "session":
			chWG.Go(func() {
				s.handleSession(newCh, sandboxID, guestUser)
			})
		case "direct-tcpip":
			chWG.Go(func() {
				s.handleDirectTCPIP(newCh, sandboxID)
			})
		default:
			_ = newCh.Reject(ssh.UnknownChannelType, "unsupported channel type")
		}
	}
	chWG.Wait()
}

type ptyReqPayload struct {
	Term     string
	Cols     uint32
	Rows     uint32
	WidthPx  uint32
	HeightPx uint32
	Modes    string
}

type windowChangePayload struct {
	Cols     uint32
	Rows     uint32
	WidthPx  uint32
	HeightPx uint32
}

type envPayload struct {
	Name  string
	Value string
}

type execPayload struct {
	Command string
}

type subsystemPayload struct {
	Name string
}

type exitStatusPayload struct {
	Status uint32
}

type directTCPIPPayload struct {
	DestAddr   string
	DestPort   uint32
	OriginAddr string
	OriginPort uint32
}

func (s *Server) handleSession(newCh ssh.NewChannel, sandboxID, guestUser string) {
	ch, reqs, err := newCh.Accept()
	if err != nil {
		return
	}
	defer ch.Close()

	var ptySpec *agentproto.PTYSpec
	var env map[string]string

	for req := range reqs {
		switch req.Type {
		case "env":
			var p envPayload
			if ssh.Unmarshal(req.Payload, &p) != nil || p.Name == "" {
				_ = req.Reply(false, nil)
				continue
			}
			if env == nil {
				env = make(map[string]string)
			}
			env[p.Name] = p.Value
			_ = req.Reply(true, nil)
		case "pty-req":
			var p ptyReqPayload
			if ssh.Unmarshal(req.Payload, &p) != nil {
				_ = req.Reply(false, nil)
				continue
			}
			ptySpec = &agentproto.PTYSpec{
				Term: p.Term,
				Cols: p.Cols,
				Rows: p.Rows,
			}
			_ = req.Reply(true, nil)
		case "shell":
			s.startSession(ch, req, reqs, sandboxID, agentproto.SessionRequest{
				Env:  env,
				User: guestUser,
				PTY:  ptySpec,
			})
			return
		case "exec":
			var p execPayload
			if ssh.Unmarshal(req.Payload, &p) != nil || p.Command == "" {
				_ = req.Reply(false, nil)
				return
			}
			s.startSession(ch, req, reqs, sandboxID, agentproto.SessionRequest{
				Cmd:  p.Command,
				Env:  env,
				User: guestUser,
				PTY:  ptySpec,
			})
			return
		case "subsystem":
			var p subsystemPayload
			if ssh.Unmarshal(req.Payload, &p) != nil || p.Name != "sftp" {
				_ = req.Reply(false, nil)
				return
			}
			s.startSFTP(ch, req, reqs, sandboxID, guestUser)
			return
		default:
			_ = req.Reply(false, nil)
		}
	}
}

func (s *Server) startSession(ch ssh.Channel, startReq *ssh.Request, reqs <-chan *ssh.Request, sandboxID string, spec agentproto.SessionRequest) {
	client, err := s.backend.AgentClient(sandboxID)
	if err != nil {
		_ = startReq.Reply(false, nil)
		return
	}
	ctx, cancel := context.WithTimeout(s.ctx, dialTimeout)
	stream, err := client.OpenSession(ctx, spec)
	cancel()
	if err != nil {
		s.logger.Warn("sshgw.open_session", "sandbox_id", sandboxID, "error", err)
		_ = startReq.Reply(false, nil)
		return
	}
	_ = startReq.Reply(true, nil)

	var writeMu sync.Mutex
	writeFrame := func(frameType byte, payload []byte) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return agentproto.WriteFrame(stream, frameType, payload)
	}

	var wg sync.WaitGroup
	wg.Go(func() {
		for req := range reqs {
			if req.Type == "window-change" {
				var p windowChangePayload
				ok := ssh.Unmarshal(req.Payload, &p) == nil &&
					writeFrame(agentproto.FrameResize, agentproto.EncodeResize(p.Cols, p.Rows)) == nil
				_ = req.Reply(ok, nil)
				continue
			}
			_ = req.Reply(false, nil)
		}
	})
	wg.Go(func() {
		buf := make([]byte, 32*1024)
		for {
			n, rerr := ch.Read(buf)
			if n > 0 {
				if writeFrame(agentproto.FrameStdin, buf[:n]) != nil {
					return
				}
			}
			if rerr != nil {
				if errors.Is(rerr, io.EOF) {
					_ = writeFrame(agentproto.FrameStdinEOF, nil)
				}
				return
			}
		}
	})

	var exitCode uint32
	hasExit := false
readLoop:
	for {
		frameType, payload, rerr := agentproto.ReadFrame(stream)
		if rerr != nil {
			break
		}
		switch frameType {
		case agentproto.FrameStdout:
			if _, werr := ch.Write(payload); werr != nil {
				break readLoop
			}
		case agentproto.FrameStderr:
			if _, werr := ch.Stderr().Write(payload); werr != nil {
				break readLoop
			}
		case agentproto.FrameExit:
			if code, derr := agentproto.DecodeExit(payload); derr == nil {
				exitCode = code
				hasExit = true
				break readLoop
			}
		}
	}

	_ = ch.CloseWrite()
	if hasExit {
		_, _ = ch.SendRequest("exit-status", false, ssh.Marshal(exitStatusPayload{Status: exitCode}))
	}
	_ = stream.Close()
	_ = ch.Close()
	wg.Wait()
}

func (s *Server) startSFTP(ch ssh.Channel, startReq *ssh.Request, reqs <-chan *ssh.Request, sandboxID, guestUser string) {
	client, err := s.backend.AgentClient(sandboxID)
	if err != nil {
		_ = startReq.Reply(false, nil)
		return
	}
	ctx, cancel := context.WithTimeout(s.ctx, dialTimeout)
	stream, err := client.OpenSFTP(ctx, agentproto.SFTPRequest{User: guestUser})
	cancel()
	if err != nil {
		s.logger.Warn("sshgw.open_sftp", "sandbox_id", sandboxID, "error", err)
		_ = startReq.Reply(false, nil)
		return
	}
	_ = startReq.Reply(true, nil)
	go ssh.DiscardRequests(reqs)
	proxyChannelConn(ch, stream)
	_, _ = ch.SendRequest("exit-status", false, ssh.Marshal(exitStatusPayload{Status: 0}))
}

func (s *Server) handleDirectTCPIP(newCh ssh.NewChannel, sandboxID string) {
	var p directTCPIPPayload
	if err := ssh.Unmarshal(newCh.ExtraData(), &p); err != nil {
		_ = newCh.Reject(ssh.Prohibited, "invalid direct-tcpip payload")
		return
	}
	if p.DestAddr != "127.0.0.1" && p.DestAddr != "localhost" && p.DestAddr != "::1" {
		_ = newCh.Reject(ssh.Prohibited, "only loopback forwarding to 127.0.0.1 is allowed")
		return
	}
	if p.DestPort == 0 || p.DestPort > 65535 {
		_ = newCh.Reject(ssh.Prohibited, "invalid destination port")
		return
	}

	client, err := s.backend.AgentClient(sandboxID)
	if err != nil {
		_ = newCh.Reject(ssh.ConnectionFailed, err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(s.ctx, dialTimeout)
	stream, err := client.DialLoopback(ctx, uint16(p.DestPort))
	cancel()
	if err != nil {
		_ = newCh.Reject(ssh.ConnectionFailed, err.Error())
		return
	}

	ch, reqs, err := newCh.Accept()
	if err != nil {
		_ = stream.Close()
		return
	}
	defer ch.Close()
	go ssh.DiscardRequests(reqs)
	proxyChannelConn(ch, stream)
}

func proxyChannelConn(ch ssh.Channel, stream net.Conn) {
	defer stream.Close()
	var wg sync.WaitGroup
	wg.Go(func() {
		_, _ = io.Copy(stream, ch)
		if cw, ok := stream.(interface{ CloseWrite() error }); ok {
			_ = cw.CloseWrite()
		}
	})
	wg.Go(func() {
		_, _ = io.Copy(ch, stream)
		_ = ch.CloseWrite()
	})
	wg.Wait()
}

func parseUsername(raw string) (guestUser, sandboxID string, err error) {
	if raw == "" {
		return "", "", errors.New("sshgw: empty ssh username")
	}
	if user, id, hasPlus := strings.Cut(raw, "+"); hasPlus {
		if user == "" || id == "" {
			return "", "", fmt.Errorf("sshgw: invalid ssh username %q", raw)
		}
		return user, id, nil
	}
	return "", raw, nil
}

func loadOrCreateHostSigner(path string) (ssh.Signer, error) {
	raw, err := os.ReadFile(path)
	if err == nil {
		signer, parseErr := ssh.ParsePrivateKey(raw)
		if parseErr != nil {
			return nil, fmt.Errorf("sshgw: parse host key %s: %w", path, parseErr)
		}
		return signer, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("sshgw: read host key %s: %w", path, err)
	}

	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("sshgw: mkdir host key dir: %w", err)
	}
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("sshgw: generate host key: %w", err)
	}
	block, err := ssh.MarshalPrivateKey(priv, "")
	if err != nil {
		return nil, fmt.Errorf("sshgw: marshal host key: %w", err)
	}
	pemBytes := pem.EncodeToMemory(block)

	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, pemBytes, 0o600); err != nil {
		return nil, fmt.Errorf("sshgw: write host key %s: %w", path, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return nil, fmt.Errorf("sshgw: rename host key %s: %w", path, err)
	}
	return ssh.NewSignerFromKey(priv)
}
