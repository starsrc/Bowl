package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/envd"
	"github.com/starsrc/bowl/internal/version"
)

const (
	agentVersion            = "bowl-agent/1"
	defaultCACertPath       = "/run/bowl-egress-ca.pem"
	IngressPort             = agentproto.IngressPort
	EnvdPort                = agentproto.EnvdPort
	vmaddrCIDHost    uint32 = 2
	maxExecOutput           = ((agentproto.MaxFrameSize - (64 << 10)) * 3 / 4) / 2
	maxIngressLine          = 64
	ingressHandshakeTimeout = 5 * time.Second
	ingressDialTimeout      = 3 * time.Second
	envdShutdownTimeout     = 5 * time.Second
)

func isAllowedVsockCID(cid uint32) bool {
	return cid == vmaddrCIDHost
}

type limitedBuffer struct {
	buf       bytes.Buffer
	limit     int
	truncated bool
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	origLen := len(p)
	if b.limit <= 0 {
		return origLen, nil
	}
	rem := b.limit - b.buf.Len()
	if rem <= 0 {
		b.truncated = true
		return origLen, nil
	}
	if len(p) > rem {
		p = p[:rem]
		b.truncated = true
	}
	_, _ = b.buf.Write(p)
	return origLen, nil
}

func (b *limitedBuffer) Bytes() []byte {
	return b.buf.Bytes()
}

type agentHandler struct {
	freeze         func(string) error
	thaw           func(string) error
	caCertPath     string
	controlPort    uint32
	ingressPort    uint32
	envdPort       uint32
	maxOutputBytes int
	envdSrv        *envd.Server

	mu            sync.RWMutex
	allowedPorts  map[uint16]struct{}
	allowAllPorts bool
	baseEnv       []string
}

func newAgentHandler() *agentHandler {
	return &agentHandler{
		freeze:         freezeFS,
		thaw:           thawFS,
		caCertPath:     defaultCACertPath,
		controlPort:    agentproto.DefaultPort,
		ingressPort:    agentproto.IngressPort,
		envdPort:       agentproto.EnvdPort,
		maxOutputBytes: maxExecOutput,
		envdSrv:        envd.NewServer(envd.Options{}),
	}
}

func (h *agentHandler) effectiveControlPort() uint32 {
	if h.controlPort == 0 {
		return agentproto.DefaultPort
	}
	return h.controlPort
}

func (h *agentHandler) isReservedPort(port uint16) bool {
	p := uint32(port)
	if port == 0 || p == agentproto.DefaultPort || p == agentproto.IngressPort || p == agentproto.EnvdPort {
		return true
	}
	if p == h.effectiveControlPort() {
		return true
	}
	if h.ingressPort > 0 && p == h.ingressPort {
		return true
	}
	if h.envdPort > 0 && p == h.envdPort {
		return true
	}
	return false
}

func (h *agentHandler) effectiveCACertPath() string {
	if h.caCertPath == "" {
		return defaultCACertPath
	}
	return h.caCertPath
}

func (h *agentHandler) effectiveMaxOutputBytes() int {
	if h.maxOutputBytes <= 0 {
		return maxExecOutput
	}
	return h.maxOutputBytes
}

func (h *agentHandler) Health(ctx context.Context, req agentproto.HealthRequest) (agentproto.HealthResponse, error) {
	return agentproto.HealthResponse{
		Ready:   true,
		Version: agentVersion,
		PID:     os.Getpid(),
	}, nil
}

func (h *agentHandler) Bootstrap(ctx context.Context, req agentproto.BootstrapRequest) (agentproto.BootstrapResponse, error) {
	portSet := make(map[uint16]struct{}, len(req.ExposedPorts))
	normalized := make([]uint16, 0, len(req.ExposedPorts))
	for _, p := range req.ExposedPorts {
		if h.isReservedPort(p) {
			return agentproto.BootstrapResponse{}, fmt.Errorf("%w: port %d is not allowed to be exposed", agentproto.ErrInvalidRequest, p)
		}
		if _, dup := portSet[p]; !dup {
			portSet[p] = struct{}{}
			normalized = append(normalized, p)
		}
	}
	slices.Sort(normalized)

	var writtenCAPath string
	if len(req.CACertPEM) > 0 {
		caPath := h.effectiveCACertPath()
		if err := writeFileAtomic(caPath, req.CACertPEM, 0o644); err != nil {
			return agentproto.BootstrapResponse{}, fmt.Errorf("write ca cert: %w", err)
		}
		writtenCAPath = caPath
	}

	envCopy := slices.Clone(req.Env)

	h.mu.Lock()
	h.allowedPorts = portSet
	h.allowAllPorts = req.AllowAllPorts
	h.baseEnv = envCopy
	envdSrv := h.envdSrv
	h.mu.Unlock()

	if envdSrv != nil {
		envdSrv.SetBaseEnv(envCopy)
	}

	return agentproto.BootstrapResponse{
		CACertPath:   writtenCAPath,
		ExposedPorts: normalized,
	}, nil
}

func (h *agentHandler) isPortExposed(port uint16) bool {
	if h.isReservedPort(port) {
		return false
	}
	h.mu.RLock()
	allowAll := h.allowAllPorts
	_, ok := h.allowedPorts[port]
	h.mu.RUnlock()
	if allowAll {
		return true
	}
	return ok
}

func mergeEnv(layers ...[]string) []string {
	out := make([]string, 0)
	idxByKey := make(map[string]int)
	for _, layer := range layers {
		for _, entry := range layer {
			k, _, ok := strings.Cut(entry, "=")
			if !ok {
				out = append(out, entry)
				continue
			}
			if idx, exists := idxByKey[k]; exists {
				out[idx] = entry
			} else {
				idxByKey[k] = len(out)
				out = append(out, entry)
			}
		}
	}
	return out
}

func writeFileAtomic(path string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".bowl-ca-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(mode); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func (h *agentHandler) Exec(ctx context.Context, req agentproto.ExecRequest) (agentproto.ExecResponse, error) {
	if req.Command == "" {
		return agentproto.ExecResponse{}, fmt.Errorf("%w: empty command", agentproto.ErrInvalidRequest)
	}

	execCtx := ctx
	var cancel context.CancelFunc
	if req.TimeoutMs > 0 {
		execCtx, cancel = context.WithTimeout(ctx, time.Duration(req.TimeoutMs)*time.Millisecond)
		defer cancel()
	}

	cmd := exec.CommandContext(execCtx, req.Command, req.Args...)
	configureExecCmd(cmd)
	if req.WorkDir != "" {
		cmd.Dir = req.WorkDir
	}
	h.mu.RLock()
	baseEnv := slices.Clone(h.baseEnv)
	h.mu.RUnlock()
	if len(baseEnv) > 0 || len(req.Env) > 0 {
		cmd.Env = mergeEnv(os.Environ(), baseEnv, req.Env)
	}
	if len(req.Stdin) > 0 {
		cmd.Stdin = bytes.NewReader(req.Stdin)
	}

	limit := h.effectiveMaxOutputBytes()
	stdout := &limitedBuffer{limit: limit}
	stderr := &limitedBuffer{limit: limit}
	cmd.Stdout = stdout
	cmd.Stderr = stderr

	err := cmd.Run()
	resp := agentproto.ExecResponse{
		Stdout: stdout.Bytes(),
		Stderr: stderr.Bytes(),
	}
	if err == nil {
		return resp, nil
	}

	timedOut := req.TimeoutMs > 0 && errors.Is(execCtx.Err(), context.DeadlineExceeded)
	if timedOut {
		resp.TimedOut = true
		resp.ExitCode = -1
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			resp.ExitCode = exitErr.ExitCode()
		}
		return resp, nil
	}

	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		resp.ExitCode = exitErr.ExitCode()
		return resp, nil
	}
	return agentproto.ExecResponse{}, err
}

func (h *agentHandler) Freeze(ctx context.Context, req agentproto.FreezeRequest) (agentproto.FreezeResponse, error) {
	mountPath := req.MountPath
	if mountPath == "" {
		mountPath = "/"
	}
	if err := h.freeze(mountPath); err != nil {
		return agentproto.FreezeResponse{}, err
	}
	return agentproto.FreezeResponse{
		Frozen:    true,
		MountPath: mountPath,
	}, nil
}

func (h *agentHandler) Thaw(ctx context.Context, req agentproto.ThawRequest) (agentproto.ThawResponse, error) {
	mountPath := req.MountPath
	if mountPath == "" {
		mountPath = "/"
	}
	if err := h.thaw(mountPath); err != nil {
		return agentproto.ThawResponse{}, err
	}
	return agentproto.ThawResponse{
		Thawed:    true,
		MountPath: mountPath,
	}, nil
}

type closeWriter interface {
	CloseWrite() error
}

func readLineBounded(r io.Reader, limit int) (string, error) {
	var (
		b   [1]byte
		out []byte
	)
	for len(out) < limit {
		n, err := r.Read(b[:])
		if n > 0 {
			out = append(out, b[0])
			if b[0] == '\n' {
				return string(out), nil
			}
		}
		if err != nil {
			return string(out), err
		}
	}
	return string(out), errors.New("line too long")
}

func parseIngressOpenLine(line string) (uint16, bool) {
	if !strings.HasSuffix(line, "\n") {
		return 0, false
	}
	trimmed := strings.TrimRight(line, "\r\n")
	if !strings.HasPrefix(trimmed, "OPEN ") {
		return 0, false
	}
	portStr := strings.TrimPrefix(trimmed, "OPEN ")
	if portStr == "" || strings.ContainsAny(portStr, " \t") {
		return 0, false
	}
	n, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil || n == 0 {
		return 0, false
	}
	return uint16(n), true
}

func dialLocalhostPort(ctx context.Context, port uint16) (net.Conn, error) {
	d := net.Dialer{Timeout: ingressDialTimeout}
	return d.DialContext(ctx, "tcp4", fmt.Sprintf("127.0.0.1:%d", port))
}

func handleIngressConn(ctx context.Context, conn net.Conn, allowPort func(uint16) bool, dialTarget func(context.Context, uint16) (net.Conn, error)) {
	defer conn.Close()

	_ = conn.SetDeadline(time.Now().Add(ingressHandshakeTimeout))
	line, err := readLineBounded(conn, maxIngressLine)
	if err != nil {
		_, _ = conn.Write([]byte("ERR denied\n"))
		return
	}
	port, ok := parseIngressOpenLine(line)
	if !ok || allowPort == nil || !allowPort(port) {
		_, _ = conn.Write([]byte("ERR denied\n"))
		return
	}

	dialCtx, cancel := context.WithTimeout(ctx, ingressDialTimeout)
	target, err := dialTarget(dialCtx, port)
	cancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "bowl-agent: ingress dial port=%d failed: %v\n", port, err)
		_, _ = conn.Write([]byte("ERR unavailable\n"))
		return
	}
	defer target.Close()

	if _, err := conn.Write([]byte("OK\n")); err != nil {
		return
	}
	_ = conn.SetDeadline(time.Time{})

	stopWatch := make(chan struct{})
	defer close(stopWatch)
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
			_ = target.Close()
		case <-stopWatch:
		}
	}()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = io.Copy(target, conn)
		if cw, ok := target.(closeWriter); ok {
			_ = cw.CloseWrite()
		}
	}()
	go func() {
		defer wg.Done()
		_, _ = io.Copy(conn, target)
		if cw, ok := conn.(closeWriter); ok {
			_ = cw.CloseWrite()
		}
	}()
	wg.Wait()
}

func serveIngress(ctx context.Context, ln net.Listener, allowPort func(uint16) bool, dialTarget func(context.Context, uint16) (net.Conn, error)) error {
	if dialTarget == nil {
		dialTarget = dialLocalhostPort
	}
	defer ln.Close()

	stopWatch := make(chan struct{})
	defer close(stopWatch)
	go func() {
		select {
		case <-ctx.Done():
			_ = ln.Close()
		case <-stopWatch:
		}
	}()

	var wg sync.WaitGroup
	for {
		conn, err := ln.Accept()
		if err != nil {
			wg.Wait()
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		wg.Add(1)
		go func(c net.Conn) {
			defer wg.Done()
			handleIngressConn(ctx, c, allowPort, dialTarget)
		}(conn)
	}
}

func listenAgent(port uint32, listenUnix string) (net.Listener, error) {
	if listenUnix != "" {
		_ = os.Remove(listenUnix)
		return net.Listen("unix", listenUnix)
	}
	return listenVsock(port)
}

type runConfig struct {
	controlPort       uint32
	listenUnix        string
	ingressPort       uint32
	ingressListenUnix string
	envdPort          uint32
	envdListenUnix    string
}

func runWithConfig(ctx context.Context, cfg runConfig, handler agentproto.Handler) error {
	ln, err := listenAgent(cfg.controlPort, cfg.listenUnix)
	if err != nil {
		return err
	}
	if cfg.listenUnix != "" {
		defer os.Remove(cfg.listenUnix)
	}

	var (
		ingressLn     net.Listener
		ingressActive bool
	)
	if cfg.ingressListenUnix != "" {
		ingressLn, err = listenAgent(cfg.ingressPort, cfg.ingressListenUnix)
		if err != nil {
			_ = ln.Close()
			return err
		}
		defer os.Remove(cfg.ingressListenUnix)
		ingressActive = true
	} else if cfg.listenUnix == "" && cfg.ingressPort > 0 {
		ingressLn, err = listenVsock(cfg.ingressPort)
		if err != nil {
			_ = ln.Close()
			return err
		}
		ingressActive = true
	}

	var (
		envdLn     net.Listener
		envdActive bool
	)
	if cfg.envdListenUnix != "" {
		envdLn, err = listenAgent(cfg.envdPort, cfg.envdListenUnix)
		if err != nil {
			if ingressLn != nil {
				_ = ingressLn.Close()
			}
			_ = ln.Close()
			return err
		}
		defer os.Remove(cfg.envdListenUnix)
		envdActive = true
	} else if cfg.listenUnix == "" && cfg.envdPort > 0 {
		envdLn, err = listenVsock(cfg.envdPort)
		if err != nil {
			if ingressLn != nil {
				_ = ingressLn.Close()
			}
			_ = ln.Close()
			return err
		}
		envdActive = true
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		allowPort func(uint16) bool
		envdSrv   *envd.Server
	)
	if ah, ok := handler.(*agentHandler); ok {
		allowPort = ah.isPortExposed
		envdSrv = ah.envdSrv
	}

	errCh := make(chan error, 3)
	var wg sync.WaitGroup

	if ingressActive {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if ierr := serveIngress(runCtx, ingressLn, allowPort, dialLocalhostPort); ierr != nil {
				errCh <- ierr
				cancel()
			}
		}()
	}

	if envdActive {
		if envdSrv == nil {
			envdSrv = envd.NewServer(envd.Options{})
		}
		envdHTTP := &http.Server{
			Handler:           envdSrv,
			ReadHeaderTimeout: 10 * time.Second,
			BaseContext: func(net.Listener) context.Context {
				return runCtx
			},
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			stopWatch := make(chan struct{})
			defer close(stopWatch)
			go func() {
				select {
				case <-runCtx.Done():
					_ = envdSrv.Close()
					shutCtx, shutCancel := context.WithTimeout(context.Background(), envdShutdownTimeout)
					_ = envdHTTP.Shutdown(shutCtx)
					shutCancel()
				case <-stopWatch:
				}
			}()
			if eerr := envdHTTP.Serve(envdLn); eerr != nil && !errors.Is(eerr, http.ErrServerClosed) && runCtx.Err() == nil {
				errCh <- eerr
				cancel()
			}
		}()
	}

	srv := agentproto.NewServer(handler)
	err = srv.Serve(runCtx, ln)
	cancel()
	wg.Wait()

	if err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	select {
	case ierr := <-errCh:
		return ierr
	default:
		return nil
	}
}

func run(ctx context.Context, port uint32, listenUnix string, handler agentproto.Handler) error {
	return runWithConfig(ctx, runConfig{
		controlPort: port,
		listenUnix:  listenUnix,
	}, handler)
}

func main() {
	var (
		port              uint
		listenUnix        string
		ingressPort       uint
		ingressListenUnix string
		envdPort          uint
		envdListenUnix    string
		caCertPath        string
		showVersion       bool
	)
	flag.BoolVar(&showVersion, "version", false, "print version and exit")
	flag.UintVar(&port, "port", uint(agentproto.DefaultPort), "vsock listen port")
	flag.StringVar(&listenUnix, "listen-unix", "", "optional unix domain socket path for local testing")
	flag.UintVar(&ingressPort, "ingress-port", uint(IngressPort), "vsock ingress bridge listen port")
	flag.StringVar(&ingressListenUnix, "ingress-listen-unix", "", "optional unix domain socket path for ingress bridge testing")
	flag.UintVar(&envdPort, "envd-port", uint(EnvdPort), "vsock envd listen port")
	flag.StringVar(&envdListenUnix, "envd-listen-unix", "", "optional unix domain socket path for envd testing")
	flag.StringVar(&caCertPath, "ca-cert-path", defaultCACertPath, "path where egress CA PEM is written by Bootstrap")
	flag.Parse()

	if showVersion {
		fmt.Println(version.String("bowl-agent"))
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	handler := newAgentHandler()
	handler.controlPort = uint32(port)
	handler.ingressPort = uint32(ingressPort)
	handler.envdPort = uint32(envdPort)
	handler.caCertPath = caCertPath

	cfg := runConfig{
		controlPort:       uint32(port),
		listenUnix:        listenUnix,
		ingressPort:       uint32(ingressPort),
		ingressListenUnix: ingressListenUnix,
		envdPort:          uint32(envdPort),
		envdListenUnix:    envdListenUnix,
	}
	if err := runWithConfig(ctx, cfg, handler); err != nil {
		fmt.Fprintf(os.Stderr, "bowl-agent: %v\n", err)
		os.Exit(1)
	}
}
