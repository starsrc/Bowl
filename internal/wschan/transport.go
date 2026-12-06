package wschan

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/starsrc/bowl/internal/vfs"
)

type TransportKind string

const (
	TransportUnix  TransportKind = "unix"
	TransportVsock TransportKind = "vsock"
	TransportTCP   TransportKind = "tcp"
	TransportTLS   TransportKind = "tls"
)

type Endpoint struct {
	Kind TransportKind
	Raw  string
	Path string
	Host string
	Port uint32
	CID  uint32
}

type ListenConfig struct {
	Addr             string
	AllowInsecureTCP bool
	TLSConfig        *tls.Config
	SocketMode       fs.FileMode
	SocketUID        *int
	SocketGID        *int
	SocketChown      func(path string, uid, gid int) error
	PeerPolicy       *PeerPolicy
}

type DialConfig struct {
	TLSConfig *tls.Config
}

func ParseAddr(raw string) (Endpoint, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.ContainsRune(trimmed, '\x00') {
		return Endpoint{}, fmt.Errorf("%w: empty or malformed address", ErrInvalidAddr)
	}
	scheme, rest, ok := strings.Cut(trimmed, "://")
	if !ok || rest == "" {
		return Endpoint{}, fmt.Errorf("%w: %q missing scheme", ErrInvalidAddr, raw)
	}
	switch TransportKind(strings.ToLower(scheme)) {
	case TransportUnix:
		if !filepath.IsAbs(rest) {
			return Endpoint{}, fmt.Errorf("%w: unix path %q must be absolute", ErrInvalidAddr, rest)
		}
		return Endpoint{
			Kind: TransportUnix,
			Raw:  trimmed,
			Path: filepath.Clean(rest),
		}, nil
	case TransportVsock:
		cidStr, portStr, sepOK := strings.Cut(rest, ":")
		if !sepOK || cidStr == "" || portStr == "" {
			return Endpoint{}, fmt.Errorf("%w: vsock address %q must be cid:port", ErrInvalidAddr, raw)
		}
		cid, err := parseVsockCID(cidStr)
		if err != nil {
			return Endpoint{}, err
		}
		port64, err := strconv.ParseUint(portStr, 10, 32)
		if err != nil || port64 == 0 {
			return Endpoint{}, fmt.Errorf("%w: invalid vsock port %q", ErrInvalidAddr, portStr)
		}
		return Endpoint{
			Kind: TransportVsock,
			Raw:  trimmed,
			CID:  cid,
			Port: uint32(port64),
		}, nil
	case TransportTCP, TransportTLS:
		host, portStr, err := net.SplitHostPort(rest)
		if err != nil || portStr == "" {
			return Endpoint{}, fmt.Errorf("%w: %q must be host:port", ErrInvalidAddr, raw)
		}
		port64, err := strconv.ParseUint(portStr, 10, 16)
		if err != nil {
			return Endpoint{}, fmt.Errorf("%w: invalid port %q", ErrInvalidAddr, portStr)
		}
		return Endpoint{
			Kind: TransportKind(strings.ToLower(scheme)),
			Raw:  trimmed,
			Host: host,
			Port: uint32(port64),
		}, nil
	default:
		return Endpoint{}, fmt.Errorf("%w: unsupported scheme %q", ErrInvalidAddr, scheme)
	}
}

func parseVsockCID(raw string) (uint32, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "any":
		return vsockCIDAny, nil
	case "local":
		return vsockCIDLocal, nil
	case "host":
		return vsockCIDHost, nil
	default:
		v, err := strconv.ParseUint(raw, 10, 32)
		if err != nil {
			return 0, fmt.Errorf("%w: invalid vsock cid %q", ErrInvalidAddr, raw)
		}
		return uint32(v), nil
	}
}

func IsLoopbackHost(host string) bool {
	trimmed := strings.TrimSpace(host)
	if trimmed == "" {
		return false
	}
	if strings.EqualFold(trimmed, "localhost") {
		return true
	}
	addr, err := netip.ParseAddr(trimmed)
	if err != nil {
		return false
	}
	return addr.IsLoopback()
}

func DefaultDisableWriteback(kind TransportKind) bool {
	switch kind {
	case TransportUnix, TransportVsock:
		return false
	default:
		return true
	}
}

func ResolveFSConfig(base vfs.FSConfig, kind TransportKind, disableWritebackOverride *bool) vfs.FSConfig {
	out := base
	if disableWritebackOverride != nil {
		out.DisableWriteback = *disableWritebackOverride
	} else {
		out.DisableWriteback = DefaultDisableWriteback(kind)
	}
	return out
}

func Listen(cfg ListenConfig) (net.Listener, Endpoint, error) {
	ep, err := ParseAddr(cfg.Addr)
	if err != nil {
		return nil, Endpoint{}, err
	}
	var ln net.Listener
	switch ep.Kind {
	case TransportUnix:
		var listenErr error
		ln, listenErr = listenUnix(ep.Path, cfg.SocketMode, cfg.SocketUID, cfg.SocketGID, cfg.SocketChown)
		if listenErr != nil {
			return nil, Endpoint{}, listenErr
		}
	case TransportVsock:
		var listenErr error
		ln, listenErr = listenVsock(ep.CID, ep.Port)
		if listenErr != nil {
			return nil, Endpoint{}, listenErr
		}
	case TransportTCP:
		if !IsLoopbackHost(ep.Host) && !cfg.AllowInsecureTCP {
			return nil, Endpoint{}, fmt.Errorf("%w: %s", ErrInsecureTCPDenied, ep.Raw)
		}
		var listenErr error
		ln, listenErr = net.Listen("tcp", net.JoinHostPort(ep.Host, strconv.FormatUint(uint64(ep.Port), 10)))
		if listenErr != nil {
			return nil, Endpoint{}, listenErr
		}
	case TransportTLS:
		if cfg.TLSConfig == nil || (len(cfg.TLSConfig.Certificates) == 0 && cfg.TLSConfig.GetCertificate == nil) {
			return nil, Endpoint{}, ErrTLSRequired
		}
		tlsCfg := cfg.TLSConfig.Clone()
		if tlsCfg.MinVersion == 0 {
			tlsCfg.MinVersion = tls.VersionTLS13
		}
		tcpLn, listenErr := net.Listen("tcp", net.JoinHostPort(ep.Host, strconv.FormatUint(uint64(ep.Port), 10)))
		if listenErr != nil {
			return nil, Endpoint{}, listenErr
		}
		ln = tls.NewListener(tcpLn, tlsCfg)
	default:
		return nil, Endpoint{}, ErrInvalidAddr
	}
	if cfg.PeerPolicy != nil {
		ln = newPeerCheckedListener(ln, *cfg.PeerPolicy)
	}
	return ln, ep, nil
}

func listenUnix(sockPath string, mode fs.FileMode, uid, gid *int, chownFn func(string, int, int) error) (net.Listener, error) {
	if mode == 0 {
		mode = 0o600
	}
	if err := os.MkdirAll(filepath.Dir(sockPath), 0o700); err != nil {
		return nil, err
	}
	if fi, err := os.Lstat(sockPath); err == nil {
		if fi.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("%w: %q exists and is not a socket", ErrInvalidAddr, sockPath)
		}
		if rmErr := os.Remove(sockPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return nil, rmErr
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		return nil, err
	}
	if uid != nil || gid != nil {
		targetUID := -1
		targetGID := -1
		if uid != nil {
			targetUID = *uid
		}
		if gid != nil {
			targetGID = *gid
		}
		if chownFn == nil {
			chownFn = os.Chown
		}
		if chownErr := chownFn(sockPath, targetUID, targetGID); chownErr != nil {
			_ = ln.Close()
			return nil, chownErr
		}
	}
	if err := os.Chmod(sockPath, mode); err != nil {
		_ = ln.Close()
		return nil, err
	}
	return ln, nil
}

func DialConn(ctx context.Context, addr string, cfg DialConfig) (net.Conn, Endpoint, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	ep, err := ParseAddr(addr)
	if err != nil {
		return nil, Endpoint{}, err
	}
	var d net.Dialer
	switch ep.Kind {
	case TransportUnix:
		conn, dialErr := d.DialContext(ctx, "unix", ep.Path)
		if dialErr != nil {
			return nil, Endpoint{}, dialErr
		}
		return conn, ep, nil
	case TransportVsock:
		conn, dialErr := dialVsock(ctx, ep.CID, ep.Port)
		if dialErr != nil {
			return nil, Endpoint{}, dialErr
		}
		return conn, ep, nil
	case TransportTCP:
		conn, dialErr := d.DialContext(ctx, "tcp", net.JoinHostPort(ep.Host, strconv.FormatUint(uint64(ep.Port), 10)))
		if dialErr != nil {
			return nil, Endpoint{}, dialErr
		}
		return conn, ep, nil
	case TransportTLS:
		tlsCfg := cfg.TLSConfig
		if tlsCfg == nil {
			tlsCfg = &tls.Config{MinVersion: tls.VersionTLS13}
		} else {
			tlsCfg = tlsCfg.Clone()
			if tlsCfg.MinVersion == 0 {
				tlsCfg.MinVersion = tls.VersionTLS13
			}
		}
		td := tls.Dialer{
			NetDialer: &d,
			Config:    tlsCfg,
		}
		conn, dialErr := td.DialContext(ctx, "tcp", net.JoinHostPort(ep.Host, strconv.FormatUint(uint64(ep.Port), 10)))
		if dialErr != nil {
			return nil, Endpoint{}, dialErr
		}
		return conn, ep, nil
	default:
		return nil, Endpoint{}, ErrInvalidAddr
	}
}
