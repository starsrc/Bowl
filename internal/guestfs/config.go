package guestfs

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/fsmodel"
	"github.com/starsrc/bowl/internal/vfs"
	"github.com/starsrc/bowl/internal/wschan"
)

const (
	envWschanEndpoint = "BOWL_WSCHAN_ENDPOINT"
	envWschanToken    = "BOWL_WSCHAN_TOKEN"

	defaultDialTimeout      = 5 * time.Second
	defaultDialRetry        = 5
	DefaultReconnectTimeout = wschan.DefaultReconnectTimeout
)

type ReconnectRequest struct {
	Cause          error
	DiskID         uuid.UUID
	Branch         string
	MountID        uuid.UUID
	WriterEpoch    uint64
	PinnedOpenInos []uint64
}

type ReconnectFunc func(ctx context.Context, req ReconnectRequest) (wschan.ReconnectParams, error)

type RebindRequest struct {
	Endpoint           string
	DiskID             uuid.UUID
	Branch             string
	ReadOnly           bool
	Token              string
	SandboxInstanceUID uuid.UUID
	WriterEpoch        uint64
}

type RebindResult struct {
	MountID     uuid.UUID
	Branch      string
	WriterEpoch uint64
}

type SessionController interface {
	Quiesce(ctx context.Context) error
	Resume(ctx context.Context) error
	InvalidateCache()
	Rebind(ctx context.Context, req RebindRequest) (RebindResult, error)
	OpenInodes() []uint64
}

type optionalBoolFlag struct {
	set bool
	val bool
}

func (f *optionalBoolFlag) String() string {
	if !f.set {
		return ""
	}
	return strconv.FormatBool(f.val)
}

func (f *optionalBoolFlag) Set(s string) error {
	v, err := strconv.ParseBool(strings.TrimSpace(s))
	if err != nil {
		return err
	}
	f.set = true
	f.val = v
	return nil
}

func (f *optionalBoolFlag) IsBoolFlag() bool {
	return true
}

func (f *optionalBoolFlag) Ptr() *bool {
	if !f.set {
		return nil
	}
	v := f.val
	return &v
}

type Config struct {
	Endpoint         string
	DiskID           uuid.UUID
	Branch           string
	MountPoint       string
	ReadOnly         bool
	Token            string
	TLSCA            string
	TLSCert          string
	TLSKey           string
	TLSServerName    string
	DirectIO         bool
	AllowOther       bool
	Writeback        *bool
	Force            bool
	StatsFile        bool
	Debug            bool
	ReadyFD          int
	OnReady          func()
	OnSessionReady   func(SessionController)
	DialTimeout      time.Duration
	DialRetry        int
	ReconnectTimeout time.Duration
	ReconnectFunc    ReconnectFunc
	CacheInvalidator vfs.CacheInvalidator
}

func ParseConfig(args []string, getenv func(string) string, stderr io.Writer) (Config, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	if stderr == nil {
		stderr = io.Discard
	}

	var (
		endpointFlag     string
		diskFlag         string
		branchFlag       string
		mountFlag        string
		modeFlag         string
		tokenFlag        string
		tlsCA            string
		tlsCert          string
		tlsKey           string
		tlsServerName    string
		directIO         bool
		allowOther       bool
		writebackFlag    optionalBoolFlag
		force            bool
		statsFile        bool
		debug            bool
		readyFD          int
		dialTimeout      time.Duration
		dialRetry        int
		reconnectTimeout time.Duration
	)

	fs := flag.NewFlagSet("bowl-guest mount-fs", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&endpointFlag, "endpoint", "", "Host wschan endpoint (vsock://, unix://, tls://, tcp://), defaults to $"+envWschanEndpoint)
	fs.StringVar(&diskFlag, "disk", "", "Target disk UUID (defaults to the disk bound in the capability token)")
	fs.StringVar(&branchFlag, "branch", fsmodel.DefaultBranchName, "Target branch name")
	fs.StringVar(&mountFlag, "mountpoint", "", "Guest mountpoint directory (or pass as positional argument)")
	fs.StringVar(&modeFlag, "mode", "rw", "Mount mode: rw or ro")
	fs.StringVar(&tokenFlag, "token", "", "Scoped capability token, defaults to $"+envWschanToken)
	fs.StringVar(&tlsCA, "tls-ca", "", "PEM CA certificate path for verifying tls:// server")
	fs.StringVar(&tlsCert, "tls-cert", "", "Client TLS certificate path for mTLS")
	fs.StringVar(&tlsKey, "tls-key", "", "Client TLS private key path for mTLS")
	fs.StringVar(&tlsServerName, "tls-server-name", "", "Expected TLS server name (SNI)")
	fs.BoolVar(&directIO, "direct-io", false, "Bypass kernel page cache with FOPEN_DIRECT_IO")
	fs.BoolVar(&allowOther, "allow-other", false, "Allow other users to access the guest FUSE mount")
	fs.Var(&writebackFlag, "writeback", "Override kernel writeback cache (default: on for vsock/unix, off for tcp/tls)")
	fs.BoolVar(&force, "force", false, "Request RW writer preemption (requires allow_force grant)")
	fs.BoolVar(&statsFile, "stats-file", true, "Expose virtual .stats file at mount root")
	fs.BoolVar(&debug, "debug", false, "Enable verbose go-fuse debug logging")
	fs.IntVar(&readyFD, "ready-fd", -1, "File descriptor to write READY\\n and close after WaitMount succeeds")
	fs.DurationVar(&dialTimeout, "dial-timeout", defaultDialTimeout, "Per-attempt timeout when connecting to host wschan")
	fs.IntVar(&dialRetry, "dial-retry", defaultDialRetry, "Maximum startup dial retry attempts with backoff")
	fs.DurationVar(&reconnectTimeout, "reconnect-timeout", 0, "Bounded hot-reconnect grace window (0 disables hot-reconnect)")

	if err := fs.Parse(args); err != nil {
		return Config{}, err
	}

	endpoint := strings.TrimSpace(endpointFlag)
	if endpoint == "" {
		endpoint = strings.TrimSpace(getenv(envWschanEndpoint))
	}
	if endpoint == "" {
		return Config{}, fmt.Errorf("--endpoint or $%s is required", envWschanEndpoint)
	}
	if _, err := wschan.ParseAddr(endpoint); err != nil {
		return Config{}, fmt.Errorf("invalid --endpoint %q: %w", endpoint, err)
	}

	pos := fs.Args()
	mountPoint := strings.TrimSpace(mountFlag)
	switch {
	case mountPoint == "" && len(pos) == 1:
		mountPoint = strings.TrimSpace(pos[0])
	case mountPoint != "" && len(pos) == 0:
	case mountPoint == "" && len(pos) == 0:
		return Config{}, errors.New("mountpoint is required (pass --mountpoint or a positional argument)")
	default:
		return Config{}, errors.New("specify mountpoint via --mountpoint or a single positional argument, not both")
	}
	if mountPoint == "" {
		return Config{}, errors.New("mountpoint must not be empty")
	}
	absMP, err := filepath.Abs(mountPoint)
	if err != nil {
		return Config{}, fmt.Errorf("resolve mountpoint %q: %w", mountPoint, err)
	}
	mountPoint = filepath.Clean(absMP)

	var diskID uuid.UUID
	if rawDisk := strings.TrimSpace(diskFlag); rawDisk != "" {
		parsed, parseErr := uuid.Parse(rawDisk)
		if parseErr != nil || parsed == uuid.Nil {
			return Config{}, fmt.Errorf("invalid --disk %q: must be a non-nil UUID", rawDisk)
		}
		diskID = parsed
	}

	branch := strings.TrimSpace(branchFlag)
	if branch == "" {
		branch = fsmodel.DefaultBranchName
	}

	var readOnly bool
	switch strings.ToLower(strings.TrimSpace(modeFlag)) {
	case "rw":
		readOnly = false
	case "ro":
		readOnly = true
	default:
		return Config{}, fmt.Errorf("invalid --mode %q: must be rw or ro", modeFlag)
	}

	token := strings.TrimSpace(tokenFlag)
	if token == "" {
		token = strings.TrimSpace(getenv(envWschanToken))
	}

	tlsCA = strings.TrimSpace(tlsCA)
	tlsCert = strings.TrimSpace(tlsCert)
	tlsKey = strings.TrimSpace(tlsKey)
	tlsServerName = strings.TrimSpace(tlsServerName)
	if (tlsCert != "") != (tlsKey != "") {
		return Config{}, errors.New("--tls-cert and --tls-key must be specified together")
	}
	if dialTimeout <= 0 {
		return Config{}, fmt.Errorf("invalid --dial-timeout %s: must be > 0", dialTimeout)
	}
	if dialRetry < 0 {
		return Config{}, fmt.Errorf("invalid --dial-retry %d: must be >= 0", dialRetry)
	}
	if reconnectTimeout < 0 {
		return Config{}, fmt.Errorf("invalid --reconnect-timeout %s: must be >= 0", reconnectTimeout)
	}

	return Config{
		Endpoint:         endpoint,
		DiskID:           diskID,
		Branch:           branch,
		MountPoint:       mountPoint,
		ReadOnly:         readOnly,
		Token:            token,
		TLSCA:            tlsCA,
		TLSCert:          tlsCert,
		TLSKey:           tlsKey,
		TLSServerName:    tlsServerName,
		DirectIO:         directIO,
		AllowOther:       allowOther,
		Writeback:        writebackFlag.Ptr(),
		Force:            force,
		StatsFile:        statsFile,
		Debug:            debug,
		ReadyFD:          readyFD,
		DialTimeout:      dialTimeout,
		DialRetry:        dialRetry,
		ReconnectTimeout: reconnectTimeout,
	}, nil
}

func buildTLSConfig(cfg Config, ep wschan.Endpoint) (*tls.Config, error) {
	if ep.Kind != wschan.TransportTLS {
		return nil, nil
	}
	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
	}
	if cfg.TLSServerName != "" {
		tlsCfg.ServerName = cfg.TLSServerName
	}
	if cfg.TLSCA != "" {
		pemBytes, err := os.ReadFile(cfg.TLSCA)
		if err != nil {
			return nil, fmt.Errorf("read --tls-ca %q: %w", cfg.TLSCA, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("parse --tls-ca %q: no valid PEM certificates found", cfg.TLSCA)
		}
		tlsCfg.RootCAs = pool
	}
	if cfg.TLSCert != "" && cfg.TLSKey != "" {
		cert, err := tls.LoadX509KeyPair(cfg.TLSCert, cfg.TLSKey)
		if err != nil {
			return nil, fmt.Errorf("load client TLS keypair: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	return tlsCfg, nil
}

func buildGuestFSConfig(cfg Config, ep wschan.Endpoint, mountID uuid.UUID, branch string, epoch uint64, onFence func(error)) vfs.FSConfig {
	return buildGuestFSConfigWithSession(cfg, ep, mountID, branch, epoch, nil, onFence)
}

func buildGuestFSConfigWithSession(cfg Config, ep wschan.Endpoint, mountID uuid.UUID, branch string, epoch uint64, sessionState *vfs.SessionStateOwner, onFence func(error)) vfs.FSConfig {
	if branch == "" {
		branch = cfg.Branch
	}
	if branch == "" {
		branch = fsmodel.DefaultBranchName
	}
	var disableWritebackOverride *bool
	if cfg.Writeback != nil {
		v := !*cfg.Writeback
		disableWritebackOverride = &v
	}
	base := vfs.FSConfig{
		DiskID:           cfg.DiskID,
		Branch:           branch,
		MountID:          mountID,
		Epoch:            epoch,
		ReadOnly:         cfg.ReadOnly,
		DirectIO:         cfg.DirectIO,
		AllowOther:       cfg.AllowOther,
		EnableStatsFile:  cfg.StatsFile,
		Debug:            cfg.Debug,
		NoSUIDNoDev:      true,
		OnFence:          onFence,
		SessionState:     sessionState,
		CacheInvalidator: cfg.CacheInvalidator,
	}
	return wschan.ResolveFSConfig(base, ep.Kind, disableWritebackOverride)
}
