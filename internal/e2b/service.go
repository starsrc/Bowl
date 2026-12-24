package e2b

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/starsrc/bowl/internal/config"
)

type ServiceOptions struct {
	Config        config.E2BConfig
	SandboxDomain string
	Backend       SandboxBackend
	Store         RecordStore
	Logger        *slog.Logger
	Now           func() time.Time
}

type Service struct {
	cfg           config.E2BConfig
	sandboxDomain string
	backend       SandboxBackend
	store         RecordStore
	logger        *slog.Logger
	now           func() time.Time
	startedAt     time.Time
}

func NewService(opts ServiceOptions) (*Service, error) {
	if opts.Backend == nil {
		return nil, fmt.Errorf("%w: backend must not be nil", ErrInvalidInput)
	}
	if opts.Store == nil {
		return nil, fmt.Errorf("%w: store must not be nil", ErrInvalidInput)
	}
	cfg := opts.Config
	if strings.TrimSpace(cfg.DefaultTemplate) == "" {
		cfg.DefaultTemplate = config.DefaultE2BDefaultTemplate
	}
	if cfg.DefaultTimeoutSec == 0 {
		cfg.DefaultTimeoutSec = config.DefaultE2BDefaultTimeoutSec
	}
	if cfg.MaxTimeoutSec == 0 {
		cfg.MaxTimeoutSec = config.DefaultE2BMaxTimeoutSec
	}
	if strings.TrimSpace(cfg.EnvdVersion) == "" {
		cfg.EnvdVersion = config.DefaultE2BEnvdVersion
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	if cfg.DefaultTimeoutSec <= 0 {
		return nil, fmt.Errorf("%w: default_timeout_sec must be > 0", ErrInvalidInput)
	}
	if cfg.MaxTimeoutSec < cfg.DefaultTimeoutSec {
		return nil, fmt.Errorf("%w: max_timeout_sec must be >= default_timeout_sec", ErrInvalidInput)
	}
	if !config.IsValidEnvdVersion(cfg.EnvdVersion) {
		return nil, fmt.Errorf("%w: invalid envd_version %q", ErrInvalidInput, cfg.EnvdVersion)
	}

	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	copiedTemplates := cloneStringMap(cfg.Templates)
	cfg.Templates = copiedTemplates

	return &Service{
		cfg:           cfg,
		sandboxDomain: strings.TrimSpace(opts.SandboxDomain),
		backend:       opts.Backend,
		store:         opts.Store,
		logger:        logger,
		now:           nowFn,
		startedAt:     nowFn().UTC(),
	}, nil
}

func (s *Service) Config() config.E2BConfig {
	return s.cfg
}

func (s *Service) ResolveTemplate(requested string) (templateID string, alias string, imageRef string, err error) {
	name := strings.TrimSpace(requested)
	if name == "" {
		name = s.cfg.DefaultTemplate
	}
	if name == "" {
		return "", "", "", fmt.Errorf("%w: templateID is required", ErrInvalidInput)
	}
	if mapped, ok := s.cfg.Templates[name]; ok && strings.TrimSpace(mapped) != "" {
		return name, name, strings.TrimSpace(mapped), nil
	}
	return name, "", name, nil
}

func (s *Service) resolveTimeout(requested *int, allowZero bool) (int, error) {
	if requested == nil {
		return s.cfg.DefaultTimeoutSec, nil
	}
	val := *requested
	if val < 0 {
		return 0, fmt.Errorf("%w: timeout must be >= 0", ErrInvalidInput)
	}
	if val == 0 {
		if allowZero {
			return 0, nil
		}
		return s.cfg.DefaultTimeoutSec, nil
	}
	if val > s.cfg.MaxTimeoutSec {
		val = s.cfg.MaxTimeoutSec
	}
	return val, nil
}

func (s *Service) Create(ctx context.Context, req CreateSandboxRequest) (SandboxConnectResponse, error) {
	templateID, alias, imageRef, err := s.ResolveTemplate(req.TemplateID)
	if err != nil {
		return SandboxConnectResponse{}, err
	}
	timeoutSec, err := s.resolveTimeout(req.Timeout, false)
	if err != nil {
		return SandboxConnectResponse{}, err
	}
	if req.CPUCount < 0 {
		return SandboxConnectResponse{}, fmt.Errorf("%w: cpuCount must be >= 0", ErrInvalidInput)
	}
	if req.MemoryMB < 0 {
		return SandboxConnectResponse{}, fmt.Errorf("%w: memoryMB must be >= 0", ErrInvalidInput)
	}

	allowInternetAccess := true
	if req.AllowInternetAccess != nil {
		allowInternetAccess = *req.AllowInternetAccess
	}
	allowPublicTraffic := true
	if req.Network != nil && req.Network.AllowPublicTraffic != nil {
		allowPublicTraffic = *req.Network.AllowPublicTraffic
	}

	envdAccessToken, err := generateTokenHex(32)
	if err != nil {
		return SandboxConnectResponse{}, fmt.Errorf("e2b: generate envd access token: %w", err)
	}
	var trafficAccessToken string
	if !allowPublicTraffic {
		trafficAccessToken, err = generateTokenHex(32)
		if err != nil {
			return SandboxConnectResponse{}, fmt.Errorf("e2b: generate traffic access token: %w", err)
		}
	}

	out, err := s.backend.CreateSandbox(ctx, CreateSandboxInput{
		ImageRef:            imageRef,
		VCPUCount:           req.CPUCount,
		MemSizeMiB:          req.MemoryMB,
		Env:                 formatEnvSlice(req.EnvVars),
		AllowInternetAccess: allowInternetAccess,
		AllowAllPorts:       true,
		EnvdAccessToken:     envdAccessToken,
		TrafficAccessToken:  trafficAccessToken,
		AllowPublicTraffic:  allowPublicTraffic,
	})
	if err != nil {
		return SandboxConnectResponse{}, err
	}

	startedAt := out.StartedAt.UTC()
	if startedAt.IsZero() {
		startedAt = s.now().UTC()
	}
	expiresAt := startedAt.Add(time.Duration(timeoutSec) * time.Second)

	rec := SandboxRecord{
		SandboxID:          out.SandboxID,
		TemplateID:         templateID,
		Alias:              alias,
		Metadata:           cloneStringMap(req.Metadata),
		EnvdAccessToken:    envdAccessToken,
		TrafficAccessToken: trafficAccessToken,
		AllowPublicTraffic: allowPublicTraffic,
		VCPUCount:          out.VCPUCount,
		MemSizeMiB:         out.MemSizeMiB,
		EphemeralVolumeID:  out.VolumeID,
		CreatedAt:          startedAt,
		ExpiresAt:          expiresAt,
		Running:            true,
	}

	if err := s.store.Upsert(ctx, rec); err != nil {
		_ = s.backend.DestroySandbox(ctx, out.SandboxID)
		if out.VolumeID != "" {
			_ = s.backend.DeleteVolume(ctx, out.VolumeID)
		}
		return SandboxConnectResponse{}, err
	}

	return s.toConnectResponse(rec), nil
}

func (s *Service) Get(ctx context.Context, sandboxID string) (SandboxDetail, error) {
	if strings.TrimSpace(sandboxID) == "" {
		return SandboxDetail{}, fmt.Errorf("%w: sandboxID is required", ErrInvalidInput)
	}
	rec, err := s.store.Get(ctx, sandboxID)
	if err != nil {
		return SandboxDetail{}, err
	}
	running, err := s.backend.IsRunning(ctx, sandboxID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return SandboxDetail{}, ErrNotFound
		}
		return SandboxDetail{}, err
	}
	if !running {
		return SandboxDetail{}, ErrNotFound
	}
	return SandboxDetail{
		ListedSandbox:   s.toListedSandbox(rec),
		EnvdAccessToken: rec.EnvdAccessToken,
		Domain:          s.sandboxDomain,
	}, nil
}

func (s *Service) List(ctx context.Context, filter ListFilter) (ListResult, error) {
	order := strings.ToLower(strings.TrimSpace(filter.Order))
	if order == "" {
		order = "desc"
	}
	if order != "asc" && order != "desc" {
		return ListResult{}, fmt.Errorf("%w: order must be asc or desc", ErrInvalidInput)
	}
	if filter.Limit < 0 {
		return ListResult{}, fmt.Errorf("%w: limit must be > 0", ErrInvalidInput)
	}

	var (
		hasCursor       bool
		cursorCreatedNs int64
		cursorID        string
	)
	if filter.NextToken != "" {
		var err error
		cursorCreatedNs, cursorID, err = decodeNextToken(filter.NextToken)
		if err != nil {
			return ListResult{}, fmt.Errorf("%w: invalid nextToken", ErrInvalidInput)
		}
		hasCursor = true
	}

	recs, err := s.store.List(ctx)
	if err != nil {
		return ListResult{}, err
	}

	includeRunning := stateMatchesRunning(filter.States)
	runningRecords := make([]SandboxRecord, 0, len(recs))
	for _, rec := range recs {
		running, err := s.backend.IsRunning(ctx, rec.SandboxID)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				continue
			}
			return ListResult{}, err
		}
		if !running {
			continue
		}
		runningRecords = append(runningRecords, rec)
	}

	totalRunning := len(runningRecords)
	if !includeRunning {
		return ListResult{
			Sandboxes:    []ListedSandbox{},
			TotalRunning: totalRunning,
		}, nil
	}

	matched := make([]SandboxRecord, 0, len(runningRecords))
	for _, rec := range runningRecords {
		if filter.Template != "" && rec.TemplateID != filter.Template && rec.Alias != filter.Template {
			continue
		}
		if filter.StartedAfter != nil && !rec.CreatedAt.After(*filter.StartedAfter) {
			continue
		}
		if !metadataMatches(rec.Metadata, filter.Metadata) {
			continue
		}
		matched = append(matched, rec)
	}

	sort.Slice(matched, func(i, j int) bool {
		if !matched[i].CreatedAt.Equal(matched[j].CreatedAt) {
			if order == "asc" {
				return matched[i].CreatedAt.Before(matched[j].CreatedAt)
			}
			return matched[i].CreatedAt.After(matched[j].CreatedAt)
		}
		return matched[i].SandboxID < matched[j].SandboxID
	})

	if hasCursor {
		filtered := matched[:0]
		for _, rec := range matched {
			if isAfterCursor(rec, cursorCreatedNs, cursorID, order) {
				filtered = append(filtered, rec)
			}
		}
		matched = filtered
	}

	var nextToken string
	if filter.Limit > 0 && len(matched) > filter.Limit {
		matched = matched[:filter.Limit]
		last := matched[len(matched)-1]
		nextToken = encodeNextToken(last.CreatedAt.UnixNano(), last.SandboxID)
	}

	items := make([]ListedSandbox, 0, len(matched))
	for _, rec := range matched {
		items = append(items, s.toListedSandbox(rec))
	}

	return ListResult{
		Sandboxes:    items,
		TotalRunning: totalRunning,
		NextToken:    nextToken,
	}, nil
}

func (s *Service) Delete(ctx context.Context, sandboxID string) error {
	if strings.TrimSpace(sandboxID) == "" {
		return fmt.Errorf("%w: sandboxID is required", ErrInvalidInput)
	}
	rec, err := s.store.Get(ctx, sandboxID)
	if err != nil {
		return err
	}
	if err := s.backend.DestroySandbox(ctx, sandboxID); err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	if rec.EphemeralVolumeID != "" {
		if err := s.backend.DeleteVolume(ctx, rec.EphemeralVolumeID); err != nil && !errors.Is(err, ErrNotFound) {
			s.logger.Warn("failed to delete ephemeral volume", "sandbox_id", sandboxID, "volume_id", rec.EphemeralVolumeID, "err", err)
		}
	}
	_, err = s.store.Delete(ctx, sandboxID)
	return err
}

func (s *Service) SetTimeout(ctx context.Context, sandboxID string, timeoutSec int) error {
	if strings.TrimSpace(sandboxID) == "" {
		return fmt.Errorf("%w: sandboxID is required", ErrInvalidInput)
	}
	resolved, err := s.resolveTimeout(&timeoutSec, true)
	if err != nil {
		return err
	}
	if _, err := s.store.Get(ctx, sandboxID); err != nil {
		return err
	}
	running, err := s.backend.IsRunning(ctx, sandboxID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return ErrNotFound
		}
		return err
	}
	if !running {
		return ErrNotFound
	}
	newExpiry := s.now().UTC().Add(time.Duration(resolved) * time.Second)
	updated, err := s.store.UpdateExpiry(ctx, sandboxID, newExpiry)
	if err != nil {
		return err
	}
	if !updated {
		return ErrNotFound
	}
	return nil
}

func (s *Service) Connect(ctx context.Context, sandboxID string, timeout *int) (SandboxConnectResponse, error) {
	if strings.TrimSpace(sandboxID) == "" {
		return SandboxConnectResponse{}, fmt.Errorf("%w: sandboxID is required", ErrInvalidInput)
	}
	resolved, err := s.resolveTimeout(timeout, false)
	if err != nil {
		return SandboxConnectResponse{}, err
	}
	rec, err := s.store.Get(ctx, sandboxID)
	if err != nil {
		return SandboxConnectResponse{}, err
	}
	running, err := s.backend.IsRunning(ctx, sandboxID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return SandboxConnectResponse{}, ErrNotFound
		}
		return SandboxConnectResponse{}, err
	}
	if !running {
		return SandboxConnectResponse{}, ErrNotFound
	}
	newExpiry := s.now().UTC().Add(time.Duration(resolved) * time.Second)
	updated, err := s.store.UpdateExpiry(ctx, sandboxID, newExpiry)
	if err != nil {
		return SandboxConnectResponse{}, err
	}
	if !updated {
		return SandboxConnectResponse{}, ErrNotFound
	}
	rec.ExpiresAt = newExpiry
	return s.toConnectResponse(rec), nil
}

func (s *Service) ListTemplates() []TemplateInfo {
	if len(s.cfg.Templates) == 0 {
		return []TemplateInfo{}
	}
	aliases := make([]string, 0, len(s.cfg.Templates))
	for alias := range s.cfg.Templates {
		aliases = append(aliases, alias)
	}
	sort.Strings(aliases)

	ts := s.startedAt.Format(time.RFC3339)
	out := make([]TemplateInfo, 0, len(aliases))
	for _, alias := range aliases {
		imageRef := s.cfg.Templates[alias]
		out = append(out, TemplateInfo{
			TemplateID:  alias,
			BuildID:     DefaultClientID,
			CPUCount:    2,
			MemoryMB:    512,
			DiskSizeMB:  0,
			Public:      true,
			Aliases:     []string{alias},
			Names:       []string{alias},
			CreatedAt:   ts,
			UpdatedAt:   ts,
			SpawnCount:  0,
			BuildCount:  1,
			EnvdVersion: s.cfg.EnvdVersion,
			BuildStatus: "uploaded",
			IsDefault:   alias == s.cfg.DefaultTemplate,
			Description: imageRef,
		})
	}
	return out
}

func (s *Service) ReapExpired(ctx context.Context) int {
	expired, err := s.store.ListExpired(ctx, s.now().UTC())
	if err != nil {
		s.logger.Warn("failed to list expired e2b sandboxes", "err", err)
		return 0
	}
	reaped := 0
	for _, rec := range expired {
		if err := s.backend.DestroySandbox(ctx, rec.SandboxID); err != nil && !errors.Is(err, ErrNotFound) {
			s.logger.Warn("failed to destroy expired sandbox", "sandbox_id", rec.SandboxID, "err", err)
			continue
		}
		if rec.EphemeralVolumeID != "" {
			if err := s.backend.DeleteVolume(ctx, rec.EphemeralVolumeID); err != nil && !errors.Is(err, ErrNotFound) {
				s.logger.Warn("failed to delete expired ephemeral volume", "sandbox_id", rec.SandboxID, "volume_id", rec.EphemeralVolumeID, "err", err)
			}
		}
		if _, err := s.store.Delete(ctx, rec.SandboxID); err != nil {
			s.logger.Warn("failed to delete expired sandbox record", "sandbox_id", rec.SandboxID, "err", err)
			continue
		}
		reaped++
	}
	return reaped
}

func (s *Service) toConnectResponse(rec SandboxRecord) SandboxConnectResponse {
	return SandboxConnectResponse{
		TemplateID:         rec.TemplateID,
		SandboxID:          rec.SandboxID,
		ClientID:           DefaultClientID,
		EnvdVersion:        s.cfg.EnvdVersion,
		Alias:              rec.Alias,
		EnvdAccessToken:    rec.EnvdAccessToken,
		TrafficAccessToken: rec.TrafficAccessToken,
		Domain:             s.sandboxDomain,
		CPUCount:           rec.VCPUCount,
		MemoryMB:           rec.MemSizeMiB,
	}
}

func (s *Service) toListedSandbox(rec SandboxRecord) ListedSandbox {
	return ListedSandbox{
		TemplateID:             rec.TemplateID,
		SandboxID:              rec.SandboxID,
		ClientID:               DefaultClientID,
		StartedAt:              rec.CreatedAt.UTC().Format(time.RFC3339),
		EndAt:                  rec.ExpiresAt.UTC().Format(time.RFC3339),
		CPUCount:               rec.VCPUCount,
		MemoryMB:               rec.MemSizeMiB,
		DiskSizeMB:             rec.DiskSizeMiB,
		State:                  "running",
		EnvdVersion:            s.cfg.EnvdVersion,
		PausedRetentionSeconds: nil,
		ExpiresAt:              nil,
		Alias:                  rec.Alias,
		Metadata:               cloneStringMap(rec.Metadata),
	}
}

func generateTokenHex(numBytes int) (string, error) {
	buf := make([]byte, numBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func formatEnvSlice(env map[string]string) []string {
	if len(env) == 0 {
		return nil
	}
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+env[k])
	}
	return out
}

func stateMatchesRunning(states []string) bool {
	if len(states) == 0 {
		return true
	}
	for _, st := range states {
		if strings.EqualFold(strings.TrimSpace(st), "running") {
			return true
		}
	}
	return false
}

func metadataMatches(actual map[string]string, required map[string]string) bool {
	if len(required) == 0 {
		return true
	}
	for k, want := range required {
		got, ok := actual[k]
		if !ok || got != want {
			return false
		}
	}
	return true
}

func encodeNextToken(createdAtNs int64, sandboxID string) string {
	raw := strconv.FormatInt(createdAtNs, 10) + ":" + sandboxID
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func decodeNextToken(token string) (int64, string, error) {
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return 0, "", err
	}
	parts := strings.SplitN(string(raw), ":", 2)
	if len(parts) != 2 || parts[1] == "" {
		return 0, "", errors.New("malformed cursor")
	}
	ns, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return 0, "", err
	}
	return ns, parts[1], nil
}

func isAfterCursor(rec SandboxRecord, cursorNs int64, cursorID string, order string) bool {
	recNs := rec.CreatedAt.UnixNano()
	if recNs == cursorNs {
		return rec.SandboxID > cursorID
	}
	if order == "asc" {
		return recNs > cursorNs
	}
	return recNs < cursorNs
}
