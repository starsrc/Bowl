package control

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/obs"
	"github.com/starsrc/bowl/internal/oci"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/version"
	"github.com/starsrc/bowl/internal/volume"
)

const healthPingTimeout = 3 * time.Second

type ImageStore interface {
	Pull(ctx context.Context, ref string, opts oci.PullOptions) (oci.Image, error)
	Resolve(ctx context.Context, ref string, platform oci.Platform) (oci.Image, error)
	ListImages(ctx context.Context) ([]oci.Image, error)
	Tag(ctx context.Context, digest string, ref string, platform oci.Platform) (oci.Tag, error)
	ListTags(ctx context.Context) ([]oci.Tag, error)
	Remove(ctx context.Context, refOrDigest string, opts oci.RemoveOptions) (oci.RemoveResult, error)
	Prune(ctx context.Context) (oci.PruneResult, error)
}

type VolumeStore interface {
	CreateVolume(ctx context.Context, opts volume.CreateOptions) (volume.Volume, volume.Commit, error)
	GetVolume(ctx context.Context, id volume.VolumeID) (volume.Volume, error)
	ListVolumes(ctx context.Context) ([]volume.Volume, error)
	UpdateQuota(ctx context.Context, id volume.VolumeID, quota volume.Quota) (volume.Volume, error)
	DeleteVolume(ctx context.Context, id volume.VolumeID) error

	ResolveRef(ctx context.Context, volID volume.VolumeID, ref string) (volume.Commit, error)
	GetCommit(ctx context.Context, volID volume.VolumeID, commitID volume.CommitID) (volume.Commit, error)
	Log(ctx context.Context, volID volume.VolumeID, ref string, opts volume.LogOptions) ([]volume.Commit, error)

	CreateBranch(ctx context.Context, volID volume.VolumeID, name, fromRef string) (volume.Branch, error)
	GetBranch(ctx context.Context, volID volume.VolumeID, name string) (volume.Branch, error)
	ListBranches(ctx context.Context, volID volume.VolumeID) ([]volume.Branch, error)
	ResetBranch(ctx context.Context, volID volume.VolumeID, name, targetRef string, opts volume.ResetBranchOptions) (volume.Branch, error)
	DeleteBranch(ctx context.Context, volID volume.VolumeID, name string) error
	CommitBranch(ctx context.Context, volID volume.VolumeID, branch string, opts volume.CommitOptions) (volume.Commit, error)

	ListMounts(ctx context.Context, volID volume.VolumeID) ([]volume.Mount, error)
	GetActiveBranchRWMount(ctx context.Context, volID volume.VolumeID, branch string) (volume.Mount, bool, error)

	Diff(ctx context.Context, volID volume.VolumeID, baseRef, targetRef, subpath string) ([]layer.DiffEntry, error)
	Merge(ctx context.Context, volID volume.VolumeID, targetBranch, sourceRef string, opts volume.MergeOptions) (volume.MergeResult, error)
	MergeSubpath(ctx context.Context, volID volume.VolumeID, targetBranch, sourceRef, subpath string, opts volume.MergeOptions) (volume.MergeResult, error)

	StatPath(ctx context.Context, volID volume.VolumeID, ref, path string) (layer.Attr, error)
	ReadDir(ctx context.Context, volID volume.VolumeID, ref, path string) ([]layer.DirEntry, error)
	ReadFile(ctx context.Context, volID volume.VolumeID, ref, path string) ([]byte, error)
	WriteFile(ctx context.Context, volID volume.VolumeID, branch, path string, data []byte, opts volume.WritePathOptions) (volume.Branch, error)
	DeletePath(ctx context.Context, volID volume.VolumeID, branch, path string) (volume.Branch, error)

	Stats() volume.Stats
}

type EgressManager interface {
	CreatePolicy(ctx context.Context, opts egress.CreatePolicyOptions) (egress.Policy, error)
	GetPolicy(ctx context.Context, id egress.PolicyID) (egress.Policy, error)
	ListPolicies(ctx context.Context) ([]egress.Policy, error)
	UpdatePolicy(ctx context.Context, id egress.PolicyID, opts egress.UpdatePolicyOptions) (egress.Policy, error)
	DeletePolicy(ctx context.Context, id egress.PolicyID) error
	BindSecret(ctx context.Context, policyID egress.PolicyID, secretID egress.SecretID) error
	UnbindSecret(ctx context.Context, policyID egress.PolicyID, secretID egress.SecretID) error

	CreateSecret(ctx context.Context, opts egress.CreateSecretOptions) (egress.Secret, error)
	GetSecret(ctx context.Context, id egress.SecretID) (egress.Secret, error)
	ListSecrets(ctx context.Context) ([]egress.Secret, error)
	UpdateSecret(ctx context.Context, id egress.SecretID, opts egress.UpdateSecretOptions) (egress.Secret, error)
	DeleteSecret(ctx context.Context, id egress.SecretID) error

	ListAuditEvents(ctx context.Context, filter egress.AuditFilter) ([]egress.AuditEvent, error)
}

type Options struct {
	DB            *pgxpool.Pool
	Images        ImageStore
	Volumes       VolumeStore
	Sandboxes     *sandbox.Manager
	Egress        EgressManager
	SandboxDomain string
	IngressScheme string
	DriverName    string
	Version       string
	Logger        *slog.Logger
}

type Service struct {
	db            *pgxpool.Pool
	images        ImageStore
	volumes       VolumeStore
	sandboxes     *sandbox.Manager
	egress        EgressManager
	sandboxDomain string
	ingressScheme string
	driverName    string
	version       string
	logger        *slog.Logger
	httpMetrics   *httpMetrics
}

func New(opts Options) (*Service, error) {
	scheme := strings.ToLower(strings.TrimSpace(opts.IngressScheme))
	if scheme == "" {
		scheme = "https"
	}
	if scheme != "http" && scheme != "https" {
		return nil, fmt.Errorf("%w: invalid ingress scheme %q", errInvalidInput, opts.IngressScheme)
	}
	domain := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(opts.SandboxDomain)), ".")
	logger := opts.Logger
	if logger == nil {
		logger = obs.DiscardLogger()
	}
	ver := strings.TrimSpace(opts.Version)
	if ver == "" {
		ver = version.Get().Version
	}
	return &Service{
		db:            opts.DB,
		images:        opts.Images,
		volumes:       opts.Volumes,
		sandboxes:     opts.Sandboxes,
		egress:        opts.Egress,
		sandboxDomain: domain,
		ingressScheme: scheme,
		driverName:    strings.TrimSpace(opts.DriverName),
		version:       ver,
		logger:        logger,
		httpMetrics:   newHTTPMetrics(),
	}, nil
}

func (s *Service) log() *slog.Logger {
	if s == nil || s.logger == nil {
		return obs.DiscardLogger()
	}
	return s.logger
}

func (s *Service) WriteMetrics(tw *obs.TextWriter) {
	if s == nil || s.httpMetrics == nil || tw == nil {
		return
	}
	s.httpMetrics.writePrometheus(tw)
}

func (s *Service) Health(ctx context.Context) (api.HealthResponse, error) {
	resp := api.HealthResponse{
		Status:         "ok",
		Version:        s.version,
		Driver:         s.driverName,
		EgressEnabled:  s.egress != nil,
		IngressEnabled: s.sandboxDomain != "",
		SandboxDomain:  s.sandboxDomain,
	}
	if s.db != nil {
		pingCtx, cancel := context.WithTimeout(ctx, healthPingTimeout)
		defer cancel()
		if err := s.db.Ping(pingCtx); err != nil {
			resp.Status = "degraded"
			resp.Database = "error"
			return resp, fmt.Errorf("database ping failed: %w", err)
		}
		resp.Database = "ok"
		if stat := s.db.Stat(); stat != nil {
			resp.DBPool = &api.HealthDBPoolInfo{
				AcquiredConns: stat.AcquiredConns(),
				IdleConns:     stat.IdleConns(),
				TotalConns:    stat.TotalConns(),
				MaxConns:      stat.MaxConns(),
				EmptyAcquire:  stat.EmptyAcquireCount(),
			}
		}
	}
	if s.volumes != nil {
		st := s.volumes.Stats()
		resp.ImageCacheTotal = st.ImageCache.Total
		resp.ImageCacheIdle = st.ImageCache.Idle
	}
	if s.sandboxes != nil {
		resp.ActiveSandboxes = s.sandboxes.ActiveCount()
	}
	return resp, nil
}

func (s *Service) ensureNoActiveRWMount(ctx context.Context, volID volume.VolumeID, branch string) error {
	if s.volumes == nil {
		return fmt.Errorf("%w: volume store is not configured", errUnsupported)
	}
	if branch == "" {
		return fmt.Errorf("%w: branch must not be empty", volume.ErrInvalidInput)
	}
	mounts, err := s.volumes.ListMounts(ctx, volID)
	if err != nil {
		return err
	}
	now := time.Now()
	for _, m := range mounts {
		if m.Branch == branch && m.Mode == volume.MountModeRW && m.ExpiresAt.After(now) {
			return fmt.Errorf(
				"%w: branch %q on volume %s is mounted rw by sandbox %s (mount %s); use volume commit or destroy holder first",
				volume.ErrMountActive,
				branch,
				volID,
				m.HolderID,
				m.ID,
			)
		}
	}
	return nil
}

func (s *Service) CreateVolume(ctx context.Context, req api.CreateVolumeRequest) (api.CreateVolumeResponse, error) {
	if s.volumes == nil {
		return api.CreateVolumeResponse{}, fmt.Errorf("%w: volume store is not configured", errUnsupported)
	}

	opts := volume.CreateOptions{
		ID:            volume.VolumeID(req.ID),
		Name:          req.Name,
		Kind:          volume.Kind(req.Kind),
		DefaultBranch: req.DefaultBranch,
		Quota: volume.Quota{
			MaxBytes: req.Quota.MaxBytes,
			MaxFiles: req.Quota.MaxFiles,
		},
		Message: req.Message,
		Author:  req.Author,
	}

	if req.ImageRef != "" {
		if opts.Kind != volume.KindRootfs {
			return api.CreateVolumeResponse{}, fmt.Errorf("%w: image_ref requires kind=rootfs", volume.ErrInvalidInput)
		}
		if s.images == nil {
			return api.CreateVolumeResponse{}, fmt.Errorf("%w: image store is not configured", errUnsupported)
		}
		plat, err := parsePlatform(req.Platform)
		if err != nil {
			return api.CreateVolumeResponse{}, err
		}
		var img oci.Image
		switch strings.ToLower(strings.TrimSpace(req.PullPolicy)) {
		case "", string(oci.PullIfNotPresent), "if-not-present":
			img, err = s.images.Pull(ctx, req.ImageRef, oci.PullOptions{
				Platform: plat,
				Policy:   oci.PullIfNotPresent,
			})
		case string(oci.PullAlways):
			img, err = s.images.Pull(ctx, req.ImageRef, oci.PullOptions{
				Platform: plat,
				Policy:   oci.PullAlways,
			})
		case "never":
			img, err = s.images.Resolve(ctx, req.ImageRef, plat)
		default:
			return api.CreateVolumeResponse{}, fmt.Errorf("%w: invalid pull_policy %q", volume.ErrInvalidInput, req.PullPolicy)
		}
		if err != nil {
			return api.CreateVolumeResponse{}, err
		}
		opts.Rootfs = &volume.RootfsSource{
			ImageRef:    req.ImageRef,
			BaseLayerID: img.LayerID,
			BaseUsage: volume.Usage{
				Bytes: img.Usage.Bytes,
				Files: img.Usage.Files,
			},
		}
	}

	vol, commit, err := s.volumes.CreateVolume(ctx, opts)
	if err != nil {
		return api.CreateVolumeResponse{}, err
	}
	return api.CreateVolumeResponse{
		Volume: volumeToAPI(vol),
		Commit: commitToAPI(commit),
	}, nil
}

func (s *Service) MergeVolume(ctx context.Context, volID volume.VolumeID, req api.MergeRequest) (api.MergeResponse, error) {
	if s.volumes == nil {
		return api.MergeResponse{}, fmt.Errorf("%w: volume store is not configured", errUnsupported)
	}
	if err := s.ensureNoActiveRWMount(ctx, volID, req.TargetBranch); err != nil {
		return api.MergeResponse{}, err
	}
	opts := volume.MergeOptions{
		Strategy:      volume.ConflictStrategy(req.Strategy),
		NoFastForward: req.NoFastForward,
		Message:       req.Message,
		Author:        req.Author,
	}
	var (
		res volume.MergeResult
		err error
	)
	if req.Subpath != "" {
		res, err = s.volumes.MergeSubpath(ctx, volID, req.TargetBranch, req.SourceRef, req.Subpath, opts)
	} else {
		res, err = s.volumes.Merge(ctx, volID, req.TargetBranch, req.SourceRef, opts)
	}
	if err != nil {
		return api.MergeResponse{}, err
	}
	return api.MergeResponse{
		Commit:          commitToAPI(res.Commit),
		FastForward:     res.FastForward,
		AlreadyUpToDate: res.AlreadyUpToDate,
	}, nil
}

func (s *Service) CommitVolume(ctx context.Context, volID volume.VolumeID, req api.VolumeCommitRequest) (api.CommitInfo, error) {
	if s.volumes == nil {
		return api.CommitInfo{}, fmt.Errorf("%w: volume store is not configured", errUnsupported)
	}
	branch := req.Branch
	if branch == "" {
		vol, err := s.volumes.GetVolume(ctx, volID)
		if err != nil {
			return api.CommitInfo{}, err
		}
		branch = vol.DefaultBranch
	}
	opts := volume.CommitOptions{
		Message: req.Message,
		Author:  req.Author,
	}
	mnt, found, err := s.volumes.GetActiveBranchRWMount(ctx, volID, branch)
	if err != nil {
		return api.CommitInfo{}, err
	}
	if found {
		if s.sandboxes == nil {
			return api.CommitInfo{}, fmt.Errorf(
				"%w: branch %q on volume %s is mounted rw by sandbox %s (mount %s); sandbox manager is not configured",
				volume.ErrMountActive,
				branch,
				volID,
				mnt.HolderID,
				mnt.ID,
			)
		}
		commit, err := s.sandboxes.CommitActiveMount(ctx, sandbox.ID(mnt.HolderID), opts)
		if err == nil {
			return commitToAPI(commit), nil
		}
		if !errors.Is(err, sandbox.ErrNotFound) && !errors.Is(err, sandbox.ErrNotRunning) {
			return api.CommitInfo{}, err
		}
	}
	commit, err := s.volumes.CommitBranch(ctx, volID, branch, opts)
	if err != nil {
		return api.CommitInfo{}, err
	}
	return commitToAPI(commit), nil
}

func (s *Service) WriteFile(ctx context.Context, volID volume.VolumeID, branch, path string, data []byte, opts volume.WritePathOptions) (api.BranchInfo, error) {
	if s.volumes == nil {
		return api.BranchInfo{}, fmt.Errorf("%w: volume store is not configured", errUnsupported)
	}
	if err := s.ensureNoActiveRWMount(ctx, volID, branch); err != nil {
		return api.BranchInfo{}, err
	}
	br, err := s.volumes.WriteFile(ctx, volID, branch, path, data, opts)
	if err != nil {
		return api.BranchInfo{}, err
	}
	return branchToAPI(br), nil
}

func (s *Service) DeletePath(ctx context.Context, volID volume.VolumeID, branch, path string) (api.BranchInfo, error) {
	if s.volumes == nil {
		return api.BranchInfo{}, fmt.Errorf("%w: volume store is not configured", errUnsupported)
	}
	if err := s.ensureNoActiveRWMount(ctx, volID, branch); err != nil {
		return api.BranchInfo{}, err
	}
	br, err := s.volumes.DeletePath(ctx, volID, branch, path)
	if err != nil {
		return api.BranchInfo{}, err
	}
	return branchToAPI(br), nil
}

func (s *Service) MintIngressToken(ctx context.Context, id sandbox.ID, req api.IngressTokenRequest) (api.IngressTokenResponse, error) {
	if s.sandboxes == nil {
		return api.IngressTokenResponse{}, fmt.Errorf("%w: sandbox manager is not configured", errUnsupported)
	}
	if req.TTLSeconds < 0 {
		return api.IngressTokenResponse{}, fmt.Errorf("%w: ttl_seconds must not be negative", errInvalidInput)
	}
	tok, err := s.sandboxes.MintIngressToken(ctx, id, time.Duration(req.TTLSeconds)*time.Second)
	if err != nil {
		return api.IngressTokenResponse{}, err
	}
	resp := api.IngressTokenResponse{
		SandboxID:    string(tok.SandboxID),
		Token:        tok.Token,
		ExpiresAt:    tok.ExpiresAt,
		ExposedPorts: slices.Clone(tok.ExposedPorts),
	}
	if s.sandboxDomain != "" && len(tok.ExposedPorts) > 0 {
		resp.URLs = make(map[uint16]string, len(tok.ExposedPorts))
		escaped := url.QueryEscape(tok.Token)
		for _, port := range tok.ExposedPorts {
			resp.URLs[port] = fmt.Sprintf("%s://%d-%s.%s/_bowl/auth?token=%s", s.ingressScheme, port, tok.SandboxID, s.sandboxDomain, escaped)
		}
	}
	return resp, nil
}

func parsePlatform(raw string) (oci.Platform, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return oci.Platform{}, nil
	}
	parts := strings.Split(trimmed, "/")
	if len(parts) != 2 && len(parts) != 3 {
		return oci.Platform{}, fmt.Errorf("%w: invalid platform %q", oci.ErrInvalidInput, raw)
	}
	if parts[0] == "" || parts[1] == "" {
		return oci.Platform{}, fmt.Errorf("%w: invalid platform %q", oci.ErrInvalidInput, raw)
	}
	if len(parts) == 3 && parts[2] == "" {
		return oci.Platform{}, fmt.Errorf("%w: invalid platform %q", oci.ErrInvalidInput, raw)
	}
	p := oci.Platform{
		OS:           parts[0],
		Architecture: parts[1],
	}
	if len(parts) == 3 {
		p.Variant = parts[2]
	}
	return p, nil
}

func layerIDsToStrings(ids []layer.LayerID) []string {
	if len(ids) == 0 {
		return nil
	}
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = string(id)
	}
	return out
}

func imageToAPI(img oci.Image) api.ImageInfo {
	var labels map[string]string
	if len(img.Config.Labels) > 0 {
		labels = make(map[string]string, len(img.Config.Labels))
		maps.Copy(labels, img.Config.Labels)
	}
	return api.ImageInfo{
		Digest:       img.Digest,
		ConfigDigest: img.ConfigDigest,
		MediaType:    img.MediaType,
		Platform:     img.Platform.String(),
		LayerID:      string(img.LayerID),
		DiffIDs:      slices.Clone(img.DiffIDs),
		ChainIDs:     slices.Clone(img.ChainIDs),
		Config: api.ImageConfigInfo{
			User:         img.Config.User,
			ExposedPorts: slices.Clone(img.Config.ExposedPorts),
			Env:          slices.Clone(img.Config.Env),
			Entrypoint:   slices.Clone(img.Config.Entrypoint),
			Cmd:          slices.Clone(img.Config.Cmd),
			Volumes:      slices.Clone(img.Config.Volumes),
			WorkingDir:   img.Config.WorkingDir,
			Labels:       labels,
			StopSignal:   img.Config.StopSignal,
		},
		ManifestSize: img.ManifestSize,
		Usage: api.UsageInfo{
			Bytes: img.Usage.Bytes,
			Files: img.Usage.Files,
		},
		CreatedAt: img.CreatedAt,
		PulledAt:  img.PulledAt,
	}
}

func imageTagToAPI(t oci.Tag) api.ImageTagInfo {
	return api.ImageTagInfo{
		Ref:         t.Ref,
		Platform:    t.Platform.String(),
		ImageDigest: t.ImageDigest,
		UpdatedAt:   t.UpdatedAt,
	}
}

func volumeToAPI(v volume.Volume) api.VolumeInfo {
	return api.VolumeInfo{
		ID:            string(v.ID),
		Name:          v.Name,
		Kind:          string(v.Kind),
		ImageRef:      v.ImageRef,
		DefaultBranch: v.DefaultBranch,
		Quota: api.QuotaInfo{
			MaxBytes: v.Quota.MaxBytes,
			MaxFiles: v.Quota.MaxFiles,
		},
		CreatedAt: v.CreatedAt,
		UpdatedAt: v.UpdatedAt,
	}
}

func branchToAPI(b volume.Branch) api.BranchInfo {
	return api.BranchInfo{
		VolumeID:            string(b.VolumeID),
		Name:                b.Name,
		CommitID:            string(b.CommitID),
		HasUncommittedUpper: b.HasUncommittedUpper,
		UpperBytes:          b.UpperBytes,
		UpperFiles:          b.UpperFiles,
		CreatedAt:           b.CreatedAt,
		UpdatedAt:           b.UpdatedAt,
	}
}

func commitToAPI(c volume.Commit) api.CommitInfo {
	parents := make([]string, len(c.ParentIDs))
	for i, p := range c.ParentIDs {
		parents[i] = string(p)
	}
	return api.CommitInfo{
		ID:            string(c.ID),
		VolumeID:      string(c.VolumeID),
		LayerID:       string(c.LayerID),
		ParentIDs:     parents,
		MergedSubpath: c.MergedSubpath,
		Message:       c.Message,
		Author:        c.Author,
		Usage: api.UsageInfo{
			Bytes: c.Usage.Bytes,
			Files: c.Usage.Files,
		},
		CreatedAt: c.CreatedAt,
	}
}

func mountToAPI(m volume.Mount) api.MountInfo {
	return api.MountInfo{
		ID:          string(m.ID),
		VolumeID:    string(m.VolumeID),
		Branch:      m.Branch,
		CommitID:    string(m.CommitID),
		LayerID:     string(m.LayerID),
		Mode:        string(m.Mode),
		HolderID:    m.HolderID,
		CreatedAt:   m.CreatedAt,
		HeartbeatAt: m.HeartbeatAt,
		ExpiresAt:   m.ExpiresAt,
	}
}

func kindString(k layer.Kind) string {
	if k == 0 {
		return ""
	}
	return k.String()
}

func diffEntryToAPI(d layer.DiffEntry) api.DiffEntryInfo {
	return api.DiffEntryInfo{
		Path:    d.Path,
		Kind:    string(d.Kind),
		OldKind: kindString(d.OldKind),
		NewKind: kindString(d.NewKind),
	}
}

func fileAttrToAPI(a layer.Attr) api.FileAttrInfo {
	return api.FileAttrInfo{
		Ino:   uint64(a.Ino),
		Kind:  kindString(a.Kind),
		Mode:  a.Mode,
		UID:   a.UID,
		GID:   a.GID,
		Nlink: a.Nlink,
		Size:  a.Size,
		Rdev:  a.Rdev,
		Atime: a.Atime,
		Mtime: a.Mtime,
		Ctime: a.Ctime,
	}
}

func dirEntryToAPI(e layer.DirEntry) api.DirEntryInfo {
	return api.DirEntryInfo{
		Name: e.Name,
		Ino:  uint64(e.Ino),
		Kind: kindString(e.Kind),
	}
}

func sandboxToAPI(sb sandbox.Sandbox) api.SandboxInfo {
	out := api.SandboxInfo{
		ID:             string(sb.ID),
		Status:         string(sb.Status),
		VolumeID:       string(sb.VolumeID),
		Branch:         sb.Branch,
		BaseCommitID:   string(sb.BaseCommitID),
		BaseLayerID:    string(sb.BaseLayerID),
		MountID:        string(sb.MountID),
		ReadOnly:       sb.ReadOnly,
		VCPUCount:      sb.VCPUCount,
		MemSizeMiB:     sb.MemSizeMiB,
		EgressPolicyID: string(sb.EgressPolicyID),
		ExposedPorts:   slices.Clone(sb.ExposedPorts),
		WorkDir:        sb.WorkDir,
		VhostSocket:    sb.VhostSocket,
		CreatedAt:      sb.CreatedAt,
		StoppedAt:      sb.StoppedAt,
	}
	if sb.Ingress != nil {
		out.Ingress = &api.IngressSummary{
			Public:         sb.Ingress.Public,
			MaxConns:       sb.Ingress.MaxConns,
			MaxBytesPerSec: sb.Ingress.MaxBytesPerSec,
		}
	}
	if sb.Egress != nil {
		out.Egress = &api.EgressAttachmentInfo{
			PolicyID:      string(sb.Egress.PolicyID),
			ProxyAddr:     sb.Egress.ProxyAddr,
			ProxyURL:      sb.Egress.ProxyURL,
			TapDeviceName: sb.Egress.TapDeviceName,
			HostIP:        sb.Egress.HostIP,
			GuestIP:       sb.Egress.GuestIP,
			SubnetCIDR:    sb.Egress.SubnetCIDR,
			GuestMAC:      sb.Egress.GuestMAC,
		}
	}
	return out
}

func egressPolicyToAPI(p egress.Policy) api.EgressPolicyInfo {
	var secretIDs []string
	if len(p.SecretIDs) > 0 {
		secretIDs = make([]string, len(p.SecretIDs))
		for i, id := range p.SecretIDs {
			secretIDs[i] = string(id)
		}
	}
	return api.EgressPolicyInfo{
		ID:              string(p.ID),
		Name:            p.Name,
		DefaultAction:   string(p.DefaultAction),
		AllowDomains:    slices.Clone(p.AllowDomains),
		DenyDomains:     slices.Clone(p.DenyDomains),
		AllowCIDRs:      slices.Clone(p.AllowCIDRs),
		DenyCIDRs:       slices.Clone(p.DenyCIDRs),
		AllowedPorts:    slices.Clone(p.AllowedPorts),
		AllowPrivateIPs: p.AllowPrivateIPs,
		SecretIDs:       secretIDs,
		CreatedAt:       p.CreatedAt,
		UpdatedAt:       p.UpdatedAt,
	}
}

func egressSecretToAPI(sec egress.Secret) api.EgressSecretInfo {
	return api.EgressSecretInfo{
		ID:           string(sec.ID),
		Name:         sec.Name,
		Placeholder:  sec.Placeholder,
		AllowedHosts: slices.Clone(sec.AllowedHosts),
		HeaderNames:  slices.Clone(sec.HeaderNames),
		CreatedAt:    sec.CreatedAt,
		UpdatedAt:    sec.UpdatedAt,
	}
}

func egressAuditToAPI(ev egress.AuditEvent) api.EgressAuditEventInfo {
	var secretIDs []string
	if len(ev.SecretIDs) > 0 {
		secretIDs = make([]string, len(ev.SecretIDs))
		for i, id := range ev.SecretIDs {
			secretIDs[i] = string(id)
		}
	}
	return api.EgressAuditEventInfo{
		ID:             ev.ID,
		SandboxID:      ev.SandboxID,
		PolicyID:       string(ev.PolicyID),
		Protocol:       ev.Protocol,
		Method:         ev.Method,
		Host:           ev.Host,
		Port:           ev.Port,
		ResolvedIP:     ev.ResolvedIP,
		Path:           ev.Path,
		Decision:       string(ev.Decision),
		Reason:         ev.Reason,
		StatusCode:     ev.StatusCode,
		SecretInjected: ev.SecretInjected,
		SecretIDs:      secretIDs,
		BytesSent:      ev.BytesSent,
		BytesReceived:  ev.BytesReceived,
		DurationMs:     ev.DurationMs,
		CreatedAt:      ev.CreatedAt,
	}
}
