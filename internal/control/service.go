package control

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/env"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/obs"
	"github.com/starsrc/bowl/internal/version"
	"github.com/starsrc/bowl/internal/volume"
)

const healthPingTimeout = 3 * time.Second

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

	Diff(ctx context.Context, volID volume.VolumeID, baseRef, targetRef, subpath string) ([]volume.DiffEntry, error)
	Merge(ctx context.Context, volID volume.VolumeID, targetBranch, sourceRef string, opts volume.MergeOptions) (volume.MergeResult, error)
	MergeSubpath(ctx context.Context, volID volume.VolumeID, targetBranch, sourceRef, subpath string, opts volume.MergeOptions) (volume.MergeResult, error)

	StatPath(ctx context.Context, volID volume.VolumeID, ref, path string) (volume.Attr, error)
	ReadDir(ctx context.Context, volID volume.VolumeID, ref, path string) ([]volume.DirEntry, error)
	ReadFile(ctx context.Context, volID volume.VolumeID, ref, path string) ([]byte, error)
	WriteFile(ctx context.Context, volID volume.VolumeID, branch, path string, data []byte, opts volume.WritePathOptions) (volume.Branch, error)
	DeletePath(ctx context.Context, volID volume.VolumeID, branch, path string) (volume.Branch, error)
}

type LayerStore interface {
	Pull(ctx context.Context, ref string, opts layer.PullOptions) (layer.ArtifactRecord, error)
	Push(ctx context.Context, localRef, targetRef string, opts layer.PushOptions) (string, error)
	Pack(ctx context.Context, opts layer.PackOptions) (layer.ArtifactRecord, error)
	Extract(ctx context.Context, opts layer.ExtractOptions) (layer.ArtifactRecord, error)
	ExportOCILayout(ctx context.Context, ref, destPath string) error
	Get(ctx context.Context, ref string) (layer.ArtifactRecord, error)
	List(ctx context.Context, filter layer.ListFilter) ([]layer.ArtifactRecord, error)
	Delete(ctx context.Context, ref string) error
	Prune(ctx context.Context, opts layer.PruneOptions) (layer.PruneResult, error)
}

type EnvStore interface {
	CreateRecipe(ctx context.Context, opts env.CreateRecipeOptions) (env.Recipe, error)
	GetRecipe(ctx context.Context, idOrName string) (env.Recipe, error)
	ListRecipes(ctx context.Context) ([]env.Recipe, error)
	DeleteRecipe(ctx context.Context, idOrName string) error
	PublishVersion(ctx context.Context, recipeIDOrName string, opts env.PublishVersionOptions) (env.RecipeVersion, error)
	GetVersion(ctx context.Context, recipeIDOrName string, version int32) (env.RecipeVersion, error)
	ListVersions(ctx context.Context, recipeIDOrName string) ([]env.RecipeVersion, error)
	SetActiveVersion(ctx context.Context, recipeIDOrName string, version int32) (env.Recipe, error)
	PrepareImage(ctx context.Context, recipeIDOrName string, version int32) (env.PreparedImage, error)
	PruneImages(ctx context.Context, opts env.PruneImagesOptions) (env.PruneImagesResult, error)
	PruneUnusedBlobs(ctx context.Context) (env.PruneBlobsResult, error)
	ImageCacheStats() (total, idle int)
}

type Options struct {
	DB      *pgxpool.Pool
	Volumes VolumeStore
	Layers  LayerStore
	Envs    EnvStore
	Version string
	Logger  *slog.Logger
}

type Service struct {
	db          *pgxpool.Pool
	volumes     VolumeStore
	layers      LayerStore
	envs        EnvStore
	version     string
	logger      *slog.Logger
	httpMetrics *httpMetrics
}

func New(opts Options) (*Service, error) {
	logger := opts.Logger
	if logger == nil {
		logger = obs.DiscardLogger()
	}
	ver := strings.TrimSpace(opts.Version)
	if ver == "" {
		ver = version.Get().Version
	}
	return &Service{
		db:          opts.DB,
		volumes:     opts.Volumes,
		layers:      opts.Layers,
		envs:        opts.Envs,
		version:     ver,
		logger:      logger,
		httpMetrics: newHTTPMetrics(),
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
		Status:  "ok",
		Version: s.version,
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
	if s.envs != nil {
		total, idle := s.envs.ImageCacheStats()
		resp.ImageCacheTotal = total
		resp.ImageCacheIdle = idle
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
				"%w: branch %q on volume %s is mounted rw by holder %s (mount %s); release mount first",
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
		DefaultBranch: req.DefaultBranch,
		Quota: volume.Quota{
			MaxBytes: req.Quota.MaxBytes,
			MaxFiles: req.Quota.MaxFiles,
		},
		Message: req.Message,
		Author:  req.Author,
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

func (s *Service) CreateEnv(ctx context.Context, req api.CreateEnvRequest) (api.CreateEnvResponse, error) {
	if s.envs == nil {
		return api.CreateEnvResponse{}, fmt.Errorf("%w: env store is not configured", errUnsupported)
	}

	rec, err := s.envs.CreateRecipe(ctx, env.CreateRecipeOptions{
		ID:          env.RecipeID(req.ID),
		Name:        req.Name,
		Description: req.Description,
	})
	if err != nil {
		return api.CreateEnvResponse{}, err
	}

	if strings.TrimSpace(req.Rootfs) == "" && len(req.Layers) == 0 {
		return api.CreateEnvResponse{Env: envToAPI(rec)}, nil
	}

	ver, err := s.envs.PublishVersion(ctx, string(rec.ID), env.PublishVersionOptions{
		Spec:     composeSpecFromAPI(req.Rootfs, req.Layers, req.OS, req.Arch, req.EnvOverrides),
		Activate: true,
		Message:  req.Message,
		Author:   req.Author,
	})
	if err != nil {
		_ = s.envs.DeleteRecipe(ctx, string(rec.ID))
		return api.CreateEnvResponse{}, err
	}

	if refreshed, err := s.envs.GetRecipe(ctx, string(rec.ID)); err == nil {
		rec = refreshed
	} else {
		rec.LatestVersion = ver.Version
		rec.ActiveVersion = ver.Version
	}

	verInfo := envVersionToAPI(ver)
	return api.CreateEnvResponse{
		Env:     envToAPI(rec),
		Version: &verInfo,
	}, nil
}

func (s *Service) PruneEnvs(ctx context.Context, req api.PruneEnvsRequest) (api.PruneEnvsResponse, error) {
	if s.envs == nil {
		return api.PruneEnvsResponse{}, fmt.Errorf("%w: env store is not configured", errUnsupported)
	}
	var maxAge time.Duration
	if raw := strings.TrimSpace(req.MaxAge); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil {
			return api.PruneEnvsResponse{}, fmt.Errorf("%w: invalid max_age %q: %v", errInvalidInput, raw, err)
		}
		maxAge = parsed
	}
	imgRes, err := s.envs.PruneImages(ctx, env.PruneImagesOptions{
		KeepEntries:       req.KeepEntries,
		MaxAge:            maxAge,
		EvictAll:          req.EvictAll,
		IncludeReferenced: req.IncludeReferenced,
	})
	if err != nil {
		return api.PruneEnvsResponse{}, err
	}
	blobRes, err := s.envs.PruneUnusedBlobs(ctx)
	if err != nil {
		return api.PruneEnvsResponse{}, err
	}
	return api.PruneEnvsResponse{
		DeletedImages: imgRes.DeletedImages,
		DeletedBlobs:  blobRes.DeletedBlobs,
		FreedObjects:  imgRes.FreedObjects + blobRes.FreedObjects,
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
	if err := s.ensureNoActiveRWMount(ctx, volID, branch); err != nil {
		return api.CommitInfo{}, err
	}
	commit, err := s.volumes.CommitBranch(ctx, volID, branch, volume.CommitOptions{
		Message: req.Message,
		Author:  req.Author,
	})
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

func volumeToAPI(v volume.Volume) api.VolumeInfo {
	return api.VolumeInfo{
		ID:            string(v.ID),
		Name:          v.Name,
		DefaultBranch: v.DefaultBranch,
		Quota: api.QuotaInfo{
			MaxBytes: v.Quota.MaxBytes,
			MaxFiles: v.Quota.MaxFiles,
		},
		CreatedAt: v.CreatedAt,
		UpdatedAt: v.UpdatedAt,
	}
}

func composeSpecFromAPI(rootfs string, layers []api.LayerMountSpec, osName, arch string, envOverrides map[string]string) layer.ComposeSpec {
	layerMounts := make([]layer.LayerMount, len(layers))
	for i, lm := range layers {
		layerMounts[i] = layer.LayerMount{
			Ref:       lm.Ref,
			MountPath: lm.MountPath,
			Strategy:  layer.ConflictStrategy(lm.Strategy),
		}
	}
	return layer.ComposeSpec{
		Rootfs: strings.TrimSpace(rootfs),
		Layers: layerMounts,
		Platform: layer.Platform{
			OS:   strings.TrimSpace(osName),
			Arch: strings.TrimSpace(arch),
		},
		EnvOverrides: maps.Clone(envOverrides),
	}
}

func runtimeToAPI(rt layer.RuntimeConfig) *api.LayerRuntimeInfo {
	if len(rt.Path) == 0 && len(rt.Env) == 0 && rt.Workdir == "" && rt.User == "" {
		return nil
	}
	return &api.LayerRuntimeInfo{
		Path:    slices.Clone(rt.Path),
		Env:     maps.Clone(rt.Env),
		Workdir: rt.Workdir,
		User:    rt.User,
	}
}

func envToAPI(r env.Recipe) api.EnvInfo {
	return api.EnvInfo{
		ID:            string(r.ID),
		Name:          r.Name,
		Description:   r.Description,
		LatestVersion: r.LatestVersion,
		ActiveVersion: r.ActiveVersion,
		CreatedAt:     r.CreatedAt,
		UpdatedAt:     r.UpdatedAt,
	}
}

func envVersionToAPI(v env.RecipeVersion) api.EnvVersionInfo {
	var layers []api.LayerMountSpec
	if len(v.Spec.Layers) > 0 {
		layers = make([]api.LayerMountSpec, len(v.Spec.Layers))
		for i, lm := range v.Spec.Layers {
			layers[i] = api.LayerMountSpec{
				Ref:       lm.Ref,
				MountPath: lm.MountPath,
				Strategy:  string(lm.Strategy),
			}
		}
	}
	digests := make([]string, len(v.ArtifactDigests))
	for i, d := range v.ArtifactDigests {
		digests[i] = d.String()
	}
	return api.EnvVersionInfo{
		RecipeID:        string(v.RecipeID),
		Version:         v.Version,
		Rootfs:          v.Spec.Rootfs,
		Layers:          layers,
		OS:              v.Spec.Platform.OS,
		Arch:            v.Spec.Platform.Arch,
		EnvOverrides:    maps.Clone(v.Spec.EnvOverrides),
		ArtifactDigests: digests,
		StackDigest:     v.StackDigest,
		Runtime:         runtimeToAPI(v.Runtime),
		DetectedABI:     string(v.DetectedABI),
		Message:         v.Message,
		Author:          v.Author,
		CreatedAt:       v.CreatedAt,
	}
}

func preparedImageToAPI(p env.PreparedImage) api.PreparedImageInfo {
	blobs := make([]string, len(p.BlobDigests))
	for i, d := range p.BlobDigests {
		blobs[i] = d.String()
	}
	return api.PreparedImageInfo{
		StackDigest:   p.StackDigest,
		DiskSizeBytes: p.DiskSizeBytes,
		InodeCount:    p.InodeCount,
		BlobDigests:   blobs,
		DetectedABI:   string(p.DetectedABI),
		Runtime:       runtimeToAPI(p.Runtime),
		CacheHit:      p.CacheHit,
		CreatedAt:     p.CreatedAt,
		LastUsedAt:    p.LastUsedAt,
	}
}

func layerToAPI(rec layer.ArtifactRecord) api.LayerInfo {
	digests := make([]string, len(rec.LayerDigests))
	for i, d := range rec.LayerDigests {
		digests[i] = d.String()
	}
	var rt *api.LayerRuntimeInfo
	if len(rec.Runtime.Path) > 0 || len(rec.Runtime.Env) > 0 || rec.Runtime.Workdir != "" || rec.Runtime.User != "" {
		rt = &api.LayerRuntimeInfo{
			Path:    slices.Clone(rec.Runtime.Path),
			Env:     maps.Clone(rec.Runtime.Env),
			Workdir: rec.Runtime.Workdir,
			User:    rec.Runtime.User,
		}
	} else if rec.Config.Runtime != nil {
		rt = &api.LayerRuntimeInfo{
			Path:    slices.Clone(rec.Config.Runtime.Path),
			Env:     maps.Clone(rec.Config.Runtime.Env),
			Workdir: rec.Config.Runtime.Workdir,
			User:    rec.Config.Runtime.User,
		}
	}
	var prov *api.LayerProvenanceInfo
	if rec.Config.Provenance != nil {
		prov = &api.LayerProvenanceInfo{
			Source:         string(rec.Config.Provenance.Source),
			FromVolume:     rec.Config.Provenance.FromVolume,
			FromCommit:     rec.Config.Provenance.FromCommit,
			FromBaseCommit: rec.Config.Provenance.FromBaseCommit,
			ExtractMode:    string(rec.Config.Provenance.ExtractMode),
			Subpath:        rec.Config.Provenance.Subpath,
			CreatedAt:      rec.Config.Provenance.CreatedAt,
		}
	}
	return api.LayerInfo{
		Digest:       rec.Digest.String(),
		MediaType:    rec.MediaType,
		ArtifactType: rec.ArtifactType,
		ConfigDigest: rec.ConfigDigest.String(),
		Kind:         string(rec.Config.Kind),
		Name:         rec.Config.Name,
		Version:      rec.Config.Version,
		Prefix:       rec.Config.Prefix,
		Compat: api.LayerCompatInfo{
			OS:   rec.Config.Compat.OS,
			Arch: rec.Config.Compat.Arch,
			ABI:  string(rec.Config.Compat.ABI),
		},
		Runtime:      rt,
		Provenance:   prov,
		DetectedABI:  string(rec.DetectedABI),
		LayerDigests: digests,
		TotalSize:    rec.TotalSize,
		Refs:         slices.Clone(rec.Refs),
		CreatedAt:    rec.CreatedAt,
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
		Mode:        string(m.Mode),
		HolderID:    m.HolderID,
		CreatedAt:   m.CreatedAt,
		HeartbeatAt: m.HeartbeatAt,
		ExpiresAt:   m.ExpiresAt,
	}
}

func kindString(k volume.EntryKind) string {
	if k == 0 {
		return ""
	}
	return k.String()
}

func diffEntryToAPI(d volume.DiffEntry) api.DiffEntryInfo {
	return api.DiffEntryInfo{
		Path:    d.Path,
		Kind:    string(d.Kind),
		OldKind: kindString(d.OldKind),
		NewKind: kindString(d.NewKind),
	}
}

func fileAttrToAPI(a volume.Attr) api.FileAttrInfo {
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

func dirEntryToAPI(e volume.DirEntry) api.DirEntryInfo {
	return api.DirEntryInfo{
		Name: e.Name,
		Ino:  uint64(e.Ino),
		Kind: kindString(e.Kind),
	}
}
