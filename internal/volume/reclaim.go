package volume

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/starsrc/bowl/internal/layer"
)

const reclaimCleanupTimeout = 30 * time.Second

func layerIDsFromStrings(raw []string) []layer.LayerID {
	if len(raw) == 0 {
		return nil
	}
	out := make([]layer.LayerID, 0, len(raw))
	for _, id := range raw {
		if id != "" {
			out = append(out, layer.LayerID(id))
		}
	}
	return out
}

func (s *pgStore) reclaimLayersBestEffort(ctx context.Context, layerIDs []layer.LayerID) {
	if len(layerIDs) == 0 {
		return
	}
	opCtx := ctx
	var cancel context.CancelFunc
	if opCtx == nil || opCtx.Err() != nil {
		opCtx, cancel = context.WithTimeout(context.Background(), reclaimCleanupTimeout)
		defer cancel()
	}
	for _, id := range layerIDs {
		if id == "" {
			continue
		}
		if err := s.ReclaimLayer(opCtx, id); err != nil {
			s.logger.Warn("volume.reclaim_layer_failed",
				"layer_id", string(id),
				"error", err,
			)
		}
	}
}

func (s *pgStore) reclaimLayerBestEffort(layerID layer.LayerID) {
	if layerID == "" {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.Background(), reclaimCleanupTimeout)
	defer cancel()
	if err := s.ReclaimLayer(cleanupCtx, layerID); err != nil {
		s.logger.Warn("volume.reclaim_layer_failed",
			"layer_id", string(layerID),
			"error", err,
		)
	}
}

func (s *pgStore) ReclaimLayer(ctx context.Context, layerID layer.LayerID) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := layer.ValidateLayerID(layerID); err != nil {
		return fmt.Errorf("%w: invalid layer_id: %w", ErrInvalidInput, err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.deleteLayerCache(ctx, layerID); err != nil {
		return err
	}
	if err := s.layers.Delete(ctx, layerID); err != nil && !errors.Is(err, layer.ErrNotFound) {
		return err
	}
	return nil
}
