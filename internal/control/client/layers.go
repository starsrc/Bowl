package client

import (
	"context"
	"net/http"
	"net/url"
	"strings"

	"github.com/starsrc/bowl/internal/control/api"
)

func layerRefPathAndQuery(ref string) (string, url.Values) {
	if strings.Contains(ref, "/") {
		q := url.Values{}
		q.Set("ref", ref)
		return "/v1/layers/ref", q
	}
	return "/v1/layers/" + url.PathEscape(ref), nil
}

func (c *Client) PullLayer(ctx context.Context, req api.PullLayerRequest) (api.LayerInfo, error) {
	var out api.LayerInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/layers/pull", nil, req, &out)
	return out, err
}

func (c *Client) PushLayer(ctx context.Context, req api.PushLayerRequest) (api.PushLayerResponse, error) {
	var out api.PushLayerResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/layers/push", nil, req, &out)
	return out, err
}

func (c *Client) PackLayer(ctx context.Context, req api.PackLayerRequest) (api.LayerInfo, error) {
	var out api.LayerInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/layers/pack", nil, req, &out)
	return out, err
}

func (c *Client) ExtractLayer(ctx context.Context, req api.ExtractLayerRequest) (api.LayerInfo, error) {
	var out api.LayerInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/layers/extract", nil, req, &out)
	return out, err
}

func (c *Client) ExportLayer(ctx context.Context, req api.ExportLayerRequest) (api.ExportLayerResponse, error) {
	var out api.ExportLayerResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/layers/export", nil, req, &out)
	return out, err
}

func (c *Client) ListLayers(ctx context.Context, kind string) ([]api.LayerInfo, error) {
	q := url.Values{}
	if strings.TrimSpace(kind) != "" {
		q.Set("kind", strings.TrimSpace(kind))
	}
	var out []api.LayerInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/layers", q, nil, &out)
	return out, err
}

func (c *Client) GetLayer(ctx context.Context, ref string) (api.LayerInfo, error) {
	if err := requireID("layer ref", ref); err != nil {
		return api.LayerInfo{}, err
	}
	p, q := layerRefPathAndQuery(ref)
	var out api.LayerInfo
	err := c.doJSON(ctx, http.MethodGet, p, q, nil, &out)
	return out, err
}

func (c *Client) DeleteLayer(ctx context.Context, ref string) error {
	if err := requireID("layer ref", ref); err != nil {
		return err
	}
	p, q := layerRefPathAndQuery(ref)
	return c.doJSON(ctx, http.MethodDelete, p, q, nil, nil)
}

func (c *Client) PruneLayers(ctx context.Context, req api.PruneLayersRequest) (api.PruneLayersResponse, error) {
	var out api.PruneLayersResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/layers/prune", nil, req, &out)
	return out, err
}
