package client

import (
	"context"
	"net/http"
	"net/url"
	"strconv"

	"github.com/starsrc/bowl/internal/control/api"
)

func (c *Client) CreateEnv(ctx context.Context, req api.CreateEnvRequest) (api.CreateEnvResponse, error) {
	var out api.CreateEnvResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/envs", nil, req, &out)
	return out, err
}

func (c *Client) ListEnvs(ctx context.Context) ([]api.EnvInfo, error) {
	var out []api.EnvInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/envs", nil, nil, &out)
	return out, err
}

func (c *Client) GetEnv(ctx context.Context, idOrName string) (api.EnvInfo, error) {
	if err := requireID("env id or name", idOrName); err != nil {
		return api.EnvInfo{}, err
	}
	var out api.EnvInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/envs/"+url.PathEscape(idOrName), nil, nil, &out)
	return out, err
}

func (c *Client) DeleteEnv(ctx context.Context, idOrName string) error {
	if err := requireID("env id or name", idOrName); err != nil {
		return err
	}
	return c.doJSON(ctx, http.MethodDelete, "/v1/envs/"+url.PathEscape(idOrName), nil, nil, nil)
}

func (c *Client) PublishEnvVersion(ctx context.Context, idOrName string, req api.PublishEnvVersionRequest) (api.EnvVersionInfo, error) {
	if err := requireID("env id or name", idOrName); err != nil {
		return api.EnvVersionInfo{}, err
	}
	var out api.EnvVersionInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/envs/"+url.PathEscape(idOrName)+"/versions", nil, req, &out)
	return out, err
}

func (c *Client) ListEnvVersions(ctx context.Context, idOrName string) ([]api.EnvVersionInfo, error) {
	if err := requireID("env id or name", idOrName); err != nil {
		return nil, err
	}
	var out []api.EnvVersionInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/envs/"+url.PathEscape(idOrName)+"/versions", nil, nil, &out)
	return out, err
}

func (c *Client) GetEnvVersion(ctx context.Context, idOrName string, version int32) (api.EnvVersionInfo, error) {
	if err := requireID("env id or name", idOrName); err != nil {
		return api.EnvVersionInfo{}, err
	}
	var out api.EnvVersionInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/envs/"+url.PathEscape(idOrName)+"/versions/"+strconv.FormatInt(int64(version), 10), nil, nil, &out)
	return out, err
}

func (c *Client) ActivateEnvVersion(ctx context.Context, idOrName string, version int32) (api.EnvInfo, error) {
	if err := requireID("env id or name", idOrName); err != nil {
		return api.EnvInfo{}, err
	}
	var out api.EnvInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/envs/"+url.PathEscape(idOrName)+"/activate", nil, api.ActivateEnvVersionRequest{Version: version}, &out)
	return out, err
}

func (c *Client) PrepareEnv(ctx context.Context, idOrName string, version int32) (api.PreparedImageInfo, error) {
	if err := requireID("env id or name", idOrName); err != nil {
		return api.PreparedImageInfo{}, err
	}
	var out api.PreparedImageInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/envs/"+url.PathEscape(idOrName)+"/prepare", nil, api.PrepareEnvRequest{Version: version}, &out)
	return out, err
}

func (c *Client) PruneEnvs(ctx context.Context, req api.PruneEnvsRequest) (api.PruneEnvsResponse, error) {
	var out api.PruneEnvsResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/envs/prune", nil, req, &out)
	return out, err
}
