package client

import (
	"context"
	"net/http"

	"github.com/starsrc/bowl/internal/control/api"
)

func (c *Client) Health(ctx context.Context) (api.HealthResponse, error) {
	var out api.HealthResponse
	err := c.doJSON(ctx, http.MethodGet, "/v1/health", nil, nil, &out)
	return out, err
}
